"""Full load del clima horario de Open-Meteo para los orígenes con más vuelos."""

import time
from datetime import date, timedelta

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.bronze.airports import OriginStats, WeatherTarget, coordinates_by_code, select_top_origins
from src.bronze.audit import audited_load
from src.bronze.config import (
    AIRPORTS,
    FLIGHTS,
    HOURLY_VARIABLES,
    OPEN_METEO_ARCHIVE_URL,
    WEATHER_HOURLY,
    WEATHER_RAW,
)
from src.bronze.flights import departure_hour, flight_date, flights_in_range
from src.bronze.http import fetch
from src.bronze.open_meteo import archive_url, call_weight, seconds_between_calls
from src.bronze.tables import overwrite_table, table_name, with_batch

RAW_SCHEMA = "airport_code STRING, _source_url STRING, response_json STRING"

HOURLY_FIELDS = ("time", *HOURLY_VARIABLES)
RESPONSE_SCHEMA = (
    "timezone STRING, utc_offset_seconds INT, hourly STRUCT<time: ARRAY<STRING>, "
    + ", ".join(f"{name}: ARRAY<DOUBLE>" for name in HOURLY_VARIABLES)
    + ">"
)


def load_weather(
    spark: SparkSession, catalog: str, batch_id: str, start_date: str, end_date: str, top_n: int
) -> None:
    """Pide el clima de los `top_n` orígenes y reemplaza weather_raw y weather_hourly."""
    raw_name = table_name(catalog, WEATHER_RAW)

    with audited_load(spark, catalog, batch_id, WEATHER_RAW, OPEN_METEO_ARCHIVE_URL) as load:
        flights = flights_in_range(
            spark.table(table_name(catalog, FLIGHTS)), start_date, end_date
        )
        targets = top_origins(spark, catalog, flights, top_n)
        responses = spark.createDataFrame(fetch_weather(targets), RAW_SCHEMA)
        load.rows_written = overwrite_table(with_batch(responses, batch_id), raw_name)

    with audited_load(spark, catalog, batch_id, WEATHER_HOURLY, raw_name) as load:
        hourly = departure_hours(hourly_rows(spark.table(raw_name)), flights)
        load.rows_written = overwrite_table(
            with_batch(hourly, batch_id), table_name(catalog, WEATHER_HOURLY)
        )


def top_origins(
    spark: SparkSession, catalog: str, flights: DataFrame, top_n: int
) -> list[WeatherTarget]:
    """Los orígenes con más vuelos que tienen coordenada, con su rango de fechas de salida."""
    stats = (
        flights.groupBy("ORIGIN_AIRPORT")
        .agg(
            F.count("*").alias("flights"),
            F.min(flight_date()).alias("first_date"),
            F.max(flight_date()).alias("last_date"),
        )
        .collect()
    )
    airports = (
        spark.table(table_name(catalog, AIRPORTS))
        .select("IATA_CODE", "LATITUDE", "LONGITUDE")
        .collect()
    )
    targets = select_top_origins(
        [OriginStats(row.ORIGIN_AIRPORT, row.flights, row.first_date, row.last_date) for row in stats],
        coordinates_by_code((row.IATA_CODE, row.LATITUDE, row.LONGITUDE) for row in airports),
        top_n,
    )
    if not targets:
        raise ValueError("No hay vuelos en el rango pedido con un aeropuerto de origen con coordenada")
    return targets


def fetch_weather(targets: list[WeatherTarget]) -> list[tuple[str, str, str]]:
    """Una llamada por aeropuerto. Devuelve (código, URL, JSON crudo)."""
    ranges = [_request_range(target) for target in targets]
    weights = [call_weight(start, end) for start, end in ranges]
    print(
        f"{len(targets)} llamadas a Open-Meteo. "
        f"Peso estimado: {sum(weights):.0f} llamadas del plan gratuito."
    )
    responses = []
    for position, (target, (start, end), weight) in enumerate(
        zip(targets, ranges, weights), start=1
    ):
        url = archive_url(target.latitude, target.longitude, start, end)
        responses.append((target.code, url, fetch(url)))
        print(f"{position}/{len(targets)} {target.code}")
        time.sleep(seconds_between_calls(weight))
    return responses


def _request_range(target: WeatherTarget) -> tuple[str, str]:
    """Fechas a pedir: el rango de salidas del aeropuerto con un día de margen a cada lado.

    La API etiqueta la serie con un offset fijo. Con horario de verano, la primera o la
    última hora de reloj del rango queda etiquetada en el día vecino y sin el margen no
    vendría en la respuesta.
    """
    margin = timedelta(days=1)
    start = date.fromisoformat(target.first_date) - margin
    end = date.fromisoformat(target.last_date) + margin
    return start.isoformat(), end.isoformat()


def hourly_rows(raw: DataFrame) -> DataFrame:
    """Abre el JSON de cada aeropuerto en una fila por hora, con su hora de reloj local."""
    response = raw.withColumn("response", F.from_json("response_json", RESPONSE_SCHEMA))
    series = response.select(
        "airport_code",
        "_source_url",
        "response.timezone",
        "response.utc_offset_seconds",
        *[F.col(f"response.hourly.{name}").alias(name) for name in HOURLY_FIELDS],
    )
    hours = series.withColumn("hour", F.explode(F.arrays_zip(*HOURLY_FIELDS)))
    return hours.select(
        "airport_code",
        _local_time().alias("local_time"),
        "hour.*",
        "timezone",
        "utc_offset_seconds",
        "_source_url",
    )


def departure_hours(hours: DataFrame, flights: DataFrame) -> DataFrame:
    """Deja una fila por aeropuerto y hora local en la que sale al menos un vuelo.

    El día que termina el horario de verano una hora local ocurre dos veces. Se conserva
    la primera, para que la clave aeropuerto + hora local sea única.
    """
    departures = flights.select(
        F.col("ORIGIN_AIRPORT").alias("airport_code"), departure_hour().alias("local_time")
    ).distinct()
    occurrence = Window.partitionBy("airport_code", "local_time").orderBy("time")
    return (
        hours.join(departures, ["airport_code", "local_time"], "left_semi")
        .withColumn("_occurrence", F.row_number().over(occurrence))
        .where(F.col("_occurrence") == 1)
        .drop("_occurrence")
    )


def _local_time() -> Column:
    """Hora de reloj del aeropuerto (yyyy-mm-ddTHH:mm), comparable con la salida programada.

    Con timezone=auto, Open-Meteo etiqueta `time` con un offset fijo para toda la serie y
    no aplica el horario de verano. Se pasa a UTC con el offset de la respuesta y de ahí
    a la zona horaria del aeropuerto. Se usa timestamp sin zona para no depender de la
    zona horaria de la sesión de Spark.
    """
    labelled = F.to_timestamp_ntz(F.col("hour.time"), F.lit("yyyy-MM-dd'T'HH:mm"))
    utc = labelled - F.make_dt_interval(secs=F.col("utc_offset_seconds"))
    local = F.convert_timezone(F.lit("UTC"), F.col("timezone"), utc)
    return F.regexp_replace(F.substring(local.cast("string"), 1, 16), " ", "T")
