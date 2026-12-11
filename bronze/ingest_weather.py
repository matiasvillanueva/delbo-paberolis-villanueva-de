# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: clima horario de Open-Meteo
# MAGIC
# MAGIC Corre después de `ingest_flights`. Elige los `top_n` aeropuertos de origen con más vuelos
# MAGIC que tienen coordenada y hace **una llamada por aeropuerto**, con el rango de fechas en que
# MAGIC tiene salidas. La API devuelve la serie horaria completa. De esa serie se conserva
# MAGIC una medición cada 6 horas, en punto: 00, 06, 12 y 18. No se pide ni se guarda el clima
# MAGIC por vuelo ni por cada hora.
# MAGIC
# MAGIC Cada corrida vuelve a pedir todo y reemplaza dos tablas:
# MAGIC
# MAGIC - `weather_raw`: el JSON crudo de cada aeropuerto y la URL pedida. Sirve para rearmar
# MAGIC   `weather_hourly` sin volver a la API.
# MAGIC - `weather_hourly`: una fila por aeropuerto y bloque de 6 horas en el que sale al menos
# MAGIC   un vuelo. El vuelo de las 07 usa el clima de las 06.
# MAGIC
# MAGIC Un id numérico de octubre no tiene coordenada y no ocupa un lugar del ranking. Un
# MAGIC aeropuerto que no es origen tampoco se consulta. ECP, PBG y UST no tienen coordenada en
# MAGIC `airports.csv` y quedan afuera por la misma razón.

# COMMAND ----------

import os
import sys
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from urllib.parse import urlencode

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# El notebook corre desde bronze/. commons vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from commons.audit import audited_load, batch_log
from commons.batch import resolve_batch_id
from commons.flights import departure_slot, flight_date, flights_in_range
from commons.http import fetch
from commons.tables import overwrite, qualified, with_batch

OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARIABLES = (
    "temperature_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "wind_gusts_10m",
    "cloud_cover",
)
# Límite del plan gratuito. Se mide en llamadas ponderadas por peso, no en requests.
OPEN_METEO_CALLS_PER_MINUTE = 600

RAW_SCHEMA = "airport_code STRING, _source_url STRING, response_json STRING"
HOURLY_FIELDS = ("time", *HOURLY_VARIABLES)
RESPONSE_SCHEMA = (
    "timezone STRING, utc_offset_seconds INT, hourly STRUCT<time: ARRAY<STRING>, "
    + ", ".join(f"{name}: ARRAY<DOUBLE>" for name in HOURLY_VARIABLES)
    + ">"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## A qué aeropuertos se les pide clima
# MAGIC
# MAGIC El enunciado recorta a los 50 orígenes con más vuelos, para no gastar la cuota. Entran
# MAGIC solo los que existen en `airports` y tienen latitud y longitud. Un origen sin coordenada
# MAGIC no ocupa lugar en el ranking. Los empates se resuelven por código, para que dos corridas
# MAGIC elijan los mismos aeropuertos.
# MAGIC
# MAGIC Esta elección no usa Spark: el test de `tests/test_airports.py` la corre en la máquina local.

# COMMAND ----------

@dataclass(frozen=True)
class OriginStats:
    """Vuelos que salen de un origen y el rango de fechas en que opera."""

    code: str
    flights: int
    first_date: str
    last_date: str


@dataclass(frozen=True)
class WeatherTarget:
    """Aeropuerto al que se le pide clima, con su coordenada y su rango de fechas."""

    code: str
    latitude: float
    longitude: float
    first_date: str
    last_date: str


def coordinates_by_code(
    airports: Iterable[tuple[str, str | None, str | None]],
) -> dict[str, tuple[float, float]]:
    """Coordenada de cada aeropuerto a partir de (código, latitud, longitud) crudos.

    Los aeropuertos sin latitud o longitud no entran: no se les puede pedir clima.
    """
    coordinates = {}
    for code, latitude, longitude in airports:
        try:
            coordinates[code] = (float(latitude), float(longitude))
        except (TypeError, ValueError):
            continue
    return coordinates


def select_top_origins(
    stats: Iterable[OriginStats], coordinates: Mapping[str, tuple[float, float]], top_n: int
) -> list[WeatherTarget]:
    """Los `top_n` orígenes con más vuelos entre los que tienen coordenada."""
    located = [origin for origin in stats if origin.code in coordinates]
    ranked = sorted(located, key=lambda origin: (-origin.flights, origin.code))[:top_n]
    return [
        WeatherTarget(origin.code, *coordinates[origin.code], origin.first_date, origin.last_date)
        for origin in ranked
    ]


def top_origins(spark, catalog: str, flights: DataFrame, top_n: int) -> list[WeatherTarget]:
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
        spark.table(qualified(catalog, "bronze", "airports"))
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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cuánto cuesta cada llamada
# MAGIC
# MAGIC El peso es la cota de Open-Meteo de 2023: días / 14 por variables / 10, con un piso de 1.
# MAGIC Seis variables y un año pesan cerca de 15,7; 50 aeropuertos, cerca de 790 de las 10.000
# MAGIC diarias. La espera entre llamadas es `60 * peso / 600` segundos, unos 1,6 s, para no pasar
# MAGIC las 600 por minuto. Antes de llamar, el notebook imprime ese costo.
# MAGIC
# MAGIC `timezone=auto` etiqueta toda la serie con un offset fijo y no aplica el horario de verano.
# MAGIC `SCHEDULED_DEPARTURE` sí es hora de reloj. Por eso se pide un día de margen a cada lado del
# MAGIC rango de salidas: en verano la primera hora de reloj queda etiquetada en el día anterior.

# COMMAND ----------

def archive_url(latitude: float, longitude: float, start_date: str, end_date: str) -> str:
    """URL del clima horario de una coordenada entre dos fechas ISO, inclusive."""
    query = urlencode(
        {
            "latitude": latitude,
            "longitude": longitude,
            "start_date": start_date,
            "end_date": end_date,
            "hourly": ",".join(HOURLY_VARIABLES),
            "timezone": "auto",
        },
        safe=",",
    )
    return f"{OPEN_METEO_ARCHIVE_URL}?{query}"


def call_weight(start_date: str, end_date: str) -> float:
    """Cuántas llamadas del plan gratuito consume un pedido de una ubicación.

    Se usa como cota superior; ningún pedido pesa menos que 1.
    """
    days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
    return max(1.0, (days / 14) * (len(HOURLY_VARIABLES) / 10))


def seconds_between_calls(weight: float) -> float:
    """Espera entre pedidos de ese peso para no pasar el límite por minuto."""
    return 60 * weight / OPEN_METEO_CALLS_PER_MINUTE


def _request_range(target: WeatherTarget) -> tuple[str, str]:
    """Fechas a pedir: el rango de salidas del aeropuerto con un día de margen a cada lado."""
    margin = timedelta(days=1)
    start = date.fromisoformat(target.first_date) - margin
    end = date.fromisoformat(target.last_date) + margin
    return start.isoformat(), end.isoformat()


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

# COMMAND ----------

# MAGIC %md
# MAGIC ## De la etiqueta de la API a la hora de reloj
# MAGIC
# MAGIC `_local_time` toma el timestamp sin zona, le resta `utc_offset_seconds` y lo convierte a
# MAGIC la zona `timezone` de la respuesta. El resultado es `yyyy-mm-ddTHH:mm`, comparable con la
# MAGIC salida programada. Se usa timestamp sin zona para no depender de la zona de la sesión.
# MAGIC
# MAGIC `departure_hours` deja las 00, 06, 12 y 18 en las que el bloque tiene al menos una
# MAGIC salida. La salida se baja a ese bloque con `departure_slot`. Si la misma hora local
# MAGIC aparece dos veces, se conserva la primera según el `time` de la API.

# COMMAND ----------

def _local_time():
    """Hora de reloj del aeropuerto (yyyy-mm-ddTHH:mm)."""
    labelled = F.to_timestamp_ntz(F.col("hour.time"), F.lit("yyyy-MM-dd'T'HH:mm"))
    utc = labelled - F.make_dt_interval(secs=F.col("utc_offset_seconds"))
    local = F.convert_timezone(F.lit("UTC"), F.col("timezone"), utc)
    return F.regexp_replace(F.substring(local.cast("string"), 1, 16), " ", "T")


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
    """Deja el clima de las 00, 06, 12 y 18 si en ese bloque sale al menos un vuelo."""
    clock_hour = F.substring("local_time", 12, 2).cast("int")
    marks = hours.where(clock_hour.isin(0, 6, 12, 18))
    departures = flights.select(
        F.col("ORIGIN_AIRPORT").alias("airport_code"), departure_slot().alias("local_time")
    ).distinct()
    occurrence = Window.partitionBy("airport_code", "local_time").orderBy("time")
    return (
        marks.join(departures, ["airport_code", "local_time"], "left_semi")
        .withColumn("_occurrence", F.row_number().over(occurrence))
        .where(F.col("_occurrence") == 1)
        .drop("_occurrence")
    )


def load_weather(
    spark, catalog: str, batch_id: str, start_date: str, end_date: str, top_n: int
) -> None:
    """Pide el clima de los `top_n` orígenes y reemplaza weather_raw y weather_hourly."""
    raw_name = qualified(catalog, "bronze", "weather_raw")

    with audited_load(spark, catalog, batch_id, "weather_raw", OPEN_METEO_ARCHIVE_URL) as load:
        flights = flights_in_range(
            spark.table(qualified(catalog, "bronze", "flights")), start_date, end_date
        )
        targets = top_origins(spark, catalog, flights, top_n)
        responses = spark.createDataFrame(fetch_weather(targets), RAW_SCHEMA)
        load.rows_written = overwrite(with_batch(responses, batch_id), raw_name)

    with audited_load(spark, catalog, batch_id, "weather_hourly", raw_name) as load:
        hourly = departure_hours(hourly_rows(spark.table(raw_name)), flights)
        load.rows_written = overwrite(
            with_batch(hourly, batch_id), qualified(catalog, "bronze", "weather_hourly")
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Corrida
# MAGIC
# MAGIC Defaults: catálogo `delbo-paberolis-villanueva-de`, rango `2015-01-01` a `2015-12-31`,
# MAGIC `top_n` 50. Cada corrida vuelve a pedir los 50 y reemplaza las dos tablas.

# COMMAND ----------

def run_notebook() -> None:
    dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
    dbutils.widgets.text("batch_id", "")
    dbutils.widgets.text("start_date", "2015-01-01")
    dbutils.widgets.text("end_date", "2015-12-31")
    dbutils.widgets.text("top_n", "50")

    catalog = dbutils.widgets.get("catalog")
    batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
    start_date = dbutils.widgets.get("start_date")
    end_date = dbutils.widgets.get("end_date")
    top_n = int(dbutils.widgets.get("top_n"))

    load_weather(spark, catalog, batch_id, start_date, end_date, top_n)
    display(batch_log(spark, catalog, batch_id))


try:
    dbutils
except NameError:
    pass
else:
    run_notebook()
