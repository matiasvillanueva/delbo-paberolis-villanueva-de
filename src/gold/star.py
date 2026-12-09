"""Modelo estrella. Un vuelo se vincula con todas sus dimensiones; si falta el dato, con el miembro -1.

Grano de fact_flights: un vuelo programado, incluidos los cancelados y los desviados.
La clave subrogada sale de la clave natural, así que un full load vuelve a generar las mismas.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.gold.bands import precipitation_category, wind_category
from src.gold.categories import UNKNOWN
from src.tables import comment_on, overwrite, qualified, with_batch

UNKNOWN_SK = -1

FACT_COMMENT = (
    "Un vuelo programado de 2015, incluidos cancelados y desviados. "
    "Las medidas de puntualidad salen de la operación real. "
    "Para analizar se joinea con las dimensiones; no hace falta leer Silver."
)
FACT_COLUMNS = {
    "flight_sk": "Clave subrogada del vuelo.",
    "date_sk": "Clave de dim_date, la fecha del vuelo.",
    "airline_sk": "Clave de dim_airline.",
    "origin_airport_sk": "Clave de dim_airport para el origen. -1 si el CSV no trae un código IATA resoluble.",
    "destination_airport_sk": "Clave de dim_airport para el destino. -1 si el CSV no trae un código IATA resoluble.",
    "weather_sk": "Clave de dim_weather, el clima en el origen a la hora de salida. -1 si ese origen no tiene clima.",
    "departure_delay_minutes": "Demora de salida en minutos. Negativa si salió antes. Nula si el vuelo no salió.",
    "arrival_delay_minutes": "Demora de llegada en minutos. Nula si el vuelo se canceló o se desvió.",
    "scheduled_time_minutes": "Duración programada, en minutos. Se conoce antes de salir.",
    "distance_miles": "Distancia programada, en millas. Se conoce antes de salir.",
    "is_cancelled": "El vuelo se canceló.",
    "is_diverted": "El vuelo se desvió.",
    "is_departure_delayed_15": "La salida se demoró 15 minutos o más. Nulo si no hay demora de salida.",
    "is_arrival_delayed_15": "La llegada se demoró 15 minutos o más. Nulo si el vuelo no llegó al destino.",
}


def build_star(spark: SparkSession, catalog: str, batch_id: str) -> None:
    """Reemplaza las dimensiones y fact_flights. Lee solo Silver."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.gold")
    flights = spark.table(qualified(catalog, "silver", "flights"))
    airlines = spark.table(qualified(catalog, "silver", "airlines"))
    airports = spark.table(qualified(catalog, "silver", "airports"))
    weather = spark.table(qualified(catalog, "silver", "weather_hourly"))
    holidays = spark.table(qualified(catalog, "silver", "holidays"))

    dim_date = _dim_date(flights, holidays)
    dim_airline = _dim_airline(airlines)
    dim_airport = _dim_airport(airports)
    dim_weather = _dim_weather(weather)
    fact = _fact(flights, weather, dim_date, dim_airline, dim_airport, dim_weather)

    _write(spark, catalog, batch_id, "dim_date", dim_date, _DATE_COMMENT, _DATE_COLUMNS)
    _write(spark, catalog, batch_id, "dim_airline", dim_airline, _AIRLINE_COMMENT, _AIRLINE_COLUMNS)
    _write(spark, catalog, batch_id, "dim_airport", dim_airport, _AIRPORT_COMMENT, _AIRPORT_COLUMNS)
    _write(spark, catalog, batch_id, "dim_weather", dim_weather, _WEATHER_COMMENT, _WEATHER_COLUMNS)
    _write(spark, catalog, batch_id, "fact_flights", fact, FACT_COMMENT, FACT_COLUMNS)

    expected = flights.count()
    written = spark.table(qualified(catalog, "gold", "fact_flights")).count()
    if written != expected:
        raise ValueError(f"fact_flights tiene {written} filas y Silver tiene {expected} vuelos")


def _dim_date(flights: DataFrame, holidays: DataFrame) -> DataFrame:
    dates = flights.groupBy("flight_date").agg(
        F.first("year").alias("year"),
        F.first("month").alias("month"),
        F.first("day").alias("day"),
        F.first("day_of_week").alias("day_of_week"),
    )
    federal = (
        holidays.where(F.col("is_federal"))
        .select(F.col("holiday_date").alias("flight_date"))
        .distinct()
    )
    start = dates.agg(F.min("flight_date")).first()[0]
    return (
        dates.join(federal.withColumn("_holiday", F.lit(True)), "flight_date", "left")
        .select(
            (F.datediff("flight_date", F.lit(start)) + 1).alias("date_sk"),
            "flight_date",
            "year",
            "month",
            "day",
            "day_of_week",
            F.coalesce(F.col("_holiday"), F.lit(False)).alias("is_federal_holiday"),
        )
    )


def _dim_airline(airlines: DataFrame) -> DataFrame:
    order = Window.orderBy("airline_code")
    return airlines.select(
        F.row_number().over(order).alias("airline_sk"),
        "airline_code",
        "airline_name",
    )


def _dim_airport(airports: DataFrame) -> DataFrame:
    order = Window.orderBy("airport_code")
    known = airports.select(
        F.row_number().over(order).alias("airport_sk"),
        "airport_code",
        "airport_name",
        "city",
        "state",
        "country",
        "latitude",
        "longitude",
    )
    unknown = airports.sparkSession.createDataFrame(
        [(UNKNOWN_SK, None, "Sin dato", None, None, None, None, None)],
        "airport_sk INT, airport_code STRING, airport_name STRING, city STRING, "
        "state STRING, country STRING, latitude DOUBLE, longitude DOUBLE",
    )
    return unknown.unionByName(known)


def _dim_weather(weather: DataFrame) -> DataFrame:
    categories = weather.select(
        precipitation_category(F.col("precipitation_mm")).alias("precipitation_category"),
        wind_category(F.col("wind_speed_kmh")).alias("wind_category"),
    ).distinct()
    order = Window.orderBy("precipitation_category", "wind_category")
    known = categories.select(
        F.row_number().over(order).alias("weather_sk"),
        "precipitation_category",
        "wind_category",
    )
    unknown = weather.sparkSession.createDataFrame(
        [(UNKNOWN_SK, UNKNOWN, UNKNOWN)],
        "weather_sk INT, precipitation_category STRING, wind_category STRING",
    )
    return unknown.unionByName(known)


def _fact(flights, weather, dim_date, dim_airline, dim_airport, dim_weather) -> DataFrame:
    at_departure = (
        flights.join(
            weather.select(
                F.col("airport_code").alias("_weather_airport"),
                "weather_local_time",
                precipitation_category(F.col("precipitation_mm")).alias("precipitation_category"),
                wind_category(F.col("wind_speed_kmh")).alias("wind_category"),
            ),
            (flights.origin_airport_code == F.col("_weather_airport"))
            & (flights.departure_local_time == F.col("weather_local_time")),
            "left",
        )
        .drop("_weather_airport", "weather_local_time")
    )
    linked = (
        at_departure.join(dim_date.select("date_sk", "flight_date"), "flight_date", "left")
        .join(dim_airline.select("airline_sk", "airline_code"), "airline_code", "left")
        .join(
            dim_airport.select(F.col("airport_sk").alias("origin_airport_sk"), "airport_code"),
            F.col("origin_airport_code") == F.col("airport_code"),
            "left",
        )
        .drop("airport_code")
        .join(
            dim_airport.select(
                F.col("airport_sk").alias("destination_airport_sk"),
                F.col("airport_code").alias("_destination_code"),
            ),
            F.col("destination_airport_code") == F.col("_destination_code"),
            "left",
        )
        .drop("_destination_code")
        .join(dim_weather, ["precipitation_category", "wind_category"], "left")
    )
    order = Window.orderBy(
        "flight_date",
        "airline_code",
        "flight_number",
        "origin_airport_raw",
        "destination_airport_raw",
        "scheduled_departure",
    )
    return linked.select(
        F.row_number().over(order).alias("flight_sk"),
        "date_sk",
        "airline_sk",
        F.coalesce(F.col("origin_airport_sk"), F.lit(UNKNOWN_SK)).alias("origin_airport_sk"),
        F.coalesce(F.col("destination_airport_sk"), F.lit(UNKNOWN_SK)).alias("destination_airport_sk"),
        F.coalesce(F.col("weather_sk"), F.lit(UNKNOWN_SK)).alias("weather_sk"),
        "departure_delay_minutes",
        "arrival_delay_minutes",
        "scheduled_time_minutes",
        "distance_miles",
        "is_cancelled",
        "is_diverted",
        F.when(F.col("departure_delay_minutes").isNull(), F.lit(None))
        .otherwise(F.col("departure_delay_minutes") >= 15)
        .alias("is_departure_delayed_15"),
        F.when(F.col("arrival_delay_minutes").isNull(), F.lit(None))
        .otherwise(F.col("arrival_delay_minutes") >= 15)
        .alias("is_arrival_delayed_15"),
    )


def _write(spark, catalog, batch_id, table, df, table_comment, columns) -> None:
    name = qualified(catalog, "gold", table)
    rows = overwrite(with_batch(df, batch_id), name)
    comment_on(spark, name, table_comment, columns)
    print(f"gold.{table}: {rows} filas")


_DATE_COMMENT = "Un día de 2015. is_federal_holiday sale de los feriados nacionales de Nager.Date."
_DATE_COLUMNS = {
    "date_sk": "Clave subrogada. Es el número de día desde la primera fecha, empezando en 1.",
    "flight_date": "Fecha del calendario.",
    "year": "Año.",
    "month": "Mes, de 1 a 12.",
    "day": "Día del mes.",
    "day_of_week": "Día de la semana tal como viene en el CSV: 1 es lunes y 7 es domingo.",
    "is_federal_holiday": "Ese día hay un feriado nacional de Estados Unidos.",
}
_AIRLINE_COMMENT = "Una aerolínea. La clave de negocio es el código IATA."
_AIRLINE_COLUMNS = {
    "airline_sk": "Clave subrogada.",
    "airline_code": "Código IATA de la aerolínea.",
    "airline_name": "Nombre de la aerolínea.",
}
_AIRPORT_COMMENT = (
    "Un aeropuerto. La fila -1 (Sin dato) representa los códigos numéricos de octubre de 2015, "
    "que el CSV no permite vincular con airports."
)
_AIRPORT_COLUMNS = {
    "airport_sk": "Clave subrogada. -1 es el miembro sin dato.",
    "airport_code": "Código IATA. Nulo en el miembro sin dato.",
    "airport_name": "Nombre del aeropuerto.",
    "city": "Ciudad.",
    "state": "Estado.",
    "country": "País.",
    "latitude": "Latitud. Nula si la fuente no la trae.",
    "longitude": "Longitud. Nula si la fuente no la trae.",
}
_WEATHER_COMMENT = (
    "Condición de precipitación y de viento en la hora de salida. "
    "La precipitación es el acumulado de la hora previa. "
    "La fila -1 (sin dato) son los vuelos cuyo origen no tiene clima: no está entre los 50 "
    "de más vuelos, o el código es numérico."
)
_WEATHER_COLUMNS = {
    "weather_sk": "Clave subrogada. -1 es el miembro sin dato.",
    "precipitation_category": "sin_precipitacion, leve (menos de 2,5 mm), moderada (menos de 7,6 mm) o intensa.",
    "wind_category": "calmo (menos de 12 km/h), brisa (menos de 29 km/h) o fuerte.",
}
