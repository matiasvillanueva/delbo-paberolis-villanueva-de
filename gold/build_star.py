# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: modelo estrella
# MAGIC
# MAGIC Full load desde Silver. Una sola estrella: `fact_flights` y las dimensiones de fecha,
# MAGIC aerolínea, aeropuerto y clima. Con joins se responden las tres preguntas de puntualidad
# MAGIC (`gold/queries.sql`). No entrena ningún modelo.
# MAGIC
# MAGIC El grano del hecho es el vuelo programado. Entran cancelados y desviados. La demora de
# MAGIC llegada y el indicador de 15 minutos quedan nulos cuando el vuelo no llegó, así la tasa
# MAGIC se calcula sobre los que tienen llegada sin sacar filas de la tabla.
# MAGIC
# MAGIC Las claves subrogadas son estables entre corridas. `date_sk` es la cantidad de días desde
# MAGIC la primera fecha más uno. Las otras salen de `row_number()` ordenado por la clave de
# MAGIC negocio. Como ese orden no tiene empates, volver a correr deja las mismas claves.
# MAGIC
# MAGIC Si el aeropuerto no se resolvió o el origen no tiene clima, la clave es `-1`, la fila
# MAGIC "Sin dato". Los vuelos de octubre y los orígenes fuera del top 50 siguen en el análisis,
# MAGIC sin una medición inventada.

# COMMAND ----------

import os
import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# El notebook corre desde gold/. commons vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from commons.batch import resolve_batch_id
from commons.tables import comment_on, overwrite, qualified, with_batch

UNKNOWN_SK = -1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Categorías de clima
# MAGIC
# MAGIC La dimensión no guarda la medición: guarda una categoría. La precipitación es el acumulado
# MAGIC de la hora previa, en milímetros: sin precipitación (`<= 0`), leve (`< 2,5`), moderada
# MAGIC (`< 7,6`), intensa. Esos cortes siguen la escala horaria del Servicio Meteorológico de
# MAGIC EE.UU. El viento, en km/h: calmo (`< 12`), brisa (`< 29`), fuerte.
# MAGIC
# MAGIC Si no hay medición, la categoría es nula y el hecho termina en la fila "Sin dato". La
# MAGIC versión Python se prueba sin Spark. La de columnas aplica los mismos cortes en el hecho.

# COMMAND ----------

PRECIPITATION_LIGHT_MM = 2.5
PRECIPITATION_MODERATE_MM = 7.6
WIND_BREEZE_KMH = 12.0
WIND_STRONG_KMH = 29.0

NO_PRECIPITATION = "sin_precipitacion"
LIGHT = "leve"
MODERATE = "moderada"
HEAVY = "intensa"
CALM = "calmo"
BREEZE = "brisa"
STRONG = "fuerte"
UNKNOWN = "sin_dato"


def precipitation_category(millimeters: float | None) -> str | None:
    """Categoría de precipitación. None si no hay medición."""
    if millimeters is None:
        return None
    if millimeters <= 0:
        return NO_PRECIPITATION
    if millimeters < PRECIPITATION_LIGHT_MM:
        return LIGHT
    if millimeters < PRECIPITATION_MODERATE_MM:
        return MODERATE
    return HEAVY


def wind_category(kilometers_per_hour: float | None) -> str | None:
    """Categoría de viento. None si no hay medición."""
    if kilometers_per_hour is None:
        return None
    if kilometers_per_hour < WIND_BREEZE_KMH:
        return CALM
    if kilometers_per_hour < WIND_STRONG_KMH:
        return BREEZE
    return STRONG


def precipitation_category_col(millimeters):
    """Los mismos cortes de `precipitation_category`, como columna."""
    return (
        F.when(millimeters.isNull(), F.lit(None))
        .when(millimeters <= 0, NO_PRECIPITATION)
        .when(millimeters < PRECIPITATION_LIGHT_MM, LIGHT)
        .when(millimeters < PRECIPITATION_MODERATE_MM, MODERATE)
        .otherwise(HEAVY)
    )


def wind_category_col(kilometers_per_hour):
    """Los mismos cortes de `wind_category`, como columna."""
    return (
        F.when(kilometers_per_hour.isNull(), F.lit(None))
        .when(kilometers_per_hour < WIND_BREEZE_KMH, CALM)
        .when(kilometers_per_hour < WIND_STRONG_KMH, BREEZE)
        .otherwise(STRONG)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensiones
# MAGIC
# MAGIC La fecha no usa una ventana: `date_sk` sale de `datediff` contra el mínimo. `is_federal_holiday`
# MAGIC sale de los feriados nacionales. `is_state_holiday` y `state_holiday_states` salen de los
# MAGIC feriados públicos de uno o más estados: el flag dice que ese día lo es en algún estado, y la
# MAGIC lista dice en cuáles. Un feriado opcional, escolar o una conmemoración no entran. Aerolínea,
# MAGIC aeropuerto y clima usan `row_number()` ordenado por la clave de negocio, sin partición. Spark
# MAGIC avisa que mueve todo a una partición; en estas tablas son 14, 322 y 12 filas.
# MAGIC
# MAGIC Aeropuerto y clima agregan la fila `-1` con `union`. La de clima tiene una fila por
# MAGIC combinación que aparece en los datos, más esa fila: 13 filas en la corrida de referencia.

# COMMAND ----------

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
    # Mismo criterio que origin_state_holiday: público y no nacional. La lista es del día,
    # no del vuelo: Good Friday queda en los estados donde rige, no como feriado de todo el país.
    state = (
        holidays.where(~F.col("is_federal") & F.array_contains("types", "Public"))
        .groupBy(F.col("holiday_date").alias("flight_date"))
        .agg(
            F.array_sort(F.array_distinct(F.flatten(F.collect_list("states")))).alias(
                "_state_holiday_states"
            )
        )
    )
    start = dates.agg(F.min("flight_date")).first()[0]
    no_states = F.expr("cast(array() as array<string>)")
    return (
        dates.join(federal.withColumn("_holiday", F.lit(True)), "flight_date", "left")
        .join(state, "flight_date", "left")
        .select(
            (F.datediff("flight_date", F.lit(start)) + 1).alias("date_sk"),
            "flight_date",
            "year",
            "month",
            "day",
            "day_of_week",
            F.coalesce(F.col("_holiday"), F.lit(False)).alias("is_federal_holiday"),
            (F.coalesce(F.size("_state_holiday_states"), F.lit(0)) > 0).alias("is_state_holiday"),
            F.coalesce(F.col("_state_holiday_states"), no_states).alias("state_holiday_states"),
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
        precipitation_category_col(F.col("precipitation_mm")).alias("precipitation_category"),
        wind_category_col(F.col("wind_speed_kmh")).alias("wind_category"),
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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Hecho
# MAGIC
# MAGIC Cada vuelo se une con el clima del origen en `departure_local_time`, la hora de salida
# MAGIC en punto (14:35 usa las 14:00), y después con las
# MAGIC cuatro dimensiones. Un join que no encuentra fila deja la clave en nulo; `coalesce` la
# MAGIC pasa a `-1`. `flight_sk` numera por la clave natural.
# MAGIC
# MAGIC Los indicadores de 15 minutos quedan nulos cuando la demora es nula, y verdaderos cuando
# MAGIC la demora es mayor o igual a 15.
# MAGIC
# MAGIC `origin_state_holiday` se copia de Silver. `dim_date` dice qué estados tienen feriado
# MAGIC público ese día; el hecho dice si el origen del vuelo es uno de ellos. Octubre queda en
# MAGIC falso: no hay estado contra el cual cruzar.
# MAGIC
# MAGIC Al escribir, el conteo del hecho tiene que coincidir con `silver.flights`. Si no, la
# MAGIC corrida falla: la integridad incluye que no se pierda ningún vuelo. Después del overwrite
# MAGIC se vuelven a cargar los comentarios de Unity Catalog, porque el replace no los conserva.

# COMMAND ----------

def _fact(flights, weather, dim_date, dim_airline, dim_airport, dim_weather) -> DataFrame:
    at_departure = (
        flights.join(
            weather.select(
                F.col("airport_code").alias("_weather_airport"),
                "weather_local_time",
                precipitation_category_col(F.col("precipitation_mm")).alias("precipitation_category"),
                wind_category_col(F.col("wind_speed_kmh")).alias("wind_category"),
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
        "origin_state_holiday",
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

# COMMAND ----------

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
    "weather_sk": "Clave de dim_weather, el clima en el origen en la hora de salida en punto. -1 si ese origen no tiene clima.",
    "origin_state_holiday": "El estado del aeropuerto de origen tiene un feriado público estatal ese día. Falso si el origen no tiene estado, como en octubre. Se conoce antes de salir.",
    "departure_delay_minutes": "Demora de salida en minutos. Negativa si salió antes. Nula si el vuelo no salió.",
    "arrival_delay_minutes": "Demora de llegada en minutos. Nula si el vuelo se canceló o se desvió.",
    "scheduled_time_minutes": "Duración programada, en minutos. Se conoce antes de salir.",
    "distance_miles": "Distancia programada, en millas. Se conoce antes de salir.",
    "is_cancelled": "El vuelo se canceló.",
    "is_diverted": "El vuelo se desvió.",
    "is_departure_delayed_15": "La salida se demoró 15 minutos o más. Nulo si no hay demora de salida.",
    "is_arrival_delayed_15": "La llegada se demoró 15 minutos o más. Nulo si el vuelo no llegó al destino.",
}
_DATE_COMMENT = (
    "Un día de 2015. is_federal_holiday sale de los feriados nacionales de Nager.Date. "
    "is_state_holiday y state_holiday_states salen de los feriados públicos de uno o más estados."
)
_DATE_COLUMNS = {
    "date_sk": "Clave subrogada. Es el número de día desde la primera fecha, empezando en 1.",
    "flight_date": "Fecha del calendario.",
    "year": "Año.",
    "month": "Mes, de 1 a 12.",
    "day": "Día del mes.",
    "day_of_week": "Día de la semana tal como viene en el CSV: 1 es lunes y 7 es domingo.",
    "is_federal_holiday": "Ese día hay un feriado nacional de Estados Unidos.",
    "is_state_holiday": "Ese día hay un feriado público en al menos un estado. No es feriado nacional.",
    "state_holiday_states": "Estados donde ese día es feriado público. Vacío si no lo es en ninguno. El código es el de airports.state, por ejemplo NC.",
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
    "Condición de precipitación y de viento en la hora de salida en punto (14:35 usa las 14:00). "
    "La precipitación es el acumulado de la hora previa a esa marca. "
    "La fila -1 (sin dato) son los vuelos cuyo origen no tiene clima: no está entre los 50 "
    "de más vuelos, o el código es numérico."
)
_WEATHER_COLUMNS = {
    "weather_sk": "Clave subrogada. -1 es el miembro sin dato.",
    "precipitation_category": "sin_precipitacion, leve (menos de 2,5 mm), moderada (menos de 7,6 mm) o intensa.",
    "wind_category": "calmo (menos de 12 km/h), brisa (menos de 29 km/h) o fuerte.",
}


def _write(spark, catalog, batch_id, table, df, table_comment, columns) -> None:
    name = qualified(catalog, "gold", table)
    rows = overwrite(with_batch(df, batch_id), name)
    comment_on(spark, name, table_comment, columns)
    print(f"gold.{table}: {rows} filas")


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


def run_notebook() -> None:
    dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
    catalog = dbutils.widgets.get("catalog")
    build_star(spark, catalog, resolve_batch_id(""))
    display(spark.table(qualified(catalog, "gold", "fact_flights")).groupBy("weather_sk").count())


try:
    dbutils
except NameError:
    pass
else:
    run_notebook()
