# Databricks notebook source
# MAGIC %md
# MAGIC # Silver
# MAGIC
# MAGIC Full load desde Bronze. Publica la visión conformada: tipos, claves y nombres de negocio.
# MAGIC Gold no lee Bronze.
# MAGIC
# MAGIC No se tira ningún vuelo. Cancelados, desviados y los de octubre siguen en `flights`: el
# MAGIC grano es el vuelo programado, el mismo que va a pedir la tabla de hechos.
# MAGIC
# MAGIC El id numérico de octubre no se traduce. Esos vuelos quedan con `origin_airport_code` y
# MAGIC `destination_airport_code` nulos, y el valor original en las columnas `*_raw`. El mapa de
# MAGIC ids del BTS no vino en las tres fuentes, así que no se inventa.
# MAGIC
# MAGIC Los controles se registran en `quality_results` y no frenan el job. Los códigos de octubre
# MAGIC no tienen aeropuerto en el catálogo: eso es un dato de la fuente, no un fallo de la carga.
# MAGIC Si ese control cortara el pipeline, Gold no se podría construir.
# MAGIC
# MAGIC El clima llega como JSON en `bronze.weather_raw`. Acá se abre, se pasa a hora de reloj y se
# MAGIC publica una fila por aeropuerto y hora. El vuelo de las 14:35 usa el clima de las 14:00.

# COMMAND ----------

import os
import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# El notebook corre desde silver/. commons vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from commons.batch import resolve_batch_id
from commons.tables import overwrite, qualified, with_batch

HOURLY_VARIABLES = (
    "temperature_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "wind_gusts_10m",
    "cloud_cover",
)
HOURLY_FIELDS = ("time", *HOURLY_VARIABLES)
RESPONSE_SCHEMA = (
    "timezone STRING, utc_offset_seconds INT, hourly STRUCT<time: ARRAY<STRING>, "
    + ", ".join(f"{name}: ARRAY<DOUBLE>" for name in HOURLY_VARIABLES)
    + ">"
)

FLIGHT_KEY = (
    "flight_date",
    "airline_code",
    "flight_number",
    "origin_airport_raw",
    "destination_airport_raw",
    "scheduled_departure",
)

# Tipo de Nager.Date para el feriado público. Los otros (opcional, escolar, conmemoración)
# no prenden origin_state_holiday.
PUBLIC_HOLIDAY = "Public"

# COMMAND ----------

# MAGIC %md
# MAGIC ## La hora 2400 es medianoche
# MAGIC
# MAGIC Aparece en los horarios reales del CSV. Se guarda como hora 0 y minuto 0 para poder unir
# MAGIC con el clima, que está en horas 0 a 23. La misma regla está en Python puro, abajo, para
# MAGIC probarla sin Spark (`tests/test_gold_rules.py`), y en la transformación de vuelos.

# COMMAND ----------

def _padded(hhmm: str) -> str:
    return hhmm.zfill(4)


def scheduled_hour(hhmm: str) -> int:
    """Hora de 0 a 23. 2400 se toma como las 00."""
    padded = _padded(hhmm)
    if padded == "2400":
        return 0
    return int(padded[:2])


def scheduled_minute(hhmm: str) -> int:
    """Minuto de 0 a 59. 2400 se toma como las 00:00."""
    padded = _padded(hhmm)
    if padded == "2400":
        return 0
    return int(padded[2:])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Catálogos
# MAGIC
# MAGIC Aerolínea y aeropuerto se renombran a clave de negocio. Latitud y longitud pasan a double;
# MAGIC si venían vacías, quedan nulas. ECP, PBG y UST siguen en la dimensión aunque no recibieron
# MAGIC clima en Bronze.
# MAGIC
# MAGIC En feriados, `is_federal` copia `global` de Nager.Date. Un feriado de algunos estados queda
# MAGIC en falso y no entra al calendario nacional. `states` dice dónde rige, en dos letras, como
# MAGIC `airports.state`: Nager.Date lo llama `counties`, pero trae estados (`US-CA` pasa a `CA`).
# MAGIC
# MAGIC En clima, Bronze dejó el JSON de la API. `_local_time` toma el timestamp sin zona, le resta
# MAGIC `utc_offset_seconds` y lo convierte a la zona `timezone` de la respuesta: `timezone=auto` no
# MAGIC aplica el horario de verano, y la salida programada sí es hora de reloj. Se publica cada
# MAGIC hora. El 1 de noviembre la 01:00 ocurre dos veces; queda la primera según el `time` de la API,
# MAGIC para que aeropuerto más hora local sea único.
# MAGIC
# MAGIC Después las seis mediciones cambian de nombre y `local_time` se parte en fecha y hora.
# MAGIC `precipitation_mm` y `snowfall_cm` siguen siendo el acumulado de la hora previa, que es lo
# MAGIC que devuelve Open-Meteo. Correrlas una hora sería otra decisión, y el enunciado pide tenerla
# MAGIC presente al unir con la salida.

# COMMAND ----------

def conform_airlines(airlines: DataFrame) -> DataFrame:
    """Una fila por aerolínea. Clave airline_code."""
    return airlines.select(
        F.col("IATA_CODE").alias("airline_code"),
        F.col("AIRLINE").alias("airline_name"),
    )


def conform_airports(airports: DataFrame) -> DataFrame:
    """Una fila por aeropuerto. La latitud y la longitud quedan en double; si venían vacías, nulas."""
    return airports.select(
        F.col("IATA_CODE").alias("airport_code"),
        F.col("AIRPORT").alias("airport_name"),
        F.col("CITY").alias("city"),
        F.col("STATE").alias("state"),
        F.col("COUNTRY").alias("country"),
        F.col("LATITUDE").cast("double").alias("latitude"),
        F.col("LONGITUDE").cast("double").alias("longitude"),
    )


def conform_holidays(holidays: DataFrame) -> DataFrame:
    """Una fila por feriado. is_federal marca los nacionales; states, dónde rige uno estatal."""
    return holidays.select(
        F.to_date("date").alias("holiday_date"),
        F.col("localName").alias("local_name"),
        F.col("name").alias("name"),
        F.col("countryCode").alias("country_code"),
        F.col("global").cast("boolean").alias("is_federal"),
        F.transform("counties", lambda county: F.substring_index(county, "-", -1)).alias("states"),
        F.col("types").alias("types"),
    )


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
    )


def unique_local_hours(hours: DataFrame) -> DataFrame:
    """Una fila por aeropuerto y hora de reloj. Si la hora se repite, queda la primera de la API."""
    occurrence = Window.partitionBy("airport_code", "local_time").orderBy("time")
    return (
        hours.withColumn("_occurrence", F.row_number().over(occurrence))
        .where(F.col("_occurrence") == 1)
        .drop("_occurrence")
    )


def conform_weather(weather: DataFrame) -> DataFrame:
    """Una fila por aeropuerto y hora local. Las seis mediciones quedan en double."""
    return weather.select(
        "airport_code",
        F.to_date(F.substring("local_time", 1, 10)).alias("weather_date"),
        F.substring("local_time", 12, 2).cast("int").alias("weather_hour"),
        F.col("local_time").alias("weather_local_time"),
        F.col("temperature_2m").alias("temperature_c"),
        F.col("precipitation").alias("precipitation_mm"),
        F.col("snowfall").alias("snowfall_cm"),
        F.col("wind_speed_10m").alias("wind_speed_kmh"),
        F.col("wind_gusts_10m").alias("wind_gusts_kmh"),
        F.col("cloud_cover").alias("cloud_cover_pct"),
        "timezone",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vuelos
# MAGIC
# MAGIC La fecha sale de año, mes y día. La salida programada se rellena a cuatro dígitos y `2400`
# MAGIC pasa a hora 0, minuto 0. `departure_local_time` baja los minutos: el vuelo de las 14:35
# MAGIC queda en las 14:00, la misma marca que guarda el clima. La precipitación de esa fila es la
# MAGIC de la hora anterior, así que no se usa nada posterior a la salida.
# MAGIC
# MAGIC El código IATA se resuelve con un left join a aeropuertos. Si el origen o el destino no
# MAGIC está en el catálogo, la columna tipada queda nula y la cruda conserva el valor. La clave
# MAGIC natural incluye el destino crudo: sin él, dos vuelos distintos comparten el resto de los
# MAGIC campos. Los flags salen de comparar el texto `"1"`. Las demoras se castean a entero.
# MAGIC
# MAGIC `origin_state_holiday` es verdadero cuando el estado del aeropuerto de origen tiene un
# MAGIC feriado público estatal ese día. Mira solo el origen, que es donde ocurre la salida. Cuenta
# MAGIC solo el tipo `Public`: un feriado opcional, uno escolar o una conmemoración no lo prenden.
# MAGIC Un origen sin estado queda en falso: es octubre, y no hay estado contra el cual cruzar. El
# MAGIC feriado nacional no prende este flag; ese va por `is_federal`.

# COMMAND ----------

def conform_flights(flights: DataFrame, airports: DataFrame, holidays: DataFrame) -> DataFrame:
    """Una fila por vuelo programado, con tipos, el código IATA resuelto y el feriado del origen."""
    known = airports.select(
        F.col("airport_code").alias("_airport_code"), F.col("state").alias("_state")
    )
    # distinct: un estado con dos feriados el mismo día no puede duplicar el vuelo.
    state_holidays = (
        holidays.where(~F.col("is_federal") & F.array_contains("types", PUBLIC_HOLIDAY))
        .select(
            F.col("holiday_date").alias("_holiday_date"),
            F.explode("states").alias("_holiday_state"),
        )
        .distinct()
    )
    departure = F.lpad("SCHEDULED_DEPARTURE", 4, "0")
    hour = F.when(departure == "2400", F.lit(0)).otherwise(F.substring(departure, 1, 2).cast("int"))
    minute = F.when(departure == "2400", F.lit(0)).otherwise(F.substring(departure, 3, 2).cast("int"))
    flight_date = F.to_date(F.concat_ws("-", "YEAR", F.lpad("MONTH", 2, "0"), F.lpad("DAY", 2, "0")))

    coded = (
        flights.join(
            known.select(
                F.col("_airport_code").alias("_origin_code"),
                F.col("_state").alias("_origin_state"),
            ),
            F.col("ORIGIN_AIRPORT") == F.col("_origin_code"),
            "left",
        )
        .join(
            known.select(F.col("_airport_code").alias("_destination_code")),
            F.col("DESTINATION_AIRPORT") == F.col("_destination_code"),
            "left",
        )
        .join(
            state_holidays,
            (flight_date == F.col("_holiday_date"))
            & (F.col("_origin_state") == F.col("_holiday_state")),
            "left",
        )
    )
    return coded.select(
        flight_date.alias("flight_date"),
        F.col("YEAR").cast("int").alias("year"),
        F.col("MONTH").cast("int").alias("month"),
        F.col("DAY").cast("int").alias("day"),
        F.col("DAY_OF_WEEK").cast("int").alias("day_of_week"),
        F.col("AIRLINE").alias("airline_code"),
        F.col("FLIGHT_NUMBER").cast("int").alias("flight_number"),
        F.col("TAIL_NUMBER").alias("tail_number"),
        F.col("_origin_code").alias("origin_airport_code"),
        F.col("_destination_code").alias("destination_airport_code"),
        F.col("ORIGIN_AIRPORT").alias("origin_airport_raw"),
        F.col("DESTINATION_AIRPORT").alias("destination_airport_raw"),
        F.col("_holiday_state").isNotNull().alias("origin_state_holiday"),
        departure.alias("scheduled_departure"),
        hour.alias("scheduled_departure_hour"),
        minute.alias("scheduled_departure_minute"),
        F.lpad("SCHEDULED_ARRIVAL", 4, "0").alias("scheduled_arrival"),
        F.concat(
            F.date_format(flight_date, "yyyy-MM-dd"),
            F.lit("T"),
            F.lpad(hour.cast("string"), 2, "0"),
            F.lit(":00"),
        ).alias("departure_local_time"),
        F.col("SCHEDULED_TIME").cast("int").alias("scheduled_time_minutes"),
        F.col("DISTANCE").cast("int").alias("distance_miles"),
        F.lpad("DEPARTURE_TIME", 4, "0").alias("departure_time"),
        F.col("DEPARTURE_DELAY").cast("int").alias("departure_delay_minutes"),
        F.col("TAXI_OUT").cast("int").alias("taxi_out_minutes"),
        F.lpad("WHEELS_OFF", 4, "0").alias("wheels_off"),
        F.col("ELAPSED_TIME").cast("int").alias("elapsed_time_minutes"),
        F.col("AIR_TIME").cast("int").alias("air_time_minutes"),
        F.lpad("WHEELS_ON", 4, "0").alias("wheels_on"),
        F.col("TAXI_IN").cast("int").alias("taxi_in_minutes"),
        F.lpad("ARRIVAL_TIME", 4, "0").alias("arrival_time"),
        F.col("ARRIVAL_DELAY").cast("int").alias("arrival_delay_minutes"),
        (F.col("DIVERTED") == "1").alias("is_diverted"),
        (F.col("CANCELLED") == "1").alias("is_cancelled"),
        F.nullif(F.trim("CANCELLATION_REASON"), F.lit("")).alias("cancellation_reason"),
        F.col("AIR_SYSTEM_DELAY").cast("int").alias("air_system_delay_minutes"),
        F.col("SECURITY_DELAY").cast("int").alias("security_delay_minutes"),
        F.col("AIRLINE_DELAY").cast("int").alias("airline_delay_minutes"),
        F.col("LATE_AIRCRAFT_DELAY").cast("int").alias("late_aircraft_delay_minutes"),
        F.col("WEATHER_DELAY").cast("int").alias("weather_delay_minutes"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Controles
# MAGIC
# MAGIC Cuentan filas, no las borran. La clave nula mira las seis columnas de la clave natural. La
# MAGIC duplicada agrupa por esas seis y cuenta grupos con más de una fila. El tercer control suma
# MAGIC aerolíneas que no están en `airlines` y vuelos con origen o destino nulo. `passed` es
# MAGIC verdadero cuando `failed_rows` es 0.
# MAGIC
# MAGIC En la corrida de referencia los dos primeros controles dieron 0. El tercero dio 486.165,
# MAGIC todos los vuelos de octubre. El notebook muestra el resultado y sigue.

# COMMAND ----------

def quality_results(spark: SparkSession, catalog: str) -> DataFrame:
    """Tres controles sobre lo que quedó escrito en Silver."""
    flights = spark.table(qualified(catalog, "silver", "flights"))
    airlines = spark.table(qualified(catalog, "silver", "airlines"))
    airports = spark.table(qualified(catalog, "silver", "airports"))

    null_key = flights.where(
        F.col("flight_date").isNull()
        | F.col("airline_code").isNull()
        | F.col("flight_number").isNull()
        | F.col("origin_airport_raw").isNull()
        | F.col("destination_airport_raw").isNull()
        | F.col("scheduled_departure").isNull()
    ).count()
    duplicated = flights.groupBy(*FLIGHT_KEY).count().where(F.col("count") > 1).count()
    unknown_airline = flights.join(airlines, "airline_code", "left_anti").count()
    unresolved_airport = flights.where(
        F.col("origin_airport_code").isNull() | F.col("destination_airport_code").isNull()
    ).count()
    unknown_reference = unknown_airline + unresolved_airport

    rows = [
        ("clave_natural_nula", null_key),
        ("clave_natural_duplicada", duplicated),
        ("aerolinea_o_aeropuerto_inexistente", unknown_reference),
    ]
    return spark.createDataFrame(rows, "rule STRING, failed_rows LONG").withColumn(
        "passed", F.col("failed_rows") == 0
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Escritura
# MAGIC
# MAGIC Primero aerolíneas, aeropuertos, feriados y clima. Después los vuelos, usando los
# MAGIC dataframes de aeropuertos y de feriados ya conformados. Al final, `quality_results`. Cada
# MAGIC tabla se reemplaza con overwrite de Delta. El notebook no pide parámetros: escribe en el
# MAGIC catálogo de arriba.

# COMMAND ----------

def _write(spark, catalog: str, batch_id: str, table: str, df: DataFrame) -> None:
    rows = overwrite(with_batch(df, batch_id), qualified(catalog, "silver", table))
    print(f"silver.{table}: {rows} filas")


def build_silver(spark: SparkSession, catalog: str, batch_id: str) -> None:
    """Reemplaza las tablas de Silver. Primero las dimensiones, después los vuelos y los controles."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.silver")

    airlines = conform_airlines(spark.table(qualified(catalog, "bronze", "airlines")))
    airports = conform_airports(spark.table(qualified(catalog, "bronze", "airports")))
    holidays = conform_holidays(spark.table(qualified(catalog, "bronze", "holidays")))
    hourly = unique_local_hours(hourly_rows(spark.table(qualified(catalog, "bronze", "weather_raw"))))
    weather = conform_weather(hourly)
    _write(spark, catalog, batch_id, "airlines", airlines)
    _write(spark, catalog, batch_id, "airports", airports)
    _write(spark, catalog, batch_id, "holidays", holidays)
    _write(spark, catalog, batch_id, "weather_hourly", weather)

    flights = conform_flights(
        spark.table(qualified(catalog, "bronze", "flights")), airports, holidays
    )
    _write(spark, catalog, batch_id, "flights", flights)
    _write(spark, catalog, batch_id, "quality_results", quality_results(spark, catalog))


def run_notebook() -> None:
    dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
    catalog = dbutils.widgets.get("catalog")
    batch_id = resolve_batch_id("")
    build_silver(spark, catalog, batch_id)
    display(spark.table(qualified(catalog, "silver", "quality_results")))


try:
    dbutils
except NameError:
    pass
else:
    run_notebook()
