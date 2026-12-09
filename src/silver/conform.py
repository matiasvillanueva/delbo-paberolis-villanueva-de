"""De las tablas crudas de Bronze a las tablas tipadas de Silver. No filtra vuelos."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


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
    """Una fila por feriado. is_federal marca los que Nager.Date publica como nacionales.

    Un feriado limitado a algunos estados llega con global = false y no se usa como feriado
    federal en el calendario ni en las predictoras.
    """
    return holidays.select(
        F.to_date("date").alias("holiday_date"),
        F.col("localName").alias("local_name"),
        F.col("name").alias("name"),
        F.col("countryCode").alias("country_code"),
        F.col("global").cast("boolean").alias("is_federal"),
        F.col("types").alias("types"),
    )


def conform_weather(weather: DataFrame) -> DataFrame:
    """Una fila por aeropuerto y hora local. Las seis mediciones quedan en double.

    precipitation_mm y snowfall_cm son el acumulado de la hora previa, que es lo que devuelve
    la API. No se corren de hora: el nombre de la columna lo dice.
    """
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


def conform_flights(flights: DataFrame, airports: DataFrame) -> DataFrame:
    """Una fila por vuelo programado, con tipos y con el código IATA resuelto.

    El código de aeropuerto queda nulo cuando el CSV trae el id numérico de octubre de 2015
    o un código que no está en airports. El valor crudo se conserva. La clave natural es
    fecha + aerolínea + número + origen crudo + destino crudo + salida programada: sin el
    destino hay dos vuelos distintos que comparten el resto.
    """
    known = airports.select(F.col("airport_code").alias("_airport_code"))
    departure = F.lpad("SCHEDULED_DEPARTURE", 4, "0")
    hour = F.when(departure == "2400", F.lit(0)).otherwise(F.substring(departure, 1, 2).cast("int"))
    minute = F.when(departure == "2400", F.lit(0)).otherwise(F.substring(departure, 3, 2).cast("int"))
    flight_date = F.to_date(F.concat_ws("-", "YEAR", F.lpad("MONTH", 2, "0"), F.lpad("DAY", 2, "0")))

    coded = flights.join(
        known.select(F.col("_airport_code").alias("_origin_code")),
        F.col("ORIGIN_AIRPORT") == F.col("_origin_code"),
        "left",
    ).join(
        known.select(F.col("_airport_code").alias("_destination_code")),
        F.col("DESTINATION_AIRPORT") == F.col("_destination_code"),
        "left",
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
