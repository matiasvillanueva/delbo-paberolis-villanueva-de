"""Full load de los feriados de Nager.Date que caen en una fecha con vuelos."""

import json

from pyspark.sql import SparkSession

from src.bronze.audit import audited_load
from src.bronze.config import FLIGHTS, HOLIDAYS, HOLIDAYS_COUNTRY, NAGER_HOLIDAYS_URL
from src.bronze.flights import flight_date, flights_in_range
from src.bronze.http import fetch
from src.bronze.tables import overwrite_table, table_name, with_batch

# Los campos tal como los devuelve la API.
HOLIDAY_FIELDS = (
    "date",
    "localName",
    "name",
    "countryCode",
    "fixed",
    "global",
    "counties",
    "launchYear",
    "types",
)
HOLIDAYS_SCHEMA = (
    "`date` STRING, localName STRING, name STRING, countryCode STRING, fixed BOOLEAN, "
    "`global` BOOLEAN, counties ARRAY<STRING>, launchYear INT, types ARRAY<STRING>, "
    "_source_url STRING"
)


def load_holidays(
    spark: SparkSession, catalog: str, batch_id: str, start_date: str, end_date: str
) -> None:
    """Pide los feriados de cada año del rango y reemplaza la tabla holidays.

    La respuesta completa de la API queda en ingestion_log, una por línea si el rango
    abarca más de un año.
    """
    years = range(int(start_date[:4]), int(end_date[:4]) + 1)
    urls = [NAGER_HOLIDAYS_URL.format(year=year, country=HOLIDAYS_COUNTRY) for year in years]

    with audited_load(spark, catalog, batch_id, HOLIDAYS, ", ".join(urls)) as load:
        flights = flights_in_range(
            spark.table(table_name(catalog, FLIGHTS)), start_date, end_date
        )
        flight_dates = {
            row.flight_date
            for row in flights.select(flight_date().alias("flight_date")).distinct().collect()
        }

        bodies = [fetch(url) for url in urls]
        load.raw_response = "\n".join(bodies)

        rows = [
            (*(holiday.get(name) for name in HOLIDAY_FIELDS), url)
            for url, body in zip(urls, bodies)
            for holiday in json.loads(body)
            if holiday["date"] in flight_dates
        ]
        holidays = spark.createDataFrame(rows, HOLIDAYS_SCHEMA)
        load.rows_written = overwrite_table(
            with_batch(holidays, batch_id), table_name(catalog, HOLIDAYS)
        )
