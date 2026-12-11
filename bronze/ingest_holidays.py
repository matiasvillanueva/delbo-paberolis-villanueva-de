# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: feriados de Nager.Date
# MAGIC
# MAGIC Corre después de `ingest_flights`. Una llamada por año del rango a Nager.Date y reemplaza
# MAGIC `holidays` con los feriados de Estados Unidos cuya fecha aparece en `flights`. Un feriado
# MAGIC de un día sin vuelos no entra: no se puede unir con nada.
# MAGIC
# MAGIC La respuesta completa queda en `ingestion_log.raw_response`, para poder rearmar la tabla
# MAGIC sin volver a la API. Los campos no se renombran. Una misma fecha puede tener varias filas
# MAGIC (feriado federal y feriados estatales). Cuál es nacional lo decide Silver, con `global`.
# MAGIC
# MAGIC Para el rango de este trabajo es una sola llamada:
# MAGIC `https://date.nager.at/api/v3/PublicHolidays/2015/US`.

# COMMAND ----------

import json
import os
import sys

# El notebook corre desde bronze/. commons vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from commons.audit import audited_load, batch_log
from commons.batch import resolve_batch_id
from commons.flights import flight_date, flights_in_range
from commons.http import fetch
from commons.tables import overwrite, qualified, with_batch

NAGER_HOLIDAYS_URL = "https://date.nager.at/api/v3/PublicHolidays/{year}/{country}"
HOLIDAYS_COUNTRY = "US"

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qué se guarda
# MAGIC
# MAGIC Se piden todos los feriados del año y se descartan los que no coinciden con una fecha de
# MAGIC `flights`. La fecha del vuelo se arma con `commons.flights.flight_date`, la misma que usa
# MAGIC el clima, para que las dos fuentes hablen de los mismos días.
# MAGIC
# MAGIC `fetch` reintenta 429, 5xx y fallas de red. Otro 4xx corta: el pedido está mal y repetirlo
# MAGIC no lo arregla.

# COMMAND ----------

def load_holidays(spark, catalog: str, batch_id: str, start_date: str, end_date: str) -> None:
    """Pide los feriados de cada año del rango y reemplaza la tabla holidays.

    La respuesta completa de la API queda en ingestion_log, una por línea si el rango
    abarca más de un año.
    """
    years = range(int(start_date[:4]), int(end_date[:4]) + 1)
    urls = [NAGER_HOLIDAYS_URL.format(year=year, country=HOLIDAYS_COUNTRY) for year in years]

    with audited_load(spark, catalog, batch_id, "holidays", ", ".join(urls)) as load:
        flights = flights_in_range(
            spark.table(qualified(catalog, "bronze", "flights")), start_date, end_date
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
        load.rows_written = overwrite(with_batch(holidays, batch_id), qualified(catalog, "bronze", "holidays"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Corrida
# MAGIC
# MAGIC Defaults: catálogo `delbo-paberolis-villanueva-de`, lote igual al timestamp si viene vacío,
# MAGIC rango `2015-01-01` a `2015-12-31`.

# COMMAND ----------

def run_notebook() -> None:
    dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
    dbutils.widgets.text("batch_id", "")
    dbutils.widgets.text("start_date", "2015-01-01")
    dbutils.widgets.text("end_date", "2015-12-31")

    catalog = dbutils.widgets.get("catalog")
    batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
    start_date = dbutils.widgets.get("start_date")
    end_date = dbutils.widgets.get("end_date")

    load_holidays(spark, catalog, batch_id, start_date, end_date)
    display(batch_log(spark, catalog, batch_id))


try:
    dbutils
except NameError:
    pass
else:
    run_notebook()
