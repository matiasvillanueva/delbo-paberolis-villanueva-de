# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: feriados de Nager.Date
# MAGIC
# MAGIC Corre después de `ingest_flights`. Hace una llamada por año del rango y reemplaza la tabla
# MAGIC `holidays` con los feriados de Estados Unidos cuya fecha aparece en `flights`.
# MAGIC
# MAGIC La respuesta completa de la API queda en `ingestion_log.raw_response`.

# COMMAND ----------

import os
import sys

# El notebook corre desde bronze/. El paquete src vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from src.bronze.audit import batch_log, resolve_batch_id
from src.bronze.holidays import load_holidays

# COMMAND ----------

dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
dbutils.widgets.text("batch_id", "")
dbutils.widgets.text("start_date", "2015-01-01")
dbutils.widgets.text("end_date", "2015-12-31")

catalog = dbutils.widgets.get("catalog")
batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
start_date = dbutils.widgets.get("start_date")
end_date = dbutils.widgets.get("end_date")

# COMMAND ----------

load_holidays(spark, catalog, batch_id, start_date, end_date)

# COMMAND ----------

display(batch_log(spark, catalog, batch_id))
