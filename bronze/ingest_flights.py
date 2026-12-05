# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: vuelos, aerolíneas y aeropuertos
# MAGIC
# MAGIC Full load de los tres CSV de Kaggle que están en el volume. Cada archivo reemplaza su tabla
# MAGIC (`airlines`, `airports`, `flights`) con todas las columnas como texto, tal como llegan, más
# MAGIC `_source_file`, `_batch_id` y `_ingested_at`.
# MAGIC
# MAGIC Cada carga queda en `ingestion_log`. Las líneas mal formadas quedan en `ingestion_rejects`.
# MAGIC Este notebook corre primero: clima y feriados leen estas tablas.

# COMMAND ----------

import os
import sys

# El notebook corre desde bronze/. El paquete src vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from src.bronze.audit import batch_log, resolve_batch_id
from src.bronze.flights import load_flights

# COMMAND ----------

dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
dbutils.widgets.text("batch_id", "")
dbutils.widgets.text("volume_path", "/Volumes/delbo-paberolis-villanueva-de/bronze/csv")

catalog = dbutils.widgets.get("catalog")
batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
volume_path = dbutils.widgets.get("volume_path")

# COMMAND ----------

load_flights(spark, catalog, batch_id, volume_path)

# COMMAND ----------

display(batch_log(spark, catalog, batch_id))
