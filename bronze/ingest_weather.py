# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: clima horario de Open-Meteo
# MAGIC
# MAGIC Corre después de `ingest_flights`. Elige los `top_n` aeropuertos de origen con más vuelos
# MAGIC que tienen coordenada y hace una llamada por aeropuerto, con el rango de fechas en que
# MAGIC tiene salidas. Cada corrida vuelve a pedir todo y reemplaza dos tablas:
# MAGIC
# MAGIC - `weather_raw`: el JSON crudo de cada aeropuerto y la URL pedida.
# MAGIC - `weather_hourly`: una fila por aeropuerto y hora local en la que sale al menos un vuelo.
# MAGIC
# MAGIC Un año de un aeropuerto pesa cerca de 15,6 llamadas del plan gratuito, así que 50
# MAGIC aeropuertos consumen unas 780 de las 10.000 diarias. El notebook espera entre llamadas
# MAGIC para no pasar las 600 por minuto y reintenta si la API responde 429.

# COMMAND ----------

import os
import sys

# El notebook corre desde bronze/. El paquete src vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from src.bronze.audit import batch_log, resolve_batch_id
from src.bronze.weather import load_weather

# COMMAND ----------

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

# COMMAND ----------

load_weather(spark, catalog, batch_id, start_date, end_date, top_n)

# COMMAND ----------

display(batch_log(spark, catalog, batch_id))
