# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: modelo estrella
# MAGIC
# MAGIC Full load desde Silver. Publica `fact_flights` y las dimensiones de fecha, aerolínea,
# MAGIC aeropuerto y clima. Cada vuelo, también cancelado o desviado, queda vinculado a las cinco.
# MAGIC Si el origen no tiene clima o el código de aeropuerto no se pudo resolver, la clave apunta
# MAGIC al miembro `-1` (sin dato).
# MAGIC
# MAGIC Con estas tablas se responden las tres preguntas de puntualidad, en `gold/preguntas.sql`.
# MAGIC No entrena ningún modelo.

# COMMAND ----------

import os
import sys

# El notebook corre desde gold/. El paquete src vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from src.bronze.audit import resolve_batch_id
from src.gold.star import build_star
from src.tables import qualified

CATALOG = "delbo-paberolis-villanueva-de"

# COMMAND ----------

build_star(spark, CATALOG, resolve_batch_id(""))

# COMMAND ----------

display(spark.table(qualified(CATALOG, "gold", "fact_flights")).groupBy("weather_sk").count())
