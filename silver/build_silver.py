# Databricks notebook source
# MAGIC %md
# MAGIC # Silver
# MAGIC
# MAGIC Full load desde Bronze. Tipa vuelos, aerolíneas, aeropuertos, clima y feriados, y resuelve
# MAGIC el código IATA de cada aeropuerto. Los códigos numéricos de octubre quedan nulos y se
# MAGIC conserva el valor crudo.
# MAGIC
# MAGIC Al final escribe `quality_results` con tres controles. Un control que no pasa queda
# MAGIC registrado; no corta la corrida.

# COMMAND ----------

import os
import sys

# El notebook corre desde silver/. El paquete src vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from src.bronze.audit import resolve_batch_id
from src.silver.build import build_silver
from src.tables import qualified

CATALOG = "delbo-paberolis-villanueva-de"

# COMMAND ----------

build_silver(spark, CATALOG, resolve_batch_id(""))

# COMMAND ----------

display(spark.table(qualified(CATALOG, "silver", "quality_results")))
