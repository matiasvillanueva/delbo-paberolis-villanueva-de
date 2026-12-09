# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: tabla de entrenamiento
# MAGIC
# MAGIC Arma `ml_flight_delay_training`: una fila por vuelo completado con clima en el origen,
# MAGIC la etiqueta de llegada demorada 15 minutos o más, y predictoras que se conocen antes de
# MAGIC la salida. La partición es temporal.
# MAGIC
# MAGIC Es el dataset que haría posible entrenar. Este notebook no entrena ningún modelo.
# MAGIC `ml_population_log` dice cuántas filas entran y cuántas se excluyen.

# COMMAND ----------

import os
import sys

# El notebook corre desde gold/. El paquete src vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from src.bronze.audit import resolve_batch_id
from src.gold.training import build_training
from src.tables import qualified

CATALOG = "delbo-paberolis-villanueva-de"

# COMMAND ----------

build_training(spark, CATALOG, resolve_batch_id(""), "2015-08-31", "2015-10-31")

# COMMAND ----------

display(spark.table(qualified(CATALOG, "gold", "ml_population_log")))
