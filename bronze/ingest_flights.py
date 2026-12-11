# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: vuelos, aerolíneas y aeropuertos
# MAGIC
# MAGIC Full load de los tres CSV del volume. Cada archivo reemplaza su tabla (`airlines`,
# MAGIC `airports`, `flights`) con todas las columnas como texto, tal como llegan, más
# MAGIC `_source_file`, `_batch_id` y `_ingested_at`.
# MAGIC
# MAGIC No se castea, no se renombra y no se corrige el código de aeropuerto. Octubre trae ids
# MAGIC numéricos en origen y destino: eso se resuelve en Silver. Bronze tiene que poder
# MAGIC reprocesar aunque cambie la regla de limpieza.
# MAGIC
# MAGIC Cada corrida vuelve a leer el archivo completo y hace overwrite. Re-ejecutar no duplica
# MAGIC filas. El overwrite ocurre después de una lectura exitosa, así que un fallo deja el dato
# MAGIC anterior. Este notebook corre primero: clima y feriados leen estas tablas.
# MAGIC
# MAGIC La escritura y el log están en `commons`. Acá está la lectura del CSV.

# COMMAND ----------

import os
import sys

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# El notebook corre desde bronze/. commons vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from commons.audit import Reject, audited_load, batch_log
from commons.batch import resolve_batch_id
from commons.tables import overwrite, qualified, with_batch

# Tabla destino -> archivo dentro del volume.
CSV_FILES = {
    "airlines": "airlines.csv",
    "airports": "airports.csv",
    "flights": "flights.csv",
}
CORRUPT_RECORD = "_corrupt_record"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura fiel del CSV
# MAGIC
# MAGIC Las columnas se leen como string, con el nombre de origen. Una columna `_corrupt_record`
# MAGIC separa las líneas que no tienen las columnas del encabezado: no entran a la tabla, van a
# MAGIC `ingestion_rejects` con la línea cruda. Así no se arregla un tipo y tampoco se pierde una
# MAGIC línea mala en silencio.
# MAGIC
# MAGIC `audited_load` registra la carga. Si termina bien, el log queda en `ok`. Si falla o se
# MAGIC cancela, registra el error y vuelve a lanzar la excepción para que el notebook falle.

# COMMAND ----------

def load_csv(spark, catalog: str, batch_id: str, table: str, path: str) -> None:
    """Reemplaza una tabla con el contenido de un CSV, con todas las columnas como texto."""
    with audited_load(spark, catalog, batch_id, table, path) as load:
        columns = spark.read.option("header", True).csv(path).columns
        schema = StructType([StructField(name, StringType()) for name in [*columns, CORRUPT_RECORD]])
        raw = (
            spark.read.schema(schema)
            .option("header", True)
            .option("columnNameOfCorruptRecord", CORRUPT_RECORD)
            .csv(path)
        )

        # Se traen todas las columnas: Spark rechaza un scan de CSV que pide solo la
        # columna de registro corrupto.
        malformed = raw.where(F.col(CORRUPT_RECORD).isNotNull()).collect()
        reason = f"La línea no tiene las {len(columns)} columnas del encabezado"
        load.rejects.extend(Reject(path, reason, row[CORRUPT_RECORD]) for row in malformed)

        rows = (
            raw.where(F.col(CORRUPT_RECORD).isNull())
            .drop(CORRUPT_RECORD)
            .withColumn("_source_file", F.lit(path))
        )
        load.rows_written = overwrite(with_batch(rows, batch_id), qualified(catalog, "bronze", table))


def load_flights(spark, catalog: str, batch_id: str, volume_path: str) -> None:
    """Carga los tres CSV del volume, cada uno en su tabla."""
    for table, file_name in CSV_FILES.items():
        load_csv(spark, catalog, batch_id, table, f"{volume_path.rstrip('/')}/{file_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Corrida
# MAGIC
# MAGIC Defaults: catálogo `delbo-paberolis-villanueva-de`, lote igual al timestamp UTC si el
# MAGIC widget viene vacío, volume `/Volumes/delbo-paberolis-villanueva-de/bronze/csv`.
# MAGIC Al final se muestra el log de este lote, sin el cuerpo crudo.

# COMMAND ----------

def run_notebook() -> None:
    dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
    dbutils.widgets.text("batch_id", "")
    dbutils.widgets.text("volume_path", "/Volumes/delbo-paberolis-villanueva-de/bronze/csv")

    catalog = dbutils.widgets.get("catalog")
    batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
    volume_path = dbutils.widgets.get("volume_path")

    load_flights(spark, catalog, batch_id, volume_path)
    display(batch_log(spark, catalog, batch_id))


try:
    dbutils
except NameError:
    pass
else:
    run_notebook()
