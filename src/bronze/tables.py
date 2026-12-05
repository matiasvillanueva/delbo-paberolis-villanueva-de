"""Nombres de tabla y escritura de full load."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.bronze.config import SCHEMA


def table_name(catalog: str, table: str) -> str:
    """Nombre completo de una tabla Bronze. El catálogo va entre backticks porque puede tener guiones."""
    return f"`{catalog}`.{SCHEMA}.{table}"


def with_batch(df: DataFrame, batch_id: str) -> DataFrame:
    """Agrega el lote y el momento de la carga."""
    return df.withColumn("_batch_id", F.lit(batch_id)).withColumn(
        "_ingested_at", F.current_timestamp()
    )


def overwrite_table(df: DataFrame, name: str) -> int:
    """Reemplaza la tabla por el snapshot de esta corrida y devuelve cuántas filas quedaron.

    El overwrite de Delta es atómico: si la lectura falla a mitad de camino, la tabla
    conserva el snapshot anterior.
    """
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    return df.sparkSession.table(name).count()
