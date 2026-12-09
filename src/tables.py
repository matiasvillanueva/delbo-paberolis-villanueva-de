"""Escritura de full load compartida por Silver y Gold."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def qualified(catalog: str, schema: str, table: str) -> str:
    """Nombre completo de una tabla. El catálogo va entre backticks porque puede tener guiones."""
    return f"`{catalog}`.{schema}.{table}"


def with_batch(df: DataFrame, batch_id: str) -> DataFrame:
    """Agrega el lote y el momento de la carga."""
    return df.withColumn("_batch_id", F.lit(batch_id)).withColumn(
        "_ingested_at", F.current_timestamp()
    )


def overwrite(df: DataFrame, name: str) -> int:
    """Reemplaza la tabla por el snapshot de esta corrida y devuelve cuántas filas quedaron.

    El overwrite de Delta es atómico: si la transformación falla antes, la tabla conserva
    el snapshot anterior.
    """
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    return df.sparkSession.table(name).count()


def comment_on(spark, table: str, table_comment: str, columns: dict[str, str]) -> None:
    """Carga el comentario de la tabla y el de cada columna en Unity Catalog."""
    spark.sql(f"COMMENT ON TABLE {table} IS '{_quote(table_comment)}'")
    for column, comment in columns.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT '{_quote(comment)}'")


def _quote(text: str) -> str:
    return text.replace("'", "''")
