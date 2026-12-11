"""Nombre de tabla y escritura de full load. Lo usan Bronze, Silver y Gold."""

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
    el snapshot anterior. Por eso re-ejecutar un full load no duplica filas.
    """
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    return df.sparkSession.table(name).count()


def comment_on(spark, table: str, table_comment: str, columns: dict[str, str]) -> None:
    """Carga el comentario de la tabla y el de cada columna en Unity Catalog.

    Gold lo usa como diccionario: qué es la columna, de dónde sale y si se conoce antes
    de la salida. El overwrite no conserva comentarios, así que se vuelven a aplicar
    después de escribir.
    """
    spark.sql(f"COMMENT ON TABLE {table} IS '{_quote(table_comment)}'")
    for column, comment in columns.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT '{_quote(comment)}'")


def _quote(text: str) -> str:
    return text.replace("'", "''")
