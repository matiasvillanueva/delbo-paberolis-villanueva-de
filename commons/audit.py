"""Trazabilidad de cada carga de Bronze: qué se cargó y qué no se pudo cargar.

Los tres notebooks de Bronze envuelven su escritura con `audited_load`. Silver y Gold
no lo usan: sus controles viven en sus propias tablas.
"""

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commons.tables import qualified

INGESTION_LOG = "ingestion_log"
INGESTION_REJECTS = "ingestion_rejects"

LOG_SCHEMA = (
    "batch_id STRING, target_table STRING, source_uri STRING, started_at TIMESTAMP, "
    "finished_at TIMESTAMP, status STRING, rows_written BIGINT, rows_rejected BIGINT, "
    "error STRING, raw_response STRING"
)
REJECTS_SCHEMA = (
    "batch_id STRING, target_table STRING, source_uri STRING, rejected_at TIMESTAMP, "
    "reason STRING, raw_record STRING"
)


@dataclass
class Reject:
    """Algo que no se pudo ingestar: de dónde venía, por qué y, si existe, el registro crudo."""

    source_uri: str
    reason: str
    raw_record: str | None = None


@dataclass
class Load:
    """Resultado de una carga. El notebook lo completa dentro de `audited_load`."""

    rows_written: int = 0
    rejects: list[Reject] = field(default_factory=list)
    raw_response: str | None = None


@contextmanager
def audited_load(
    spark: SparkSession, catalog: str, batch_id: str, target_table: str, source_uri: str
):
    """Registra una carga, termine bien o mal.

    Los rechazos de la tabla destino se reemplazan en cada corrida, así una corrida limpia
    no deja rechazos viejos. Si la carga falla, el error queda como rechazo y en el log, y
    la excepción sigue su curso para que el notebook falle. El overwrite de la tabla de
    datos ocurre dentro del bloque, después de leer; el log se escribe en el `finally`.
    """
    started_at = datetime.now(timezone.utc)
    load = Load()
    error = None
    try:
        yield load
    except BaseException as failure:
        # BaseException para que una corrida cancelada no quede registrada como exitosa.
        error = f"{type(failure).__name__}: {failure}"
        load.rejects.append(Reject(source_uri, error))
        raise
    finally:
        finished_at = datetime.now(timezone.utc)
        _replace_rejects(spark, catalog, batch_id, target_table, finished_at, load.rejects)
        _append_log(
            spark,
            catalog,
            (
                batch_id,
                target_table,
                source_uri,
                started_at,
                finished_at,
                "failed" if error else "ok",
                load.rows_written,
                len(load.rejects),
                error,
                load.raw_response,
            ),
        )


def batch_log(spark: SparkSession, catalog: str, batch_id: str) -> DataFrame:
    """Resumen de las cargas de un lote, sin la respuesta cruda."""
    return (
        spark.table(qualified(catalog, "bronze", INGESTION_LOG))
        .where(F.col("batch_id") == batch_id)
        .drop("raw_response")
        .orderBy("started_at")
    )


def _replace_rejects(spark, catalog, batch_id, target_table, rejected_at, rejects) -> None:
    name = qualified(catalog, "bronze", INGESTION_REJECTS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({REJECTS_SCHEMA}) USING DELTA")
    rows = [
        (batch_id, target_table, reject.source_uri, rejected_at, reject.reason, reject.raw_record)
        for reject in rejects
    ]
    (
        spark.createDataFrame(rows, REJECTS_SCHEMA)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"target_table = '{target_table}'")
        .saveAsTable(name)
    )


def _append_log(spark, catalog, row) -> None:
    name = qualified(catalog, "bronze", INGESTION_LOG)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({LOG_SCHEMA}) USING DELTA")
    spark.createDataFrame([row], LOG_SCHEMA).write.format("delta").mode("append").saveAsTable(name)
