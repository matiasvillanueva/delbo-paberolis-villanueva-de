"""Full load de los CSV de Kaggle y las claves de fecha y hora que usan clima y feriados."""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.bronze.audit import Reject, audited_load
from src.bronze.config import CSV_FILES
from src.bronze.tables import overwrite_table, table_name, with_batch

CORRUPT_RECORD = "_corrupt_record"


def load_flights(spark: SparkSession, catalog: str, batch_id: str, volume_path: str) -> None:
    """Carga los tres CSV del volume, cada uno en su tabla."""
    for table, file_name in CSV_FILES.items():
        load_csv(spark, catalog, batch_id, table, f"{volume_path.rstrip('/')}/{file_name}")


def load_csv(spark: SparkSession, catalog: str, batch_id: str, table: str, path: str) -> None:
    """Reemplaza una tabla con el contenido de un CSV, con todas las columnas como texto.

    Las líneas que no tienen las columnas del encabezado no entran a la tabla: quedan en
    ingestion_rejects con la línea cruda.
    """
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
        load.rows_written = overwrite_table(with_batch(rows, batch_id), table_name(catalog, table))


def flight_date() -> Column:
    """Fecha del vuelo como texto ISO (yyyy-mm-dd), armada con las columnas crudas."""
    return F.concat_ws("-", F.col("YEAR"), F.lpad("MONTH", 2, "0"), F.lpad("DAY", 2, "0"))


def departure_hour() -> Column:
    """Hora local de salida programada, truncada a la hora (yyyy-mm-ddTHH:00)."""
    hour = F.substring(F.lpad("SCHEDULED_DEPARTURE", 4, "0"), 1, 2)
    return F.concat(flight_date(), F.lit("T"), hour, F.lit(":00"))


def flights_in_range(flights: DataFrame, start_date: str, end_date: str) -> DataFrame:
    """Vuelos cuya fecha cae entre las dos fechas ISO, inclusive."""
    return flights.where(flight_date().between(start_date, end_date))
