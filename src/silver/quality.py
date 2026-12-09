"""Controles de Silver. El resultado queda en silver.quality_results; no frena la corrida.

Un control con filas fallidas se registra igual: los códigos numéricos de octubre no tienen
aeropuerto en la dimensión y eso es un dato, no un error de la carga.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.tables import qualified

FLIGHT_KEY = (
    "flight_date",
    "airline_code",
    "flight_number",
    "origin_airport_raw",
    "destination_airport_raw",
    "scheduled_departure",
)


def quality_results(spark: SparkSession, catalog: str) -> DataFrame:
    """Tres controles sobre lo que quedó escrito en Silver."""
    flights = spark.table(qualified(catalog, "silver", "flights"))
    airlines = spark.table(qualified(catalog, "silver", "airlines"))
    airports = spark.table(qualified(catalog, "silver", "airports"))

    null_key = flights.where(
        F.col("flight_date").isNull()
        | F.col("airline_code").isNull()
        | F.col("flight_number").isNull()
        | F.col("origin_airport_raw").isNull()
        | F.col("destination_airport_raw").isNull()
        | F.col("scheduled_departure").isNull()
    ).count()
    duplicated = flights.groupBy(*FLIGHT_KEY).count().where(F.col("count") > 1).count()
    unknown_airline = flights.join(airlines, "airline_code", "left_anti").count()
    unresolved_airport = flights.where(
        F.col("origin_airport_code").isNull() | F.col("destination_airport_code").isNull()
    ).count()
    unknown_reference = unknown_airline + unresolved_airport

    rows = [
        ("clave_natural_nula", null_key),
        ("clave_natural_duplicada", duplicated),
        ("aerolinea_o_aeropuerto_inexistente", unknown_reference),
    ]
    return spark.createDataFrame(rows, "rule STRING, failed_rows LONG").withColumn(
        "passed", F.col("failed_rows") == 0
    )
