"""Full load de Silver a partir de Bronze."""

from pyspark.sql import SparkSession

from src.silver.conform import (
    conform_airlines,
    conform_airports,
    conform_flights,
    conform_holidays,
    conform_weather,
)
from src.silver.quality import quality_results
from src.tables import overwrite, qualified, with_batch

TABLES = ("airlines", "airports", "holidays", "weather_hourly", "flights", "quality_results")


def build_silver(spark: SparkSession, catalog: str, batch_id: str) -> None:
    """Reemplaza las tablas de Silver. Primero las dimensiones, después los vuelos y los controles."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.silver")

    airlines = conform_airlines(spark.table(qualified(catalog, "bronze", "airlines")))
    airports = conform_airports(spark.table(qualified(catalog, "bronze", "airports")))
    holidays = conform_holidays(spark.table(qualified(catalog, "bronze", "holidays")))
    weather = conform_weather(spark.table(qualified(catalog, "bronze", "weather_hourly")))
    _write(spark, catalog, batch_id, "airlines", airlines)
    _write(spark, catalog, batch_id, "airports", airports)
    _write(spark, catalog, batch_id, "holidays", holidays)
    _write(spark, catalog, batch_id, "weather_hourly", weather)

    flights = conform_flights(spark.table(qualified(catalog, "bronze", "flights")), airports)
    _write(spark, catalog, batch_id, "flights", flights)
    _write(spark, catalog, batch_id, "quality_results", quality_results(spark, catalog))


def _write(spark, catalog, batch_id, table, df) -> None:
    rows = overwrite(with_batch(df, batch_id), qualified(catalog, "silver", table))
    print(f"silver.{table}: {rows} filas")
