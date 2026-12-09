"""Tabla de entrenamiento. Una fila por vuelo completado con clima en el origen.

El momento de predicción es antes de la salida programada. Las tasas históricas usan solo
vuelos completados de días anteriores, igual que prior_delay_rates. La demora de este vuelo
entra únicamente en la etiqueta.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.tables import comment_on, overwrite, qualified, with_batch

LABEL = "arrival_delayed_15"

TABLE_COMMENT = (
    "Una fila por vuelo completado con clima en el origen, para predecir si la llegada se "
    "demora 15 minutos o más. Las predictoras se conocen antes de la salida programada. "
    "El clima es de reanálisis, no un pronóstico: se asume un pronóstico perfecto. "
    "dataset_split parte por fecha: entrenamiento hasta train_end, validación hasta valid_end "
    "y el resto es prueba."
)

COLUMNS = {
    "flight_date": "Metadato de la fila, no es predictora. Fecha del vuelo.",
    "airline_code": "Predictora de ruta. Código IATA de la aerolínea. Se conoce antes de salir.",
    "flight_number": "Metadato de la fila, no es predictora. Número de vuelo.",
    "origin_airport_code": "Predictora de ruta. Origen. Se conoce antes de salir.",
    "destination_airport_code": "Predictora de ruta. Destino. Se conoce antes de salir.",
    "month": "Predictora de calendario. Mes. Se conoce antes de salir.",
    "day_of_week": "Predictora de calendario. 1 es lunes y 7 es domingo. Se conoce antes de salir.",
    "scheduled_departure_hour": "Predictora de programación. Hora local de salida, de 0 a 23. Se conoce antes de salir.",
    "scheduled_time_minutes": "Predictora de programación. Duración programada, en minutos. Se conoce antes de salir.",
    "distance_miles": "Predictora de programación. Distancia, en millas. Se conoce antes de salir.",
    "is_federal_holiday": "Predictora de calendario. El día es feriado nacional. Se conoce antes de salir.",
    "temperature_c": "Predictora de clima en el origen, en la hora de salida. Grados Celsius. Reanálisis ERA5.",
    "precipitation_mm": "Predictora de clima. Acumulado de la hora previa a la salida, en milímetros.",
    "snowfall_cm": "Predictora de clima. Acumulado de la hora previa a la salida, en centímetros.",
    "wind_speed_kmh": "Predictora de clima. Viento a 10 metros en la hora de salida, en km/h.",
    "wind_gusts_kmh": "Predictora de clima. Ráfagas a 10 metros en la hora de salida, en km/h.",
    "cloud_cover_pct": "Predictora de clima. Nubosidad en la hora de salida, en porcentaje.",
    "airline_delay_rate_prior": "Predictora histórica. Tasa de llegadas demoradas 15 minutos o más de la aerolínea en días anteriores. Nula si todavía no tiene vuelos completados.",
    "origin_delay_rate_prior": "Predictora histórica. La misma tasa para el aeropuerto de origen, en días anteriores. Nula si todavía no tiene vuelos completados.",
    LABEL: "Etiqueta, no es predictora. La llegada se demoró 15 minutos o más.",
    "dataset_split": "Metadato de la fila, no es predictora. train, validation o test, cortado por fecha.",
}

LOG_COMMENT = (
    "Cuántos vuelos de Silver entran a ml_flight_delay_training y cuántos se excluyen. "
    "Las exclusiones se aplican en orden: cancelados, desviados y sin clima en el origen."
)


def build_training(
    spark: SparkSession, catalog: str, batch_id: str, train_end: str, valid_end: str
) -> None:
    """Reemplaza ml_flight_delay_training y ml_population_log. Lee solo Silver."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.gold")
    flights = spark.table(qualified(catalog, "silver", "flights"))
    weather = spark.table(qualified(catalog, "silver", "weather_hourly"))
    federal = (
        spark.table(qualified(catalog, "silver", "holidays"))
        .where(F.col("is_federal"))
        .select(F.col("holiday_date").alias("flight_date"))
        .distinct()
    )

    completed = flights.where(~F.col("is_cancelled") & ~F.col("is_diverted"))
    matched = completed.join(
        weather,
        (completed.origin_airport_code == weather.airport_code)
        & (completed.departure_local_time == weather.weather_local_time),
        "left",
    )
    population = matched.where(F.col("airport_code").isNotNull())
    training = _with_features(population, completed, federal, train_end, valid_end)

    _write(spark, catalog, batch_id, "ml_flight_delay_training", training, TABLE_COMMENT, COLUMNS)
    _write(
        spark,
        catalog,
        batch_id,
        "ml_population_log",
        _population_log(spark, flights, completed, training),
        LOG_COMMENT,
        {"step": "Paso de la exclusión, en el orden en que se aplica.", "rows": "Vuelos en ese paso.", "reason": "Por qué se excluyen, o qué es la población que queda."},
    )


def _with_features(population, completed, federal, train_end, valid_end) -> DataFrame:
    """Agrega feriado, tasas de días anteriores y la partición."""
    featured = (
        population.join(federal.withColumn("_holiday", F.lit(True)), "flight_date", "left")
        .join(_prior_rate(completed, "airline_code", "airline_delay_rate_prior"), ["airline_code", "flight_date"], "left")
        .join(
            _prior_rate(completed, "origin_airport_code", "origin_delay_rate_prior"),
            ["origin_airport_code", "flight_date"],
            "left",
        )
    )
    split = (
        F.when(F.col("flight_date") <= F.lit(train_end), "train")
        .when(F.col("flight_date") <= F.lit(valid_end), "validation")
        .otherwise("test")
    )
    return featured.select(
        "flight_date",
        "airline_code",
        "flight_number",
        "origin_airport_code",
        "destination_airport_code",
        "month",
        "day_of_week",
        "scheduled_departure_hour",
        "scheduled_time_minutes",
        "distance_miles",
        F.coalesce(F.col("_holiday"), F.lit(False)).alias("is_federal_holiday"),
        "temperature_c",
        "precipitation_mm",
        "snowfall_cm",
        "wind_speed_kmh",
        "wind_gusts_kmh",
        "cloud_cover_pct",
        "airline_delay_rate_prior",
        "origin_delay_rate_prior",
        (F.col("arrival_delay_minutes") >= 15).alias(LABEL),
        split.alias("dataset_split"),
    )


def _prior_rate(completed: DataFrame, key: str, alias: str) -> DataFrame:
    """Tasa de demora del grupo en los días anteriores a cada fecha. El día del vuelo no entra."""
    daily = completed.where(F.col(key).isNotNull()).groupBy(key, "flight_date").agg(
        F.count("*").alias("_flights"),
        F.sum(F.when(F.col("arrival_delay_minutes") >= 15, 1).otherwise(0)).alias("_delayed"),
    )
    previous = Window.partitionBy(key).orderBy("flight_date").rowsBetween(Window.unboundedPreceding, -1)
    seen = F.sum("_flights").over(previous)
    return daily.select(
        key,
        "flight_date",
        F.when(seen > 0, F.sum("_delayed").over(previous) / seen).alias(alias),
    )


def _population_log(spark, flights, completed, training) -> DataFrame:
    total = flights.count()
    cancelled = flights.where(F.col("is_cancelled")).count()
    diverted = flights.where(~F.col("is_cancelled") & F.col("is_diverted")).count()
    kept = training.count()
    without_weather = completed.count() - kept
    rows = [
        ("vuelos_silver", total, "Todos los vuelos conformados."),
        ("excluidos_cancelados", cancelled, "Cancelados: no tienen llegada."),
        ("excluidos_desviados", diverted, "Desviados: no llegan al destino programado."),
        (
            "excluidos_sin_clima",
            without_weather,
            "Completados cuyo origen no está entre los 50 con clima, o cuyo código es numérico.",
        ),
        ("poblacion", kept, "Completados con clima en el origen. Una fila por vuelo."),
    ]
    return spark.createDataFrame(rows, "step STRING, rows LONG, reason STRING")


def _write(spark, catalog, batch_id, table, df, table_comment, columns) -> None:
    name = qualified(catalog, "gold", table)
    rows = overwrite(with_batch(df, batch_id), name)
    comment_on(spark, name, table_comment, columns)
    print(f"gold.{table}: {rows} filas")
