# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: tabla de entrenamiento
# MAGIC
# MAGIC Arma `ml_flight_delay_training`: una fila por vuelo completado con clima en el origen.
# MAGIC No es un segundo esquema estrella y no ajusta ningún modelo. Es el dataset que haría
# MAGIC posible entrenar.
# MAGIC
# MAGIC La población es más chica que el hecho. Cancelados y desviados no tienen la etiqueta. Un
# MAGIC origen sin clima no tiene las predictoras de clima, y no se imputan. En la corrida de
# MAGIC referencia quedan 4.244.042 filas, de 5.819.079 vuelos de Silver.
# MAGIC
# MAGIC Nada de lo que se sabe después de la salida entra como predictora. Quedan afuera la
# MAGIC operación real, la cancelación, el desvío y las causas de demora. La etiqueta
# MAGIC `arrival_delayed_15` es la única columna que usa la demora de llegada de ese vuelo.
# MAGIC
# MAGIC El clima es reanálisis, no un pronóstico. El enunciado pide asumir un pronóstico perfecto
# MAGIC en la hora de salida y declararlo: eso está en el comentario de la tabla.

# COMMAND ----------

import os
import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# El notebook corre desde gold/. commons vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from commons.batch import resolve_batch_id
from commons.tables import comment_on, overwrite, qualified, with_batch

LABEL = "arrival_delayed_15"
TRAIN_END = "2015-08-31"
VALID_END = "2015-10-31"

TRAIN = "train"
VALIDATION = "validation"
TEST = "test"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Partición y tasa histórica, en Python
# MAGIC
# MAGIC La partición es por fecha. Un corte aleatorio mezclaría el futuro en el entrenamiento.
# MAGIC Hasta el 31 de agosto es entrenamiento, hasta el 31 de octubre validación, y noviembre y
# MAGIC diciembre son prueba. Los cortes son inclusivos.
# MAGIC
# MAGIC La tasa histórica mira días ya cerrados. Para cada aerolínea y cada origen, la tasa del
# MAGIC día es la de los días anteriores, no la de ese día ni la de los posteriores. Si no hay
# MAGIC historia, queda nula: no se rellena con un promedio. `prior_delay_rates` hace esa cuenta
# MAGIC sobre una lista, para el test: `[(10, 4), (10, 1)]` da `[None, 0.4]`. La ventana de Spark,
# MAGIC más abajo, es la misma regla.

# COMMAND ----------

def dataset_split(flight_date: str, train_end: str, valid_end: str) -> str:
    """Parte a la que pertenece un vuelo según su fecha.

    train_end y valid_end son inclusivos. Un vuelo posterior a valid_end va a prueba.
    Las fechas se comparan como texto ISO.
    """
    if flight_date <= train_end:
        return TRAIN
    if flight_date <= valid_end:
        return VALIDATION
    return TEST


def prior_delay_rates(days: list[tuple[int, int]]) -> list[float | None]:
    """Para cada día, la tasa de los días ya cerrados.

    Cada elemento es (vuelos completados, vuelos con llegada demorada 15 minutos o más),
    en orden cronológico. El primer día no tiene historia y devuelve None.
    """
    seen_flights = 0
    seen_delayed = 0
    rates: list[float | None] = []
    for flights, delayed in days:
        rates.append(None if seen_flights == 0 else seen_delayed / seen_flights)
        seen_flights += flights
        seen_delayed += delayed
    return rates

# COMMAND ----------

# MAGIC %md
# MAGIC ## Predictoras
# MAGIC
# MAGIC Mes, día de la semana, hora de salida, aerolínea, origen, destino, distancia, tiempo
# MAGIC programado, feriado federal, feriado público estatal en el origen, las seis mediciones de
# MAGIC clima en la hora de salida, y las dos tasas históricas. `flight_date` y `flight_number`
# MAGIC viajan como metadato de la fila, no como predictoras. `dataset_split` también es metadato.
# MAGIC
# MAGIC `origin_state_holiday` ya viene calculado en `silver.flights`. Es calendario del estado de
# MAGIC origen, no operación del vuelo, así que se conoce antes de salir.
# MAGIC
# MAGIC El embudo de `ml_population_log` cuenta en orden: todos, cancelados, desviados que no
# MAGIC estaban ya contados como cancelados, completados sin clima, y la población. Las cinco
# MAGIC cifras suman los vuelos de Silver.

# COMMAND ----------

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
        F.when(F.col("flight_date") <= F.lit(train_end), TRAIN)
        .when(F.col("flight_date") <= F.lit(valid_end), VALIDATION)
        .otherwise(TEST)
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
        "origin_state_holiday",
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

# COMMAND ----------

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
    "origin_state_holiday": "Predictora de calendario. El estado del aeropuerto de origen tiene un feriado público estatal ese día. Se conoce antes de salir.",
    "temperature_c": "Predictora de clima en el origen, en la hora de salida en punto (14:35 usa las 14:00). Grados Celsius. Reanálisis ERA5.",
    "precipitation_mm": "Predictora de clima. Acumulado de la hora previa a esa marca, en milímetros.",
    "snowfall_cm": "Predictora de clima. Acumulado de la hora previa a esa marca, en centímetros.",
    "wind_speed_kmh": "Predictora de clima. Viento a 10 metros en esa marca, en km/h.",
    "wind_gusts_kmh": "Predictora de clima. Ráfagas a 10 metros en esa marca, en km/h.",
    "cloud_cover_pct": "Predictora de clima. Nubosidad en esa marca, en porcentaje.",
    "airline_delay_rate_prior": "Predictora histórica. Tasa de llegadas demoradas 15 minutos o más de la aerolínea en días anteriores. Nula si todavía no tiene vuelos completados.",
    "origin_delay_rate_prior": "Predictora histórica. La misma tasa para el aeropuerto de origen, en días anteriores. Nula si todavía no tiene vuelos completados.",
    LABEL: "Etiqueta, no es predictora. La llegada se demoró 15 minutos o más.",
    "dataset_split": "Metadato de la fila, no es predictora. train, validation o test, cortado por fecha.",
}
LOG_COMMENT = (
    "Cuántos vuelos de Silver entran a ml_flight_delay_training y cuántos se excluyen. "
    "Las exclusiones se aplican en orden: cancelados, desviados y sin clima en el origen."
)
LOG_COLUMNS = {
    "step": "Paso de la exclusión, en el orden en que se aplica.",
    "rows": "Vuelos en ese paso.",
    "reason": "Por qué se excluyen, o qué es la población que queda.",
}


def _write(spark, catalog, batch_id, table, df, table_comment, columns) -> None:
    name = qualified(catalog, "gold", table)
    rows = overwrite(with_batch(df, batch_id), name)
    comment_on(spark, name, table_comment, columns)
    print(f"gold.{table}: {rows} filas")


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
        LOG_COLUMNS,
    )


def run_notebook() -> None:
    dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
    catalog = dbutils.widgets.get("catalog")
    build_training(spark, catalog, resolve_batch_id(""), TRAIN_END, VALID_END)
    display(spark.table(qualified(catalog, "gold", "ml_population_log")))


try:
    dbutils
except NameError:
    pass
else:
    run_notebook()
