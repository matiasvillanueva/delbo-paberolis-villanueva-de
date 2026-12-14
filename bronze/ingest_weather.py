# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: clima horario de Open-Meteo
# MAGIC
# MAGIC Corre después de `ingest_flights`. Pide clima para los `top_n` aeropuertos de origen con
# MAGIC más vuelos que tienen coordenada, **una llamada por aeropuerto**. La API devuelve la serie
# MAGIC horaria completa y esta capa la guarda entera. No abre el JSON, no pasa a hora de reloj y
# MAGIC no publica una fila por hora: eso es Silver.
# MAGIC
# MAGIC Cada corrida vuelve a pedir todo y reemplaza `weather_raw`: una fila por aeropuerto, con la
# MAGIC URL y el JSON crudo. Sirve para rearmar el clima de Silver sin volver a la API.
# MAGIC
# MAGIC Un id numérico de octubre no tiene coordenada y no ocupa un lugar del ranking. ECP, PBG y
# MAGIC UST no tienen coordenada en `airports.csv` y quedan afuera por la misma razón.

# COMMAND ----------

import os
import sys
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from urllib.parse import urlencode

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# El notebook corre desde bronze/. commons vive en la raíz del repo.
sys.path.insert(0, os.path.dirname(os.getcwd()))

from commons.audit import audited_load, batch_log
from commons.batch import resolve_batch_id
from commons.flights import flight_date, flights_in_range
from commons.http import fetch
from commons.tables import overwrite, qualified, with_batch

OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARIABLES = (
    "temperature_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "wind_gusts_10m",
    "cloud_cover",
)
# Límites del plan gratuito. Se miden en peso, no en cantidad de requests.
OPEN_METEO_CALLS_PER_MINUTE = 600
OPEN_METEO_CALLS_PER_HOUR = 5000
OPEN_METEO_CALLS_PER_DAY = 10000
HOUR_WINDOW_SECONDS = 3600

RAW_SCHEMA = "airport_code STRING, _source_url STRING, response_json STRING"

# COMMAND ----------

# MAGIC %md
# MAGIC ## A qué aeropuertos se les pide clima
# MAGIC
# MAGIC El enunciado recorta a los 50 orígenes con más vuelos, para no gastar la cuota. Entran
# MAGIC solo los que existen en `airports` y tienen latitud y longitud. Un origen sin coordenada
# MAGIC no ocupa lugar en el ranking. Los empates se resuelven por código, para que dos corridas
# MAGIC elijan los mismos aeropuertos. ECP, PBG y UST quedan afuera.
# MAGIC
# MAGIC Esta elección no usa Spark: el test de `tests/test_airports.py` la corre en la máquina local.

# COMMAND ----------

@dataclass(frozen=True)
class OriginStats:
    """Vuelos que salen de un origen y el rango de fechas en que opera."""

    code: str
    flights: int
    first_date: str
    last_date: str


@dataclass(frozen=True)
class WeatherTarget:
    """Aeropuerto al que se le pide clima, con su coordenada y su rango de fechas."""

    code: str
    latitude: float
    longitude: float
    first_date: str
    last_date: str


def coordinates_by_code(
    airports: Iterable[tuple[str, str | None, str | None]],
) -> dict[str, tuple[float, float]]:
    """Coordenada de cada aeropuerto a partir de (código, latitud, longitud) crudos.

    Los aeropuertos sin latitud o longitud no entran: no se les puede pedir clima.
    """
    coordinates = {}
    for code, latitude, longitude in airports:
        try:
            coordinates[code] = (float(latitude), float(longitude))
        except (TypeError, ValueError):
            continue
    return coordinates


def select_top_origins(
    stats: Iterable[OriginStats], coordinates: Mapping[str, tuple[float, float]], top_n: int
) -> list[WeatherTarget]:
    """Los `top_n` orígenes con más vuelos entre los que tienen coordenada."""
    located = [origin for origin in stats if origin.code in coordinates]
    ranked = sorted(located, key=lambda origin: (-origin.flights, origin.code))[:top_n]
    return [
        WeatherTarget(origin.code, *coordinates[origin.code], origin.first_date, origin.last_date)
        for origin in ranked
    ]


def top_origins(spark, catalog: str, flights: DataFrame, top_n: int) -> list[WeatherTarget]:
    """Los orígenes con más vuelos que tienen coordenada, con su rango de fechas de salida."""
    stats = (
        flights.groupBy("ORIGIN_AIRPORT")
        .agg(
            F.count("*").alias("flights"),
            F.min(flight_date()).alias("first_date"),
            F.max(flight_date()).alias("last_date"),
        )
        .collect()
    )
    airports = (
        spark.table(qualified(catalog, "bronze", "airports"))
        .select("IATA_CODE", "LATITUDE", "LONGITUDE")
        .collect()
    )
    targets = select_top_origins(
        [OriginStats(row.ORIGIN_AIRPORT, row.flights, row.first_date, row.last_date) for row in stats],
        coordinates_by_code((row.IATA_CODE, row.LATITUDE, row.LONGITUDE) for row in airports),
        top_n,
    )
    if not targets:
        raise ValueError("No hay vuelos en el rango pedido con un aeropuerto de origen con coordenada")
    return targets

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cuánto cuesta cada llamada
# MAGIC
# MAGIC El peso es la cota de Open-Meteo de 2023: días / 14 por variables / 10, con un piso de 1.
# MAGIC Seis variables y un año pesan cerca de 15,7; 50 aeropuertos, cerca de 790 de las 10.000
# MAGIC diarias. La respuesta se guarda entera: quedarse con cuatro marcas por día no bajaría el
# MAGIC peso, porque la API cobra el rango y las variables.
# MAGIC
# MAGIC La espera entre llamadas es `60 * peso / 600` segundos, unos 1,6 s, para no pasar las 600
# MAGIC por minuto. Si la hora en curso más la llamada que sigue pasarían las 5.000, el notebook
# MAGIC espera a que esa ventana se libere. Si el plan entero pasa las 10.000 diarias, no llama.
# MAGIC Con 50 aeropuertos no se llega a ninguno de esos topes. Antes de llamar, imprime el peso.
# MAGIC
# MAGIC `timezone=auto` etiqueta toda la serie con un offset fijo y no aplica el horario de verano.
# MAGIC `SCHEDULED_DEPARTURE` sí es hora de reloj. Por eso se pide un día de margen a cada lado del
# MAGIC rango de salidas: en verano la primera hora de reloj queda etiquetada en el día anterior.

# COMMAND ----------

def archive_url(latitude: float, longitude: float, start_date: str, end_date: str) -> str:
    """URL del clima horario de una coordenada entre dos fechas ISO, inclusive."""
    query = urlencode(
        {
            "latitude": latitude,
            "longitude": longitude,
            "start_date": start_date,
            "end_date": end_date,
            "hourly": ",".join(HOURLY_VARIABLES),
            "timezone": "auto",
        },
        safe=",",
    )
    return f"{OPEN_METEO_ARCHIVE_URL}?{query}"


def call_weight(start_date: str, end_date: str) -> float:
    """Cuántas llamadas del plan gratuito consume un pedido de una ubicación.

    Se usa como cota superior; ningún pedido pesa menos que 1.
    """
    days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
    return max(1.0, (days / 14) * (len(HOURLY_VARIABLES) / 10))


def seconds_between_calls(weight: float) -> float:
    """Espera entre pedidos de ese peso para no pasar el límite por minuto."""
    return 60 * weight / OPEN_METEO_CALLS_PER_MINUTE


def require_daily_budget(total_weight: float, daily_limit: float = OPEN_METEO_CALLS_PER_DAY) -> None:
    """Corta antes de llamar si el plan de esta corrida no entra en el día."""
    if total_weight > daily_limit:
        raise RuntimeError(
            f"La corrida pesa {total_weight:.0f} y el límite diario es {daily_limit:.0f}. "
            "Achicá el rango de fechas: cada corrida vuelve a pedir todo el rango."
        )


def seconds_until_hour_allows(
    spent: list[tuple[float, float]],
    now: float,
    weight: float,
    *,
    limit: float = OPEN_METEO_CALLS_PER_HOUR,
    window: float = HOUR_WINDOW_SECONDS,
) -> float:
    """Segundos a esperar para que `weight` entre en la ventana de una hora.

    `spent` son pares (instante, peso) de las llamadas ya hechas. Una llamada más pesada
    que el límite no se puede acomodar esperando.
    """
    if weight > limit:
        raise ValueError(f"Una llamada pesa {weight:.1f} y el límite por hora es {limit:.0f}")
    in_window = sorted((timestamp, call_weight) for timestamp, call_weight in spent if now - window < timestamp <= now)
    used = sum(call_weight for _, call_weight in in_window)
    if used + weight <= limit:
        return 0.0
    excess = used + weight - limit
    dropped = 0.0
    for timestamp, call_weight in in_window:
        dropped += call_weight
        if dropped + 1e-9 >= excess:
            return max(0.0, timestamp + window - now)
    return 0.0


def _request_range(target: WeatherTarget) -> tuple[str, str]:
    """Fechas a pedir: el rango de salidas del aeropuerto con un día de margen a cada lado."""
    margin = timedelta(days=1)
    start = date.fromisoformat(target.first_date) - margin
    end = date.fromisoformat(target.last_date) + margin
    return start.isoformat(), end.isoformat()


def fetch_weather(targets: list[WeatherTarget]) -> list[tuple[str, str, str]]:
    """Una llamada por aeropuerto. Devuelve (código, URL, JSON crudo).

    No arranca si el peso total pasa el límite diario. Entre llamadas respeta el límite
    por minuto y, si la hora en curso no da, espera a que se libere.
    """
    ranges = [_request_range(target) for target in targets]
    weights = [call_weight(start, end) for start, end in ranges]
    total = sum(weights)
    require_daily_budget(total)
    print(
        f"{len(targets)} llamadas a Open-Meteo. "
        f"Peso estimado: {total:.0f} de {OPEN_METEO_CALLS_PER_DAY:.0f} diarias "
        f"y {OPEN_METEO_CALLS_PER_HOUR:.0f} por hora."
    )
    responses = []
    spent: list[tuple[float, float]] = []
    for position, (target, (start, end), weight) in enumerate(zip(targets, ranges, weights), start=1):
        pause = seconds_until_hour_allows(spent, time.monotonic(), weight)
        if pause >= 1:
            print(f"Pausa de {pause:.0f} s para no pasar las {OPEN_METEO_CALLS_PER_HOUR:.0f} de peso por hora.")
            time.sleep(pause)
        url = archive_url(target.latitude, target.longitude, start, end)
        spent.append((time.monotonic(), weight))
        responses.append((target.code, url, fetch(url)))
        print(f"{position}/{len(targets)} {target.code}")
        time.sleep(seconds_between_calls(weight))
    return responses


def load_weather(
    spark, catalog: str, batch_id: str, start_date: str, end_date: str, top_n: int
) -> None:
    """Pide el clima de los `top_n` orígenes y reemplaza weather_raw con el JSON crudo."""
    with audited_load(spark, catalog, batch_id, "weather_raw", OPEN_METEO_ARCHIVE_URL) as load:
        flights = flights_in_range(
            spark.table(qualified(catalog, "bronze", "flights")), start_date, end_date
        )
        targets = top_origins(spark, catalog, flights, top_n)
        responses = spark.createDataFrame(fetch_weather(targets), RAW_SCHEMA)
        load.rows_written = overwrite(
            with_batch(responses, batch_id), qualified(catalog, "bronze", "weather_raw")
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Corrida
# MAGIC
# MAGIC Defaults: catálogo `delbo-paberolis-villanueva-de`, rango `2015-01-01` a `2015-12-31`,
# MAGIC `top_n` 50. Cada corrida vuelve a pedir los 50 y reemplaza `weather_raw`. El JSON queda
# MAGIC entero: Silver arma una fila por hora de reloj.

# COMMAND ----------

def run_notebook() -> None:
    dbutils.widgets.text("catalog", "delbo-paberolis-villanueva-de")
    dbutils.widgets.text("batch_id", "")
    dbutils.widgets.text("start_date", "2015-01-01")
    dbutils.widgets.text("end_date", "2015-12-31")
    dbutils.widgets.text("top_n", "50")

    catalog = dbutils.widgets.get("catalog")
    batch_id = resolve_batch_id(dbutils.widgets.get("batch_id"))
    start_date = dbutils.widgets.get("start_date")
    end_date = dbutils.widgets.get("end_date")
    top_n = int(dbutils.widgets.get("top_n"))

    load_weather(spark, catalog, batch_id, start_date, end_date, top_n)
    display(batch_log(spark, catalog, batch_id))


try:
    dbutils
except NameError:
    pass
else:
    run_notebook()
