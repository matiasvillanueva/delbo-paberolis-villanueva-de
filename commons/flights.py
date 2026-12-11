"""Fecha y hora crudas de `bronze.flights`. Las usan clima y feriados, no la carga de CSV.

Bronze guarda YEAR, MONTH, DAY y SCHEDULED_DEPARTURE como texto. Clima y feriados
arman la fecha con `flight_date`. El clima, además, baja la salida al bloque de 6 horas
con `departure_slot`, y Silver usa la misma cuenta para poder unir el vuelo.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def flight_date() -> Column:
    """Fecha del vuelo como texto ISO (yyyy-mm-dd), armada con las columnas crudas."""
    return F.concat_ws("-", F.col("YEAR"), F.lpad("MONTH", 2, "0"), F.lpad("DAY", 2, "0"))


# El clima no se guarda cada hora. Se guarda en estas cuatro horas de reloj.
SLOT_HOURS = 6


def slot_hour(hour: int) -> int:
    """Baja la hora al inicio de su bloque de 6: 0, 6, 12 o 18."""
    return hour - (hour % SLOT_HOURS)


def departure_slot() -> Column:
    """Inicio del bloque de 6 horas que contiene la salida, como yyyy-mm-ddTHH:00.

    2400 es medianoche y cae en el bloque de las 00. El vuelo se une al clima de
    ese bloque, no a la hora exacta de salida.
    """
    raw = F.lpad("SCHEDULED_DEPARTURE", 4, "0")
    hour = F.when(raw == "2400", F.lit(0)).otherwise(F.substring(raw, 1, 2).cast("int"))
    slot = hour - (hour % SLOT_HOURS)
    return F.concat(flight_date(), F.lit("T"), F.lpad(slot.cast("string"), 2, "0"), F.lit(":00"))


def flights_in_range(flights: DataFrame, start_date: str, end_date: str) -> DataFrame:
    """Vuelos cuya fecha cae entre las dos fechas ISO, inclusive."""
    return flights.where(flight_date().between(start_date, end_date))
