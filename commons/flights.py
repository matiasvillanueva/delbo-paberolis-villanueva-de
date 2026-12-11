"""Fecha y hora crudas de `bronze.flights`. Las usan clima y feriados, no la carga de CSV.

Bronze guarda YEAR, MONTH, DAY y SCHEDULED_DEPARTURE como texto. Los dos notebooks que
leen esa tabla tienen que armar la misma fecha ISO y la misma hora de salida; si cada uno
la armara distinto, el clima y los feriados no coincidirían con el vuelo.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def flight_date() -> Column:
    """Fecha del vuelo como texto ISO (yyyy-mm-dd), armada con las columnas crudas."""
    return F.concat_ws("-", F.col("YEAR"), F.lpad("MONTH", 2, "0"), F.lpad("DAY", 2, "0"))


def departure_hour() -> Column:
    """Hora local de salida programada, truncada a la hora (yyyy-mm-ddTHH:00).

    No interpreta 2400: esa corrección es de Silver, cuando el horario ya es de negocio.
    Acá se usa para quedarse con las horas en las que hubo salidas.
    """
    hour = F.substring(F.lpad("SCHEDULED_DEPARTURE", 4, "0"), 1, 2)
    return F.concat(flight_date(), F.lit("T"), hour, F.lit(":00"))


def flights_in_range(flights: DataFrame, start_date: str, end_date: str) -> DataFrame:
    """Vuelos cuya fecha cae entre las dos fechas ISO, inclusive."""
    return flights.where(flight_date().between(start_date, end_date))
