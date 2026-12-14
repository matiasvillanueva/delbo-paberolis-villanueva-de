"""Fecha y hora crudas de `bronze.flights`. Las usan el ranking de orígenes y los feriados.

Bronze guarda YEAR, MONTH, DAY y SCHEDULED_DEPARTURE como texto. `flight_date` arma el día
con esas columnas, para que clima y feriados hablen de las mismas fechas.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def flight_date() -> Column:
    """Fecha del vuelo como texto ISO (yyyy-mm-dd), armada con las columnas crudas."""
    return F.concat_ws("-", F.col("YEAR"), F.lpad("MONTH", 2, "0"), F.lpad("DAY", 2, "0"))


def flights_in_range(flights: DataFrame, start_date: str, end_date: str) -> DataFrame:
    """Vuelos cuya fecha cae entre las dos fechas ISO, inclusive."""
    return flights.where(flight_date().between(start_date, end_date))
