"""Elección de los aeropuertos de origen a los que se les pide clima. Sin Spark, para poder probarlo."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass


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
    """Los `top_n` orígenes con más vuelos entre los que tienen coordenada.

    Un origen sin coordenada (los ids numéricos del CSV, o un aeropuerto con la coordenada
    vacía) no ocupa lugar en el ranking. Los empates se resuelven por código.
    """
    located = [origin for origin in stats if origin.code in coordinates]
    ranked = sorted(located, key=lambda origin: (-origin.flights, origin.code))[:top_n]
    return [
        WeatherTarget(origin.code, *coordinates[origin.code], origin.first_date, origin.last_date)
        for origin in ranked
    ]
