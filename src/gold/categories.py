"""Categorías de clima al momento de la salida. Los cortes están en las constantes.

La precipitación es el acumulado de la hora previa, en milímetros. El viento es la velocidad
a 10 metros, en kilómetros por hora. Los cortes de precipitación siguen la escala horaria
del Servicio Meteorológico de EE.UU. (0, 2,5 y 7,6 mm). Los de viento separan calmo, brisa
y viento fuerte según los percentiles del propio dataset.
"""

PRECIPITATION_LIGHT_MM = 2.5
PRECIPITATION_MODERATE_MM = 7.6
WIND_BREEZE_KMH = 12.0
WIND_STRONG_KMH = 29.0

NO_PRECIPITATION = "sin_precipitacion"
LIGHT = "leve"
MODERATE = "moderada"
HEAVY = "intensa"
CALM = "calmo"
BREEZE = "brisa"
STRONG = "fuerte"
UNKNOWN = "sin_dato"


def precipitation_category(millimeters: float | None) -> str | None:
    """Categoría de precipitación. None si no hay medición."""
    if millimeters is None:
        return None
    if millimeters <= 0:
        return NO_PRECIPITATION
    if millimeters < PRECIPITATION_LIGHT_MM:
        return LIGHT
    if millimeters < PRECIPITATION_MODERATE_MM:
        return MODERATE
    return HEAVY


def wind_category(kilometers_per_hour: float | None) -> str | None:
    """Categoría de viento. None si no hay medición."""
    if kilometers_per_hour is None:
        return None
    if kilometers_per_hour < WIND_BREEZE_KMH:
        return CALM
    if kilometers_per_hour < WIND_STRONG_KMH:
        return BREEZE
    return STRONG
