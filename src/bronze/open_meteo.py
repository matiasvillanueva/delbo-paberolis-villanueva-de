"""URL y costo de las llamadas al archivo histórico de Open-Meteo. Sin Spark."""

from datetime import date
from urllib.parse import urlencode

from src.bronze.config import (
    HOURLY_VARIABLES,
    OPEN_METEO_ARCHIVE_URL,
    OPEN_METEO_CALLS_PER_MINUTE,
)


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

    Es la fórmula publicada por Open-Meteo en 2023: días / 14 por variables / 10.
    Se usa como cota superior; ningún pedido pesa menos que 1.
    """
    days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
    return max(1.0, (days / 14) * (len(HOURLY_VARIABLES) / 10))


def seconds_between_calls(weight: float) -> float:
    """Espera entre pedidos de ese peso para no pasar el límite por minuto."""
    return 60 * weight / OPEN_METEO_CALLS_PER_MINUTE
