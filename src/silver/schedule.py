"""Hora programada tal como viene en el CSV: un entero HHMM, por ejemplo 600 para las 06:00.

El valor 2400 aparece en los horarios reales y significa medianoche.
"""


def _padded(hhmm: str) -> str:
    return hhmm.zfill(4)


def scheduled_hour(hhmm: str) -> int:
    """Hora de 0 a 23. 2400 se toma como las 00."""
    padded = _padded(hhmm)
    if padded == "2400":
        return 0
    return int(padded[:2])


def scheduled_minute(hhmm: str) -> int:
    """Minuto de 0 a 59. 2400 se toma como las 00:00."""
    padded = _padded(hhmm)
    if padded == "2400":
        return 0
    return int(padded[2:])
