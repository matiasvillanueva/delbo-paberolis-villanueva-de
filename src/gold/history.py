"""Tasa de demora de días anteriores. No mira el día del vuelo ni los días posteriores."""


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
