"""Constantes de la capa Bronze. Lo que cambia por corrida llega como widget del notebook."""

SCHEMA = "bronze"

AIRLINES = "airlines"
AIRPORTS = "airports"
FLIGHTS = "flights"
WEATHER_RAW = "weather_raw"
WEATHER_HOURLY = "weather_hourly"
HOLIDAYS = "holidays"
INGESTION_LOG = "ingestion_log"
INGESTION_REJECTS = "ingestion_rejects"

# Tabla destino -> archivo dentro del volume.
CSV_FILES = {
    AIRLINES: "airlines.csv",
    AIRPORTS: "airports.csv",
    FLIGHTS: "flights.csv",
}

OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARIABLES = (
    "temperature_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "wind_gusts_10m",
    "cloud_cover",
)
# Límite del plan gratuito. Se mide en llamadas ponderadas por peso, no en requests.
OPEN_METEO_CALLS_PER_MINUTE = 600

NAGER_HOLIDAYS_URL = "https://date.nager.at/api/v3/PublicHolidays/{year}/{country}"
HOLIDAYS_COUNTRY = "US"

HTTP_TIMEOUT_SECONDS = 60
HTTP_MAX_ATTEMPTS = 4
# Espera antes del primer reintento; se duplica en cada intento (15, 30, 60 s).
HTTP_BACKOFF_SECONDS = 15
