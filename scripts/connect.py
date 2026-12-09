import os
import sys

from databricks import sql
from dotenv import load_dotenv

load_dotenv()

REQUIRED = (
    "DATABRICKS_SERVER_HOSTNAME",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_TOKEN",
)


def print_table(title: str, columns: list[str], rows: list[tuple]) -> None:
    """Imprime filas alineadas por columna."""
    text = [["" if value is None else str(value) for value in row] for row in rows]
    widths = [len(column) for column in columns]
    for row in text:
        for index, value in enumerate(row):
            widths[index] = max(widths[index], len(value))

    def line(values: list[str]) -> str:
        return "  ".join(value.ljust(widths[index]) for index, value in enumerate(values))

    print(title)
    print(line(columns))
    print(line(["-" * width for width in widths]))
    for row in text:
        print(line(row))


def main() -> None:
    missing = [name for name in REQUIRED if not os.getenv(name)]
    if missing:
        print(
            "Faltan variables en .env: " + ", ".join(missing),
            file=sys.stderr,
        )
        sys.exit(1)

    connection = sql.connect(
        server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    )
    catalog = "`delbo-paberolis-villanueva-de`"
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(
                f"""
                SELECT 'fact_flights' AS tabla, count(*) AS filas FROM {catalog}.gold.fact_flights
                UNION ALL
                SELECT 'dim_date', count(*) FROM {catalog}.gold.dim_date
                UNION ALL
                SELECT 'dim_airline', count(*) FROM {catalog}.gold.dim_airline
                UNION ALL
                SELECT 'dim_airport', count(*) FROM {catalog}.gold.dim_airport
                UNION ALL
                SELECT 'dim_weather', count(*) FROM {catalog}.gold.dim_weather
                UNION ALL
                SELECT 'ml_flight_delay_training', count(*) FROM {catalog}.gold.ml_flight_delay_training
                """
            )
            counts = cursor.fetchall()
            print_table("Gold", ["tabla", "filas"], counts)

            cursor.execute(
                f"""
                SELECT d.flight_date, a.airline_name, o.airport_code AS origen, dest.airport_code AS destino,
                       w.precipitation_category, w.wind_category, f.arrival_delay_minutes
                FROM {catalog}.gold.fact_flights f
                JOIN {catalog}.gold.dim_date d ON f.date_sk = d.date_sk
                JOIN {catalog}.gold.dim_airline a ON f.airline_sk = a.airline_sk
                JOIN {catalog}.gold.dim_airport o ON f.origin_airport_sk = o.airport_sk
                JOIN {catalog}.gold.dim_airport dest ON f.destination_airport_sk = dest.airport_sk
                JOIN {catalog}.gold.dim_weather w ON f.weather_sk = w.weather_sk
                LIMIT 5
                """
            )
            columns = [column[0] for column in cursor.description]
            print()
            print_table("Cinco vuelos", columns, cursor.fetchall())
        finally:
            cursor.close()
    finally:
        connection.close()


if __name__ == "__main__":
    main()
