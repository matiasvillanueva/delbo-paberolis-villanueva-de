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
    try:
        cursor = connection.cursor()
        try:
            cursor.execute("SELECT * FROM range(10)")
            print(cursor.fetchall())
        finally:
            cursor.close()
    finally:
        connection.close()


if __name__ == "__main__":
    main()
