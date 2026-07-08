"""Ejecuta la transformación SQL en BigQuery.

Runner mínimo a propósito: el conocimiento vive en el .sql, que se lee
y versiona por sí solo (y puede pegarse tal cual en la consola de BigQuery).
"""

import os
from pathlib import Path

from dotenv import load_dotenv
from google.cloud import bigquery

# Anclada a la raíz del repo: Airflow ejecuta las tareas con otro cwd y las
# rutas relativas dejarían de apuntar al proyecto.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
SQL_PATH = PROJECT_ROOT / "sql" / "transform_coins_markets.sql"


def main() -> None:
    client = bigquery.Client(project=PROJECT_ID)
    client.query(SQL_PATH.read_text()).result()  # espera; excepción si el SQL falla
    table = client.get_table(f"{PROJECT_ID}.crypto.coins_markets")
    print(f"crypto.coins_markets reconstruida: {table.num_rows} filas")


if __name__ == "__main__":
    main()
