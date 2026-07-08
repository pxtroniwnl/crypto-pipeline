"""Carga de los JSON crudos a BigQuery (staging).

Fase 2 del pipeline (la "L" de ELT): sube cada archivo de data/raw/
a la tabla staging crypto.stg_coins_markets con un load job, sin
transformar el JSON. La transformación vive en SQL (Fase 2, paso 4).
"""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from google.cloud import bigquery

# Anclada a la raíz del repo: Airflow ejecuta las tareas con otro cwd y las
# rutas relativas dejarían de apuntar al proyecto.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Vuelca .env a variables de entorno sin pisar las ya definidas (en Docker
# el .env no existe y la config llega ya puesta en el entorno).
load_dotenv(PROJECT_ROOT / ".env")

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
DATASET = os.environ["BQ_DATASET"]
TABLE_ID = f"{PROJECT_ID}.{DATASET}.stg_coins_markets"
RAW_DIR = PROJECT_ROOT / "data" / "raw"

# Una fila por moneda: metadatos de linaje + el JSON de CoinGecko sin tocar.
SCHEMA = [
    bigquery.SchemaField("source_file", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_ts", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("ingested_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("coin", "JSON", mode="REQUIRED"),
]


def ensure_dataset_and_table(client: bigquery.Client) -> None:
    """Crea el dataset y la tabla staging si no existen (idempotente)."""
    client.create_dataset(f"{PROJECT_ID}.{DATASET}", exists_ok=True)
    client.create_table(bigquery.Table(TABLE_ID, schema=SCHEMA), exists_ok=True)


def already_loaded(client: bigquery.Client) -> set[str]:
    """Archivos ya presentes en staging; cargarlos de nuevo duplicaría filas."""
    query = f"SELECT DISTINCT source_file FROM `{TABLE_ID}`"
    return {row.source_file for row in client.query(query).result()}


def parse_snapshot_ts(filename: str) -> str:
    """Extrae el timestamp UTC del nombre (coins_markets_20260706T175106Z.json)."""
    stamp = filename.removeprefix("coins_markets_").removesuffix(".json")
    dt = datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    return dt.isoformat()


def load_file(client: bigquery.Client, path: Path) -> int:
    """Sube un archivo a staging con un load job y devuelve las filas cargadas.

    Load job y no streaming insert: el sandbox no soporta streaming,
    los load jobs son gratuitos, y para lotes es la herramienta correcta.
    """
    coins = json.loads(path.read_text())
    snapshot_ts = parse_snapshot_ts(path.name)
    ingested_at = datetime.now(timezone.utc).isoformat()
    rows = [
        {
            "source_file": path.name,
            "snapshot_ts": snapshot_ts,
            "ingested_at": ingested_at,
            # El dict va tal cual: load_table_from_json serializa la fila
            # entera una vez. Serializarlo aquí además (json.dumps) guardaría
            # un string escapado en vez de un objeto JSON navegable.
            "coin": coin,
        }
        for coin in coins
    ]
    job = client.load_table_from_json(
        rows, TABLE_ID, job_config=bigquery.LoadJobConfig(schema=SCHEMA)
    )
    job.result()  # bloquea hasta que el job termina; lanza excepción si falló
    return len(rows)


def main() -> None:
    client = bigquery.Client(project=PROJECT_ID)
    ensure_dataset_and_table(client)
    done = already_loaded(client)
    files = sorted(RAW_DIR.glob("*.json"))
    new_files = [p for p in files if p.name not in done]
    total = 0
    for path in new_files:
        n = load_file(client, path)
        total += n
        print(f"{path.name}: {n} filas")
    print(
        f"{len(new_files)} archivos nuevos, {total} filas cargadas "
        f"({len(files) - len(new_files)} ya estaban en staging)."
    )


if __name__ == "__main__":
    main()
