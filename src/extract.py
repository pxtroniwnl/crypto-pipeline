"""Extracción de las top 100 criptomonedas desde CoinGecko.

Fase 1 del pipeline: descarga /coins/markets y guarda la respuesta
cruda (sin transformar) en data/raw/ con timestamp UTC.
"""

import json
from datetime import datetime, timezone
from pathlib import Path

import requests
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

URL = "https://api.coingecko.com/api/v3/coins/markets"
PARAMS = {
    "vs_currency": "usd",
    "order": "market_cap_desc",
    "per_page": 100,  # las top 100 caben en una sola llamada
    "page": 1,
}
TIMEOUT = 15  # segundos; sin timeout una conexión muerta cuelga el script
# Anclada a la raíz del repo (dos niveles arriba de este archivo): Airflow
# ejecuta las tareas con otro cwd y una ruta relativa escribiría fuera del repo.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"


def _is_transient(exc: BaseException) -> bool:
    """Decide si un error puede resolverse reintentando.

    Reintentable: problemas de red y respuestas 429 (rate limit) o 5xx
    (error del servidor). El resto de 4xx (400, 401, 404...) fallaría
    igual en cada intento, así que se propaga de inmediato.
    """
    if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        status = exc.response.status_code
        return status == 429 or status >= 500
    return False


@retry(
    retry=retry_if_exception(_is_transient),
    wait=wait_exponential_jitter(initial=1, max=30),
    stop=stop_after_attempt(5),
    reraise=True,
)
def fetch_top_coins() -> list[dict]:
    """Pide las top 100 criptos por market cap a CoinGecko."""
    response = requests.get(URL, params=PARAMS, timeout=TIMEOUT)
    response.raise_for_status()
    return response.json()


def save_raw(data: list[dict]) -> Path:
    """Guarda la respuesta tal cual en data/raw/ con timestamp UTC."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = RAW_DIR / f"coins_markets_{timestamp}.json"
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2))
    return path


def main() -> None:
    coins = fetch_top_coins()
    path = save_raw(coins)
    print(f"{len(coins)} monedas guardadas en {path}")


if __name__ == "__main__":
    main()
