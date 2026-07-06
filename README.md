# Crypto Market Data Pipeline

Pipeline ETL de datos de mercado de criptomonedas, construido por fases como
proyecto de aprendizaje de ingeniería de datos.

**Fase actual: 1 — Extracción.** Se descargan las top 100 criptomonedas por
capitalización desde la API pública de CoinGecko y se guarda la respuesta
cruda (sin transformar) en `data/raw/` con timestamp UTC.

## Arquitectura

```mermaid
flowchart LR
    A["CoinGecko API<br/>/coins/markets"] -->|"HTTP GET<br/>timeout + reintentos"| B["src/extract.py"]
    B -->|"JSON crudo<br/>(sin transformar)"| C[("data/raw/<br/>coins_markets_&lt;ts&gt;.json")]
    C -.->|"Fase 2 (próximamente)"| D[("Postgres")]

    style D stroke-dasharray: 5 5
```

Principio de diseño: en la capa de extracción **no se transforma nada**. El
JSON se guarda tal cual llega, con el timestamp en el nombre del archivo. Así,
si la transformación (Fase 2) tiene un bug, el dato original sigue disponible
para reprocesar.

## Manejo de errores y rate limit

La API pública de CoinGecko (sin key) permite ~5-15 llamadas/min y devuelve
`429` con facilidad. Las top 100 caben en **una sola llamada**
(`per_page=100`), pero el script maneja los fallos de forma robusta con
[tenacity](https://tenacity.readthedocs.io/):

```mermaid
flowchart TD
    A["GET /coins/markets<br/>timeout = 15s"] --> B{"¿Respuesta 200?"}
    B -->|"Sí"| C["Devolver JSON"]
    B -->|"Error"| D{"¿Es transitorio?<br/>429 · 5xx · timeout · conexión"}
    D -->|"No (400, 401, 404...)"| E["Fallar de inmediato<br/>reintentar no lo arreglaría"]
    D -->|"Sí"| F{"¿Menos de 5 intentos?"}
    F -->|"Sí"| G["Esperar backoff exponencial<br/>con jitter: ~1s, 2s, 4s, 8s..."]
    G --> A
    F -->|"No"| H["Propagar la excepción<br/>(fallo visible, nunca bucle infinito)"]
```

Las tres decisiones clave:

1. **Solo se reintentan errores transitorios.** Un `429` o un `5xx` pueden
   resolverse esperando; un `400` o `401` fallará igual las cinco veces.
2. **Backoff exponencial con jitter.** Cada espera duplica la anterior y se
   le suma aleatoriedad para no golpear la API en instantes sincronizados.
3. **Máximo 5 intentos y timeout de 15s por request.** El script siempre
   termina: o con datos, o con un error visible.

## Estructura del repo

```
crypto-pipeline/
├── pyproject.toml    # dependencias directas (requests, tenacity)
├── uv.lock           # versiones exactas de todo (se versiona)
├── src/
│   └── extract.py    # Fase 1: extracción CoinGecko → data/raw/
└── data/
    └── raw/          # JSON crudo con timestamp (ignorado en git)
```

Los datos extraídos **no se versionan en git**: son regenerables ejecutando el
pipeline, crecen sin límite y git está diseñado para código, no para datos.

## Cómo ejecutar

Requiere [uv](https://docs.astral.sh/uv/) y Python 3.11+.

```bash
uv sync                          # reconstruye el entorno desde uv.lock
uv run python src/extract.py     # ejecuta la extracción
```

Salida esperada:

```
100 monedas guardadas en data/raw/coins_markets_20260706T183000Z.json
```

## Roadmap

| Fase | Etapa | Estado |
|------|-------|--------|
| 1 | **Extract** — CoinGecko → JSON crudo en `data/raw/` | ✅ En curso |
| 2 | **Load/Transform** — carga a Postgres y modelado | ⏳ Pendiente |
