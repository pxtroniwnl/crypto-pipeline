# Crypto Market Data Pipeline

Pipeline ELT de datos de mercado de criptomonedas, construido por fases como
proyecto de aprendizaje de ingeniería de datos.

**Fase actual: 2 — Carga y transformación en BigQuery.** Los JSON crudos de la
Fase 1 se cargan sin transformar a una tabla staging de BigQuery, y la
transformación a tabla analítica tipada se hace con SQL dentro del warehouse
(patrón ELT).

## Arquitectura

```mermaid
flowchart LR
    A["CoinGecko API<br/>/coins/markets"] -->|"HTTP GET<br/>timeout + reintentos"| B["src/extract.py"]
    B -->|"JSON crudo<br/>(sin transformar)"| C[("data/raw/<br/>coins_markets_&lt;ts&gt;.json")]
    C -->|"load job<br/>idempotente"| D["src/load.py"]
    D --> E[("BigQuery<br/>crypto.stg_coins_markets<br/>(JSON crudo)")]
    E -->|"sql/transform_coins_markets.sql<br/>JSON_VALUE + CAST"| F[("BigQuery<br/>crypto.coins_markets<br/>(tipada)")]
```

Dos principios de diseño:

1. **El dato crudo nunca se transforma antes de almacenarse** (ni en disco ni
   en staging). Si la transformación tiene un bug o mañana hace falta un campo
   que hoy no se extrae, basta reescribir el SQL — no hay que re-extraer nada.
2. **Todo es idempotente.** La carga consulta qué archivos ya están en staging
   y los salta; la tabla tipada se reconstruye entera con
   `CREATE OR REPLACE TABLE`. Re-ejecutar cualquier paso nunca duplica datos.

## Extracción: manejo de errores y rate limit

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

## Carga y transformación (ELT en BigQuery)

- **Staging (`crypto.stg_coins_markets`)**: una fila por moneda con metadatos
  de linaje (`source_file`, `snapshot_ts`, `ingested_at`) y el JSON de
  CoinGecko intacto en una columna de tipo `JSON`. La carga usa **load jobs**
  (gratuitos y compatibles con el sandbox, que no soporta streaming).
- **Tabla tipada (`crypto.coins_markets`)**: se reconstruye con
  `CREATE OR REPLACE TABLE ... AS SELECT`, extrayendo campos con
  `JSON_VALUE()` y fijando tipos con `CAST` (JSON_VALUE devuelve siempre
  STRING). El SQL vive en `sql/` como artefacto de primera clase;
  `src/transform.py` es solo el runner que lo ejecuta.
- **Credenciales**: cuenta de servicio con permisos mínimos (BigQuery Data
  Editor + Job User). La llave y la configuración viven fuera de git
  (`.gcp/`, `.env`); `.env.example` documenta las variables necesarias.

## Estructura del repo

```
crypto-pipeline/
├── pyproject.toml    # dependencias directas
├── uv.lock           # versiones exactas de todo (se versiona)
├── .env.example      # plantilla de configuración (el .env real no se versiona)
├── src/
│   ├── extract.py    # Fase 1: extracción CoinGecko → data/raw/
│   ├── load.py       # Fase 2: data/raw/ → BigQuery staging (idempotente)
│   └── transform.py  # Fase 2: runner del SQL de transformación
├── sql/
│   └── transform_coins_markets.sql   # staging → tabla tipada
└── data/
    └── raw/          # JSON crudo con timestamp (ignorado en git)
```

Los datos extraídos **no se versionan en git**: son regenerables ejecutando el
pipeline, crecen sin límite y git está diseñado para código, no para datos.

## Cómo ejecutar

Requiere [uv](https://docs.astral.sh/uv/), Python 3.12+ y un proyecto de GCP
con el [sandbox de BigQuery](https://cloud.google.com/bigquery/docs/sandbox)
(gratuito, sin tarjeta). Copia `.env.example` a `.env` y rellena tus valores
(ID del proyecto y ruta a la llave de tu cuenta de servicio).

```bash
uv sync                            # reconstruye el entorno desde uv.lock
uv run python src/extract.py       # 1. CoinGecko → data/raw/*.json
uv run python src/load.py          # 2. data/raw/ → staging en BigQuery
uv run python src/transform.py     # 3. staging → tabla tipada
```

Salida esperada:

```
100 monedas guardadas en data/raw/coins_markets_20260706T183000Z.json
coins_markets_20260706T183000Z.json: 100 filas
1 archivos nuevos, 100 filas cargadas (0 ya estaban en staging).
crypto.coins_markets reconstruida: 100 filas
```

Nota del sandbox: las tablas expiran a los 60 días por defecto — se
reconstruyen re-ejecutando el pipeline.

## Roadmap

| Fase | Etapa | Estado |
|------|-------|--------|
| 1 | **Extract** — CoinGecko → JSON crudo en `data/raw/` | ✅ |
| 2 | **Load + Transform** — ELT a BigQuery (staging JSON + SQL tipado) | ✅ |
| 3 | **Orquestación / modelado** — programar el pipeline y/o dbt | ⏳ Pendiente |
