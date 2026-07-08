# Crypto Market Data Pipeline

Pipeline ELT de datos de mercado de criptomonedas, construido por fases como
proyecto de aprendizaje de ingeniería de datos.

**Roadmap completo (5 fases).** El pipeline ELT corre solo cada 3 horas como
un DAG de Airflow 3 en Docker (arquitectura de producción: CeleryExecutor
con scheduler, workers, Postgres y Redis separados); la "T" vive en un
proyecto dbt con modelo incremental particionado y data tests que rompen la
corrida si los datos llegan mal; y GitHub Actions valida cada push sin
necesitar credenciales.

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
- **Tabla tipada (`crypto.coins_markets`)**: modelo dbt
  (`dbt/models/coins_markets.sql`) que extrae campos con `JSON_VALUE()` y
  fija tipos con `CAST` (JSON_VALUE devuelve siempre STRING). Materializado
  como **incremental**: cada corrida solo transforma los snapshots nuevos.
- **Credenciales**: cuenta de servicio con permisos mínimos (BigQuery Data
  Editor + Job User). La llave y la configuración viven fuera de git
  (`.gcp/`, `.env`); `.env.example` documenta las variables necesarias.

## Transformación y calidad de datos (dbt)

La "T" del ELT es un proyecto dbt (`dbt/`), el estándar de la industria para
transformación dentro del warehouse:

- **`stg_coins_markets` es un *source*, no un modelo**: la carga la hace
  `src/load.py`; dbt parte de ahí (`models/sources.yml`). La frontera entre
  la "EL" (Python) y la "T" (dbt) queda explícita.
- **`coins_markets` es el único modelo** (`models/coins_markets.sql`),
  seleccionado desde `{{ source(...) }}` para que dbt conozca el linaje.
- **Incremental, particionado y clusterizado**: cada corrida procesa solo
  los snapshots posteriores al último transformado (`is_incremental()` +
  filtro sobre `max(snapshot_ts)`) y los appendea; la tabla está
  particionada por día de `snapshot_ts` (las consultas por fecha solo
  escanean sus particiones) y clusterizada por `coin_id`. Reconstrucción
  desde cero: `dbt build --full-refresh`.
- **Tests que rompen el build**: `not_null` sobre las columnas clave
  (`models/schema.yml`) y un test singular
  (`tests/assert_coin_snapshot_unique.sql`) que verifica que ninguna moneda
  aparezca dos veces en el mismo snapshot — la garantía de idempotencia,
  ahora vigilada en cada corrida.
- **`profiles.yml` sin secretos**: la conexión a BigQuery se arma con
  `env_var()` (proyecto, dataset, ruta de la llave), así el archivo se
  versiona y el mismo perfil funciona en local y dentro del contenedor.
- En el DAG, la tarea `transform` ejecuta **`dbt build`** (modelo + tests en
  una sola pasada): si un test falla, la tarea falla y se ve en la UI de
  Airflow, con reintentos incluidos.

## Orquestación (Airflow 3 en Docker)

El DAG `crypto_pipeline` (`dags/crypto_pipeline.py`, TaskFlow API) encadena
las tres fases y corre **cada 3 horas** (cron `0 */3 * * *`, UTC) con
`catchup=False` y 2 reintentos por tarea:

```mermaid
flowchart LR
    subgraph DAG["DAG crypto_pipeline (cada 3 h)"]
        E["extract"] --> L["load"] --> T["transform"]
    end
```

El despliegue usa el Docker Compose oficial de Airflow con la topología de
producción — cada responsabilidad en su propio contenedor:

| Servicio | Rol |
|---|---|
| `postgres` | Metadata DB: la fuente de verdad de todo el estado (corridas, tareas, usuarios). Persiste en un volumen. |
| `redis` | Broker: la cola entre el scheduler y los workers. |
| `airflow-scheduler` | Decide *cuándo* toca cada tarea y la encola. |
| `airflow-dag-processor` | Parsea `dags/` y registra los DAGs (proceso aparte: un DAG roto no tumba al scheduler). |
| `airflow-worker` | Saca tareas de la cola y **ejecuta el código del pipeline** (CeleryExecutor: escalable añadiendo workers). |
| `airflow-apiserver` | UI y API en `localhost:8080`. |
| `airflow-triggerer` | Esperas asíncronas (sensores diferidos). |
| `airflow-init` | Job de un solo uso: migra la DB, crea el admin, arregla permisos. |

Decisiones de diseño de esta fase:

1. **Imagen custom, secretos en runtime.** El `Dockerfile` extiende
   `apache/airflow:3.3.0` con las dependencias del proyecto
   (`requirements.txt` con mínimos laxos, para no pelear con las ~700
   librerías de la imagen; el mismo `pip install` fija `apache-airflow==3.3.0`
   para que pip no lo cambie al resolver). La llave de GCP **nunca entra a la
   imagen**: se monta como volumen read-only y las imágenes pueden compartirse
   sin fugar credenciales.
2. **El mismo código corre en ambos mundos.** Los scripts anclan sus rutas a
   la raíz del proyecto vía `Path(__file__)`, así que funcionan igual en tu
   máquina (raíz = el repo) y en los contenedores (raíz = `/opt/airflow`,
   donde se montan `src/`, `dbt/`, `data/` y `.gcp/`).
3. **Config por variables de entorno** (12-factor). El compose inyecta
   `GCP_PROJECT_ID`, `BQ_DATASET` y la ruta de la llave *del contenedor*;
   `load_dotenv` respeta las variables ya definidas, así que el `.env` local
   y el entorno de los contenedores conviven sin `if`s.
4. **Los imports pesados viven dentro de las tareas.** El dag-processor
   re-parsea los DAGs constantemente; importar `google-cloud-bigquery` a
   nivel de módulo lo haría pagar ese costo en cada parseo.

## Estructura del repo

```
crypto-pipeline/
├── pyproject.toml        # dependencias directas (entorno local, uv)
├── uv.lock               # versiones exactas de todo (se versiona)
├── requirements.txt      # dependencias para la imagen de Airflow
├── Dockerfile            # apache/airflow:3.3.0 + dependencias del pipeline
├── docker-compose.yaml   # stack de Airflow (CeleryExecutor) adaptado al repo
├── .env.example          # plantilla de configuración (el .env real no se versiona)
├── dags/
│   └── crypto_pipeline.py   # Fase 3: DAG extract >> load >> transform (cada 3 h)
├── src/
│   ├── extract.py        # Fase 1: extracción CoinGecko → data/raw/
│   └── load.py           # Fase 2: data/raw/ → BigQuery staging (idempotente)
├── dbt/                  # Fase 4: la "T" del ELT
│   ├── dbt_project.yml
│   ├── profiles.yml      # conexión por env_var(), sin secretos (se versiona)
│   ├── models/           # sources.yml, coins_markets.sql, schema.yml (tests)
│   └── tests/            # test singular de unicidad moneda+snapshot
├── data/
│   └── raw/              # JSON crudo con timestamp (ignorado en git)
└── logs/, config/, plugins/   # runtime de Airflow (ignorados en git)
```

Los datos extraídos **no se versionan en git**: son regenerables ejecutando el
pipeline, crecen sin límite y git está diseñado para código, no para datos.

## Cómo ejecutar

Requiere [uv](https://docs.astral.sh/uv/), Python 3.12+ y un proyecto de GCP
con el [sandbox de BigQuery](https://cloud.google.com/bigquery/docs/sandbox)
(gratuito, sin tarjeta). Copia `.env.example` a `.env` y rellena tus valores
(ID del proyecto y ruta a la llave de tu cuenta de servicio).

### Manual (uv)

```bash
uv sync                            # reconstruye el entorno desde uv.lock
uv run python src/extract.py       # 1. CoinGecko → data/raw/*.json
uv run python src/load.py          # 2. data/raw/ → staging en BigQuery
uv run --env-file .env dbt build --project-dir dbt --profiles-dir dbt
                                   # 3. staging → tabla tipada + tests
```

(`--env-file .env` porque dbt lee su configuración de variables de entorno,
no del `.env` directamente.)

Salida esperada (resumida):

```
100 monedas guardadas en data/raw/coins_markets_20260706T183000Z.json
coins_markets_20260706T183000Z.json: 100 filas
1 archivos nuevos, 100 filas cargadas (0 ya estaban en staging).
Done. PASS=7 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=7
```

Nota del sandbox: las tablas expiran a los 60 días por defecto — pero como el
DAG escribe cada 3 horas, la expiración se renueva sola mientras el stack corra.

### Orquestado con Airflow (recomendado)

Requiere Docker con ~4 GB de RAM disponibles. Además de las variables de GCP,
el `.env` necesita las de Airflow (ver `.env.example`: `AIRFLOW_UID`,
`FERNET_KEY`, `AIRFLOW__API_AUTH__JWT_SECRET`, usuario admin).

```bash
docker compose build              # imagen custom (solo la 1.ª vez o si cambian deps)
docker compose up airflow-init    # migra la metadata DB y crea el usuario admin
docker compose up -d              # levanta el stack completo
docker compose exec airflow-scheduler airflow dags unpause crypto_pipeline
```

UI en <http://localhost:8080> (credenciales: las `_AIRFLOW_WWW_USER_*` del
`.env`). Desde ahí se ven las corridas, logs por tarea y reintentos. Comandos
útiles:

```bash
# corrida completa de prueba, con logs en terminal
docker compose exec airflow-scheduler airflow dags test crypto_pipeline
docker compose down               # apagar (el estado persiste en el volumen)
docker compose down -v            # apagar Y borrar la metadata DB
```

## CI (GitHub Actions)

Cada push y PR corre `.github/workflows/ci.yml`, que valida el repo **sin
credenciales de GCP** (nada se conecta a BigQuery): `uv sync --frozen`
(el lockfile debe estar al día), `compileall` sobre `src/` y `dags/`
(errores de sintaxis), y `dbt parse` con variables dummy (valida modelos,
YAML, refs y Jinja del proyecto dbt).

## Roadmap

| Fase | Etapa | Estado |
|------|-------|--------|
| 1 | **Extract** — CoinGecko → JSON crudo en `data/raw/` | ✅ |
| 2 | **Load + Transform** — ELT a BigQuery (staging JSON + SQL tipado) | ✅ |
| 3 | **Orquestación** — Airflow 3 en Docker, DAG cada 3 horas | ✅ |
| 4 | **Modelado** — transformación migrada a dbt (source, modelo, tests) | ✅ |
| 5 | **Escalabilidad y CI** — modelo incremental particionado + GitHub Actions | ✅ |
