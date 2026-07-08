"""DAG del pipeline ELT de criptos: extract >> load >> transform.

Extract y load reusan los main() de src/; transform es `dbt build`
(reconstruye crypto.coins_markets y corre sus tests). Corre cada 3 horas
(UTC, cron "0 */3 * * *"). Los imports de src/ van DENTRO de cada tarea:
el dag-processor re-parsea este archivo constantemente y no tiene por qué
cargar google-cloud-bigquery solo para registrar el DAG.
"""

from datetime import datetime, timedelta

from airflow.sdk import dag, task


@dag(
    dag_id="crypto_pipeline",
    schedule="0 */3 * * *",
    start_date=datetime(2026, 7, 1),
    catchup=False,
    # Reintentos a nivel de tarea; el retry fino de HTTP (429/5xx) ya lo
    # hace tenacity dentro de extract.
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["crypto", "elt", "bigquery"],
)
def crypto_pipeline():
    @task
    def extract():
        """Top 100 criptos de CoinGecko -> JSON crudo en data/raw/."""
        from src import extract as step

        step.main()

    @task
    def load():
        """JSON crudos nuevos -> crypto.stg_coins_markets (idempotente)."""
        from src import load as step

        step.main()

    @task.bash
    def transform() -> str:
        """dbt build: staging -> crypto.coins_markets tipada + data tests."""
        return (
            "dbt build --project-dir /opt/airflow/dbt "
            "--profiles-dir /opt/airflow/dbt"
        )

    extract() >> load() >> transform()


crypto_pipeline()
