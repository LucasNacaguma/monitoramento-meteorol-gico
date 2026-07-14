"""
DAG do Apache Airflow: pipeline_clima_brasil

Orquestra as três etapas do pipeline (extract -> transform -> load) de forma
sequencial, a cada hora, com retries automáticos em caso de falha temporária
de rede (ex.: instabilidade da API ou do banco).

Para o Airflow enxergar este arquivo, copie-o (ou aponte a variável
AIRFLOW_HOME/dags_folder) para a pasta de DAGs configurada - veja o README
na seção "Como executar".
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.extract.main import run as run_extract
from src.load.main import run as run_load
from src.transform.main import run as run_transform

default_args = {
    "owner": "lucas",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
}

with DAG(
    dag_id="pipeline_clima_brasil",
    description="Coleta, transforma e carrega dados meteorológicos de capitais brasileiras",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule_interval="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["clima", "etl", "meteorologia"],
) as dag:

    task_extract = PythonOperator(
        task_id="extract",
        python_callable=run_extract,
    )

    task_transform = PythonOperator(
        task_id="transform",
        python_callable=run_transform,
    )

    task_load = PythonOperator(
        task_id="load",
        python_callable=run_load,
    )

    task_extract >> task_transform >> task_load
