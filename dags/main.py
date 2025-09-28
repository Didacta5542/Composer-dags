from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os

# Importar módulo de lectura
from modules.reader import read_top100_from_bq

# Ruta al query
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
QUERY_FILE = os.path.join(BASE_DIR, "queries", "top100_transactions.sql")

# Configuración DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1
}

with DAG(
    dag_id="bq_top100_transactions",
    default_args=default_args,
    description="Lee los primeros 100 registros de super_transactions_history en BigQuery",
    schedule_interval=None,  # Se ejecuta bajo demanda
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["bigquery", "pagaqui"]
) as dag:

    def extract_top100(**context):
        records = read_top100_from_bq(QUERY_FILE)
        
        # Mostrar los primeros 5 en logs
        for row in records[:5]:
            print(row)
        
        # Pasar resultados por XCom
        context["ti"].xcom_push(key="top100", value=records)

    extract_task = PythonOperator(
        task_id="extract_top100_from_bq",
        python_callable=extract_top100,
        provide_context=True
    )

    extract_task
