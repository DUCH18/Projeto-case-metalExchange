from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from pathlib import Path
import json
import logging
import requests

logger = logging.getLogger(__name__)

# Config
SLACK_WEBHOOK_URL = "" #add o seu para testar
GCP_CONN_ID = "google_cloud_default"
 
# Observabilidade - alerta no Slack 
 
def alert_slack(context):
    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    exec_dt = context["execution_date"]
    log_url = context["task_instance"].log_url
    exception = context.get("exception", "Sem detalhes")
 
    message = {
        "text": (
            f":red_circle: *Pipeline falhou!*\n"
            f">*DAG:* `{dag_id}`\n"
            f">*Task:* `{task_id}`\n"
            f">*Execução:* `{exec_dt}`\n"
            f">*Erro:* `{exception}`\n"
            f">*Logs:* {log_url}"
        )
    }

    try:
        response = requests.post(SLACK_WEBHOOK_URL, json=message, timeout=10)
        response.raise_for_status()
        logger.info("Alerta Slack enviado.")
    except Exception as e:
        logger.error(f"Falha ao enviar alerta Slack: {e}")
 
 
def read_sql(filename:str)->str:
    return (Path(__file__).parent / "SQL_jobs" / filename).read_text()

with DAG(
    dag_id="pipeline_energia_ons",
    schedule_interval="0 6 * * *", #todo dia ass 6h
    start_date=days_ago(1),
    catchup=True, # suporta backfill
    tags=["ons", "energia"],
    default_args={
        "on_failure_callback": alert_slack,  #dispara para QUALQUER task que falhar
        "retries": 2,                         
        "retry_delay": 300,                   
    },
) as dag:

    extract_carga = HttpOperator(
        task_id="extract_carga_energia",
        method="POST",
        http_conn_id="cloud_function_handler",
        endpoint="",
        data=json.dumps({
            "dataset": "carga_energia",
            "year": "{{ execution_date.year }}", 
        }),
        headers={"Content-Type": "application/json"},
        response_check=lambda r: r.status_code == 200,
        log_response=True,
    )

    extract_geracao = HttpOperator(
        task_id="extract_geracao_usina",
        method="POST",
        http_conn_id="cloud_function_handler",
        endpoint="",
        data=json.dumps({
            "dataset": "geracao_usina",
            "year": "{{ execution_date.year }}",
        }),
        headers={"Content-Type": "application/json"},
        response_check=lambda r: r.status_code == 200,
        log_response=True,
    )

    create_tables = BigQueryInsertJobOperator(
        task_id="create_tables_bq",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": read_sql("create_tables.sql"),
                "useLegacySql": False,
            }
        },
    )

 
    populate_dims = BigQueryInsertJobOperator(
        task_id="populate_dims_bq",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": read_sql("populate_dims.sql"),
                "useLegacySql": False,
            }
        },
    )
 
    populate_facts = BigQueryInsertJobOperator(
        task_id="populate_facts_bq",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": read_sql("populate_facts.sql"),
                "useLegacySql": False,
                "queryParameters": [
                    {
                        "name": "execution_date",
                        "parameterType": {"type": "DATE"},
                        "parameterValue": {"value": "{{ ds }}"},
                    }
                ],
            }
        },
    )

    [extract_carga, extract_geracao] >> create_tables >> populate_dims >> populate_facts