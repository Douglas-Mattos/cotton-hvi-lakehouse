from datetime import datetime, timedelta
import time
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook


JOB_ID = 255254619136849
CONNECTION_ID = "databricks_default"

TEMPO_MAXIMO_JOB = 3 * 60 * 60  # 3 horas
INTERVALO_CONSULTA = 30  # segundos


def executar_job_databricks():

    conn = BaseHook.get_connection(CONNECTION_ID)

    host = conn.host.rstrip("/")
    token = conn.password

    if not host or not token:
        raise ValueError(
            "Host ou token não configurado na conexão Databricks."
        )

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    # Inicia o Job no Databricks
    resposta = requests.post(
        f"{host}/api/2.1/jobs/run-now",
        headers=headers,
        json={"job_id": JOB_ID},
        timeout=30
    )

    resposta.raise_for_status()

    run_id = resposta.json()["run_id"]

    print(f"Job iniciado. Run ID: {run_id}")

    # Aguarda a conclusão, respeitando o limite de 3 horas
    inicio = time.monotonic()

    while True:

        if time.monotonic() - inicio > TEMPO_MAXIMO_JOB:
            raise TimeoutError(
                "O Job ultrapassou o limite de 3 horas."
            )

        status = requests.get(
            f"{host}/api/2.1/jobs/runs/get",
            headers=headers,
            params={"run_id": run_id},
            timeout=30
        )

        status.raise_for_status()

        dados = status.json()
        estado = dados["state"]["life_cycle_state"]

        print(f"Estado atual: {estado}")

        if estado == "TERMINATED":

            resultado = dados["state"].get("result_state")

            if resultado != "SUCCESS":
                raise RuntimeError(
                    f"Job terminou com resultado: {resultado}"
                )

            print("Pipeline concluído com sucesso!")
            break

        if estado in ["SKIPPED", "INTERNAL_ERROR"]:
            raise RuntimeError(
                f"Job terminou com estado inesperado: {estado}"
            )

        time.sleep(INTERVALO_CONSULTA)


with DAG(
    dag_id="cotton_hvi_pipeline",
    description="Orquestra o pipeline de algodão Bronze, Silver e Gold",
    start_date=datetime(2026, 11, 25),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["algodao", "databricks", "medallion"]
) as dag:

    executar_pipeline = PythonOperator(
        task_id="executar_job_databricks",
        python_callable=executar_job_databricks,
        execution_timeout=timedelta(hours=4)
    )