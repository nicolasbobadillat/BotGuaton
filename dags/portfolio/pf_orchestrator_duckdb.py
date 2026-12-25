"""
pf_orchestrator_duckdb - MinIO -> SQL transformers -> DuckDB.
"""
import sys
from pathlib import Path
from datetime import datetime, timedelta
import pendulum

_portfolio_root = str(Path(__file__).resolve().parents[1])
if _portfolio_root not in sys.path:
    sys.path.insert(0, _portfolio_root)

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator


default_args = {
    "owner": "portfolio",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

local_tz = pendulum.timezone("America/Santiago")

with DAG(
    dag_id="pf_orchestrator_duckdb",
    default_args=default_args,
    start_date=datetime(2026, 3, 1, tzinfo=local_tz),
    schedule=None,  # Desactivado: el flujo único de las 20:00 hrs lo orquesta ops/run_full_flow.py desde el host
    catchup=False,
    tags=["portfolio", "pf", "duckdb"],
    doc_md="Scrape -> DuckDB using SQL transformers.",
) as dag:

    trigger_scrape = TriggerDagRunOperator(
        task_id="trigger_scrape",
        trigger_dag_id="pf_scrape_daily",
        wait_for_completion=True,
        execution_timeout=timedelta(hours=4),
        poke_interval=30,
        conf={
            "pf_dt": "{{ ds }}",
            "pf_run_id": "{{ run_id }}",
        },
    )

    trigger_duckdb = TriggerDagRunOperator(
        task_id="trigger_duckdb",
        trigger_dag_id="pf_duckdb_daily",
        wait_for_completion=True,
        conf={
            "pf_dt": "{{ ds }}",
            "pf_run_id": "{{ run_id }}",
        },
    )

    trigger_diff_duckdb = TriggerDagRunOperator(
        task_id="trigger_diff_duckdb",
        trigger_dag_id="pf_diff_duckdb_daily",
        wait_for_completion=True,
        conf={
            "pf_dt": "{{ ds }}",
            "pf_run_id": "{{ run_id }}",
        },
    )

    def _notify_failure(**context):
        from portfolio.libs.alerts import send_alert
        dag_run = context.get("dag_run")
        failed_tasks = [ti.task_id for ti in dag_run.get_task_instances() if ti.state == "failed"]

        send_alert(
            message=f"Pipeline failure in {dag_run.dag_id}",
            level="ERROR",
            context={
                "run_id": dag_run.run_id,
                "ds": context["ds"],
                "failed_tasks": failed_tasks,
            },
        )

    def _generate_ops_report(**context):
        from portfolio.libs.minio_client import upload_ops_report
        dag_run = context.get("dag_run")
        start_time = dag_run.start_date
        end_time = datetime.now(start_time.tzinfo) if start_time and start_time.tzinfo else datetime.now()
        duration_sec = (end_time - start_time).total_seconds() if start_time else 0

        report = {
            "dag_id": dag_run.dag_id,
            "run_id": dag_run.run_id,
            "ds": context["ds"],
            "start_time": start_time.isoformat() if start_time else None,
            "end_time": end_time.isoformat(),
            "duration_sec": duration_sec,
            "state": dag_run.state,
            "counts_per_stage": {
                ti.task_id: ti.state for ti in dag_run.get_task_instances()
                if ti.task_id.startswith("trigger_")
            },
        }
        upload_ops_report(report, context["ds"], dag_run.run_id)

    def _generate_verification_reports(**context):
        import subprocess
        import os
        from datetime import datetime, timedelta
        if "data_interval_end" in context:
            target_dt = context["data_interval_end"].in_timezone("America/Santiago").add(days=1)
        else:
            ds_dt = datetime.strptime(context["ds"], "%Y-%m-%d")
            target_dt = ds_dt + timedelta(days=2)
        pf_dt = target_dt.strftime("%Y-%m-%d")
        
        possible_paths = [
            "/opt/airflow/botguaton_publish_ops/ops/generate_report.py",
            "/opt/airflow/dags/botguaton_publish_ops/ops/generate_report.py",
            str(Path(__file__).resolve().parents[3] / "botguaton_publish_ops" / "ops" / "generate_report.py"),
        ]
        script_path = None
        for p in possible_paths:
            if os.path.exists(p):
                script_path = p
                break
            
        if script_path:
            DAYS_MAP = {
                0: "lunes", 1: "martes", 2: "miercoles", 3: "jueves",
                4: "viernes", 5: "sabado", 6: "domingo"
            }
            day_name = DAYS_MAP[target_dt.weekday()]
            category = f"restaurantes_{day_name}"
            
            cmd = ["python", script_path, "--date", pf_dt, "--category", category]
            print(f"Generando reportes CSV y HTML ejecutando: {' '.join(cmd)}")
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=300,
            )
            print("--- SALIDA GENERATE_REPORT ---")
            print(result.stdout)
            print("--- ERRORES GENERATE_REPORT ---")
            print(result.stderr)
            if result.returncode != 0:
                print(f"[WARN] generate_report.py fallo con codigo {result.returncode}")
        else:
            print(f"[ERROR] No se encontro el script generate_report.py en ninguna de las rutas: {possible_paths}")

    notify_failure = PythonOperator(
        task_id="notify_failure",
        python_callable=_notify_failure,
        trigger_rule="one_failed",
    )

    generate_ops_report = PythonOperator(
        task_id="generate_ops_report",
        python_callable=_generate_ops_report,
        trigger_rule="all_done",
    )

    generate_verification_reports = PythonOperator(
        task_id="generate_verification_reports",
        python_callable=_generate_verification_reports,
        trigger_rule="all_success",
    )

    trigger_publish_ops = TriggerDagRunOperator(
        task_id="trigger_publish_ops",
        trigger_dag_id="pf_publish_ops_daily",
        wait_for_completion=False,
        conf={
            "pf_dt": "{{ data_interval_end.in_timezone('America/Santiago').add(days=1).to_date_string() }}",
            "pf_run_id": "{{ run_id }}",
        },
    )

    pipeline_status_gate = EmptyOperator(
        task_id="pipeline_status_gate",
        trigger_rule="all_success",
    )

    trigger_scrape >> trigger_duckdb >> trigger_diff_duckdb

    for t in [trigger_scrape, trigger_duckdb, trigger_diff_duckdb]:
        t >> notify_failure

    trigger_diff_duckdb >> generate_verification_reports >> trigger_publish_ops >> [generate_ops_report, pipeline_status_gate]
