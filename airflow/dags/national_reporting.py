from datetime import timedelta
from hashlib import sha256

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.sdk import DAG, Param, get_current_context, task
from pendulum import datetime

with DAG(
    dag_id="national_reporting",
    description="Publish twelve months of nationwide NFIP claims and exposure to Delta",
    schedule=None,
    start_date=datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={
        "snapshot": Param("23ebe790d5401656", type="string", pattern="^[0-9a-f]{16}$"),
        "report_year": Param(2023, type="integer", minimum=1900, maximum=2100),
    },
    render_template_as_native_obj=True,
    tags=["fema", "databricks"],
):
    @task
    def submission_token() -> str:
        context = get_current_context()
        run = context["dag_run"]
        params = context["params"]
        key = f"{run.dag_id}:{run.run_id}:{run.clear_number}:{params['snapshot']}:{params['report_year']}"
        return sha256(key.encode()).hexdigest()

    publish = DatabricksRunNowOperator(
        task_id="publish_national_gold",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.national_reporting_job_id | int }}",
        job_parameters={
            "snapshot": "{{ params.snapshot | tojson }}",
            "report_year": "{{ params.report_year | string | tojson }}",
        },
        idempotency_token="{{ ti.xcom_pull(task_ids='submission_token') }}",
        wait_for_termination=True,
        polling_period_seconds=15,
        databricks_retry_limit=5,
        databricks_retry_delay=5,
        retries=1,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=30),
    )

    submission_token() >> publish
