from datetime import timedelta
from hashlib import sha256

from airflow.exceptions import AirflowFailException
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable
from pendulum import datetime


with DAG(
    dag_id="florida_monthly",
    description="Publish one month of Florida payout and coverage totals from a loaded FEMA snapshot",
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2023, 1, 1, tz="UTC"),
    end_date=datetime(2023, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"snapshot": Param("23ebe790d5401656", type="string", pattern="^[0-9a-f]{16}$")},
    render_template_as_native_obj=True,
    tags=["fema", "databricks"],
):
    @task
    def define_month() -> dict[str, str]:
        context = get_current_context()
        start = context["data_interval_start"]
        end = context["data_interval_end"]
        if start is None or end is None or start.year != 2023 or start != start.start_of("month"):
            raise AirflowFailException("Expected a calendar-month data interval starting in 2023")
        if end != start.add(months=1):
            raise AirflowFailException("Data interval must end at the start of the next month")
        run = context["dag_run"]
        snapshot = context["params"]["snapshot"]
        run_key = f"{run.dag_id}:{run.run_id}:{run.clear_number}:{snapshot}"
        return {
            "snapshot": snapshot,
            "interval_start": start.to_date_string(),
            "interval_end": end.to_date_string(),
            "token": sha256(run_key.encode()).hexdigest(),
        }

    month = define_month()
    run_month = DatabricksRunNowOperator(
        task_id="run_databricks_month",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.florida_monthly_job_id | int }}",
        job_parameters={
            "snapshot": "{{ ti.xcom_pull(task_ids='define_month')['snapshot'] | tojson }}",
            "interval_start": "{{ ti.xcom_pull(task_ids='define_month')['interval_start'] }}",
            "interval_end": "{{ ti.xcom_pull(task_ids='define_month')['interval_end'] }}",
        },
        idempotency_token="{{ ti.xcom_pull(task_ids='define_month')['token'] }}",
        wait_for_termination=True,
        polling_period_seconds=15,
        databricks_retry_limit=5,
        databricks_retry_delay=5,
        retries=1,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=45),
    )
    month >> run_month
