"""Monthly NYC Yellow Taxi pipeline: raw file -> clean -> Iceberg table -> daily analysis."""
from datetime import datetime, timedelta

from airflow.sdk import CronDataIntervalTimetable, DAG, Param, task

import taxi_processing as tp

# Empty, or YYYY-MM with month 01-12.
MONTH_PATTERN = r"^(\d{4}-(0[1-9]|1[0-2]))?$"

with DAG(
    dag_id="nyc_taxi_monthly_iceberg",
    description="Monthly NYC Yellow Taxi pipeline into an Apache Iceberg table",
    schedule=CronDataIntervalTimetable("@monthly", timezone="UTC"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    params={
        "month": Param(
            "",
            type="string",
            pattern=MONTH_PATTERN,
            description="Month to process, as YYYY-MM (e.g. 2025-10). Required for manual runs; "
            "leave empty on scheduled runs (the month before the run date is used).",
        )
    },
):

    @task
    def ingest_raw(params: dict, **context) -> str:
        month = (params.get("month") or "").strip()
        if not month:
            run_type = context["dag_run"].run_type
            if str(getattr(run_type, "value", run_type)) != "scheduled":
                raise ValueError("Manual runs must set the 'month' parameter (YYYY-MM).")
            month = context["data_interval_start"].strftime("%Y-%m")
        tp.ingest(month)
        return month

    @task
    def clean_data(month: str) -> dict:
        return tp.clean(month)

    @task
    def load_to_iceberg(month: str) -> int:
        return tp.load_iceberg(month)

    @task
    def analyze_daily() -> int:
        return tp.analyze()

    month = ingest_raw()
    cleaned = clean_data(month)
    loaded = load_to_iceberg(month)
    cleaned >> loaded >> analyze_daily()
