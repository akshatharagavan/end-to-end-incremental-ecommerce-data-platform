from datetime import timedelta
from pathlib import Path
import json

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import (
    BranchPythonOperator,
    PythonOperator,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule


PROJECT_ROOT = Path(
    "/mnt/d/DataEngineering/Project1_Batch_ELT"
)

REPORT_FILE = (
    PROJECT_ROOT
    / "docs"
    / "incremental_extraction_report.json"
)

REPORT_DIR = (
    PROJECT_ROOT
    / "docs"
    / "airflow_pipeline"
)

WINDOWS_SCRIPT = (
    r"D:\DataEngineering\Project1_Batch_ELT"
    r"\scripts\run_airflow_task.ps1"
)


def choose_processing_path(**context):

    if not REPORT_FILE.is_file():
        raise FileNotFoundError(
            f"Extraction report missing: {REPORT_FILE}"
        )

    report = json.loads(
        REPORT_FILE.read_text(encoding="utf-8")
    )

    status = report.get("status")

    if status == "SUCCESS_NO_NEW_CHANGES":

        print("No new source changes were found.")

        return "skip_no_changes"

    if status != "SUCCESS":
        raise ValueError(
            f"Unexpected extraction status: {status}"
        )

    if report.get("events_extracted", 0) <= 0:
        raise ValueError(
            "Successful extraction contains zero events."
        )

    if report.get("snapshots_extracted", 0) <= 0:
        raise ValueError(
            "Successful extraction contains zero snapshots."
        )

    snapshot_file = report.get("snapshots_file")

    if not snapshot_file:
        raise ValueError(
            "snapshots_file missing from extraction report."
        )

    normalized_file = snapshot_file.replace("\\", "/")

    snapshot_path = PROJECT_ROOT / normalized_file

    if not snapshot_path.is_file():
        raise FileNotFoundError(
            f"Snapshot file does not exist: {snapshot_path}"
        )

    context["ti"].xcom_push(
        key="snapshot_file",
        value=snapshot_file
    )

    print("New source changes detected.")
    print("Snapshot file:", snapshot_file)

    return "merge_silver"


def record_completion(**context):

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    report = {
        "dag_id": context["dag"].dag_id,
        "run_id": context["run_id"],
        "logical_date": str(
            context.get("logical_date")
        ),
        "status": "SUCCESS",
        "completed_at_utc": (
            pendulum.now("UTC").to_iso8601_string()
        ),
    }

    report_path = REPORT_DIR / "latest_run.json"

    report_path.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print("Pipeline completion report:", report_path)


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="olist_incremental_data_pipeline",
    description=(
        "Incremental Olist pipeline using MySQL, "
        "Bronze, Silver, quality checks, warehouse and dbt."
    ),
    start_date=pendulum.datetime(
        2026, 12, 16, tz="UTC"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=DEFAULT_ARGS,
    tags=[
        "olist",
        "data-engineering",
        "incremental"
    ],
) as dag:

    extract_orders = BashOperator(
        task_id="extract_orders",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f'-File "{WINDOWS_SCRIPT}" '
            "-TaskName extract"
        ),
        execution_timeout=timedelta(minutes=30),
    )

    check_extraction = BranchPythonOperator(
        task_id="check_extraction",
        python_callable=choose_processing_path,
    )

    merge_silver = BashOperator(
        task_id="merge_silver",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f'-File "{WINDOWS_SCRIPT}" '
            "-TaskName merge "
            "-SnapshotFile "
            "'{{ ti.xcom_pull("
            "task_ids=\"check_extraction\", "
            "key=\"snapshot_file\") }}'"
        ),
        execution_timeout=timedelta(minutes=60),
    )

    run_quality_checks = BashOperator(
        task_id="run_quality_checks",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f'-File "{WINDOWS_SCRIPT}" '
            "-TaskName quality"
        ),
        execution_timeout=timedelta(minutes=45),
    )

    rebuild_warehouse = BashOperator(
        task_id="rebuild_warehouse",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f'-File "{WINDOWS_SCRIPT}" '
            "-TaskName warehouse"
        ),
        execution_timeout=timedelta(minutes=60),
    )

    run_dbt_build = BashOperator(
        task_id="run_dbt_build",
        bash_command=(
            "powershell.exe -NoProfile -NonInteractive "
            "-ExecutionPolicy Bypass "
            f'-File "{WINDOWS_SCRIPT}" '
            "-TaskName dbt"
        ),
        execution_timeout=timedelta(minutes=60),
    )

    skip_no_changes = EmptyOperator(
        task_id="skip_no_changes"
    )

    pipeline_complete = PythonOperator(
        task_id="pipeline_complete",
        python_callable=record_completion,
        trigger_rule=(
            TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
        ),
    )

    extract_orders >> check_extraction

    (
        check_extraction
        >> merge_silver
        >> run_quality_checks
        >> rebuild_warehouse
        >> run_dbt_build
        >> pipeline_complete
    )

    (
        check_extraction
        >> skip_no_changes
        >> pipeline_complete
    )
