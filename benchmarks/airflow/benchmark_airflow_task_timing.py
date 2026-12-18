
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import create_engine, inspect, text
from airflow.configuration import conf


PROJECT_ROOT = Path(
    "/mnt/d/DataEngineering/Project1_Batch_ELT"
)

OUTPUT_DIR = PROJECT_ROOT / "benchmarks" / "airflow"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

DAG_ID = "olist_incremental_data_pipeline"

RUN_ID = "manual__2026-12-16T08:58:37.169423+00:00"

CSV_PATH = OUTPUT_DIR / "airflow_task_timings.csv"
JSON_PATH = OUTPUT_DIR / "airflow_task_timing_summary.json"


def main():
    print("=" * 70)
    print("PHASE 13.5 - AIRFLOW TASK EXECUTION TIMING")
    print("=" * 70)

    # Read Airflow's configured metadata database connection.
    # Never print the connection string because it may contain credentials.
    database_url = conf.get("database", "sql_alchemy_conn")
    engine = create_engine(database_url, pool_pre_ping=True)

    try:
        inspector = inspect(engine)
        tables = inspector.get_table_names()

        if "task_instance" not in tables:
            raise RuntimeError(
                "Airflow task_instance table was not found."
            )

        columns = {
            column["name"]
            for column in inspector.get_columns("task_instance")
        }

        required = {
            "dag_id",
            "task_id",
            "run_id",
            "state",
            "start_date",
            "end_date",
        }

        missing = required - columns

        if missing:
            raise RuntimeError(
                f"Missing expected metadata columns: {sorted(missing)}"
            )

        print("\nReading completed task instances...")
        print("DAG:", DAG_ID)
        print("Run:", RUN_ID)

        query = text("""
            SELECT
                task_id,
                state,
                start_date,
                end_date
            FROM task_instance
            WHERE dag_id = :dag_id
              AND run_id = :run_id
            ORDER BY start_date, task_id
        """)

        with engine.connect() as connection:
            records = connection.execute(
                query,
                {
                    "dag_id": DAG_ID,
                    "run_id": RUN_ID,
                },
            ).mappings().all()

        if not records:
            raise RuntimeError(
                "No task instances found for the specified DAG run. "
                "Check the DAG ID and run ID."
            )

        results = []

        for record in records:
            start = record["start_date"]
            end = record["end_date"]

            duration = None

            if start is not None and end is not None:
                duration = round(
                    (end - start).total_seconds(),
                    3,
                )

            results.append({
                "task_id": record["task_id"],
                "state": record["state"],
                "start_date": (
                    start.isoformat() if start else None
                ),
                "end_date": (
                    end.isoformat() if end else None
                ),
                "duration_seconds": duration,
            })

        # Write task-level CSV.
        with CSV_PATH.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as file:
            writer = csv.DictWriter(
                file,
                fieldnames=[
                    "task_id",
                    "state",
                    "start_date",
                    "end_date",
                    "duration_seconds",
                ],
            )

            writer.writeheader()
            writer.writerows(results)

        measured = [
            row["duration_seconds"]
            for row in results
            if row["duration_seconds"] is not None
        ]

        # Both success and skipped are valid Airflow outcomes.
        valid_states = {"success", "skipped"}

        states_valid = all(
            row["state"] in valid_states
            for row in results
        )

        has_successful_task = any(
            row["state"] == "success"
            for row in results
        )

        # Calculate DAG wall-clock duration from task timestamps.
        valid_starts = [
            record["start_date"]
            for record in records
            if record["start_date"] is not None
        ]

        valid_ends = [
            record["end_date"]
            for record in records
            if record["end_date"] is not None
        ]

        if not valid_starts or not valid_ends:
            raise RuntimeError(
                "Cannot calculate DAG wall-clock duration: "
                "task timestamps are missing."
            )

        run_start = min(valid_starts)
        run_end = max(valid_ends)

        dag_wall_clock_seconds = round(
            (run_end - run_start).total_seconds(),
            3,
        )

        # Build summary report.
        summary = {
            "benchmark": "Airflow Task Execution Timing",
            "executed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "dag_id": DAG_ID,
            "run_id": RUN_ID,
            "task_count": len(results),
            "completed_tasks_with_timings": len(measured),
            "successful_tasks": sum(
                row["state"] == "success"
                for row in results
            ),
            "skipped_tasks": sum(
                row["state"] == "skipped"
                for row in results
            ),
            "failed_or_other_tasks": [
                row["task_id"]
                for row in results
                if row["state"] not in valid_states
            ],
            "tasks": results,
            "total_task_execution_seconds": round(
                sum(measured),
                3,
            ),
            "dag_wall_clock_seconds": dag_wall_clock_seconds,
            "correctness": (
                "PASS"
                if states_valid and has_successful_task
                else "CHECK_TASK_STATES"
            ),
        }

        JSON_PATH.write_text(
            json.dumps(summary, indent=4),
            encoding="utf-8",
        )

        # Display results.
        print("\nTASK EXECUTION RESULTS")
        print("-" * 70)

        for row in results:
            duration = row["duration_seconds"]

            duration_text = (
                f"{duration:.3f} seconds"
                if duration is not None
                else "Timing unavailable"
            )

            print(
                f"{row['task_id']:<30} "
                f"{str(row['state']):<12} "
                f"{duration_text}"
            )

        print("-" * 70)
        print(
            "Successful tasks:",
            summary["successful_tasks"],
        )
        print(
            "Skipped tasks:",
            summary["skipped_tasks"],
        )
        print(
            "Total task execution time:",
            summary["total_task_execution_seconds"],
            "seconds",
        )
        print(
            "DAG wall-clock duration:",
            summary["dag_wall_clock_seconds"],
            "seconds",
        )
        print("Tasks found:", len(results))
        print("Correctness:", summary["correctness"])
        print("\nCSV:", CSV_PATH)
        print("JSON:", JSON_PATH)

        if summary["correctness"] != "PASS":
            raise RuntimeError(
                "Airflow task states require investigation."
            )

        print("\nPHASE 13.5 BENCHMARK COMPLETED.")

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()

