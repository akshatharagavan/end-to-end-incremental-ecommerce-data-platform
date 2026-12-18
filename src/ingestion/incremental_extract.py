
from datetime import datetime, timezone
from pathlib import Path
import json
import os

import pandas as pd
from sqlalchemy import text

from src.warehouse.mysql_connection import get_mysql_engine


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_EVENTS_DIR = (
    PROJECT_ROOT / "data" / "bronze" / "orders" / "events"
)

BRONZE_SNAPSHOTS_DIR = (
    PROJECT_ROOT / "data" / "bronze" / "orders" / "snapshots"
)

DOCS_DIR = PROJECT_ROOT / "docs"

REPORT_PATH = DOCS_DIR / "incremental_extraction_report.json"

PIPELINE_NAME = "orders_incremental"

ENGINE = get_mysql_engine("olist_source")


def create_watermark_table():
    with ENGINE.begin() as connection:
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS pipeline_watermarks (
                pipeline_name VARCHAR(100) PRIMARY KEY,
                last_change_id BIGINT NOT NULL DEFAULT 0,
                updated_at DATETIME(6) NOT NULL
            )
        """))

        connection.execute(
            text("""
                INSERT IGNORE INTO pipeline_watermarks (
                    pipeline_name,
                    last_change_id,
                    updated_at
                )
                VALUES (
                    :pipeline_name,
                    0,
                    UTC_TIMESTAMP(6)
                )
            """),
            {"pipeline_name": PIPELINE_NAME},
        )


def get_watermark():
    with ENGINE.connect() as connection:
        result = connection.execute(
            text("""
                SELECT last_change_id
                FROM pipeline_watermarks
                WHERE pipeline_name = :pipeline_name
            """),
            {"pipeline_name": PIPELINE_NAME},
        ).scalar_one()

    return int(result)


def get_latest_change_id():
    with ENGINE.connect() as connection:
        result = connection.execute(
            text("""
                SELECT COALESCE(MAX(change_id), 0)
                FROM source_change_log
                WHERE entity_type = 'orders'
            """)
        ).scalar_one()

    return int(result)


def extract_events(start_id, end_id):
    query = text("""
        SELECT
            change_id,
            batch_id,
            entity_type,
            entity_id,
            operation,
            changed_at
        FROM source_change_log
        WHERE entity_type = 'orders'
          AND change_id > :start_id
          AND change_id <= :end_id
        ORDER BY change_id
    """)

    with ENGINE.connect() as connection:
        return pd.read_sql_query(
            query,
            connection,
            params={
                "start_id": start_id,
                "end_id": end_id,
            },
        )



def extract_order_snapshots(start_id, end_id):
    query = text("""
        SELECT
            o.*,
            changed.latest_change_id AS _source_change_id
        FROM orders AS o
        INNER JOIN (
            SELECT
                entity_id,
                MAX(change_id) AS latest_change_id
            FROM source_change_log
            WHERE entity_type = 'orders'
              AND change_id > :start_id
              AND change_id <= :end_id
            GROUP BY entity_id
        ) AS changed
            ON o.order_id = changed.entity_id
        ORDER BY o.order_id
    """)

    with ENGINE.connect() as connection:
        return pd.read_sql_query(
            query,
            connection,
            params={
                "start_id": start_id,
                "end_id": end_id,
            },
        )


def write_parquet_atomically(dataframe, final_path):
    """
    Write to a temporary Parquet file first.
    Rename it to the final path only after writing succeeds.

    The deterministic final filename allows a retry to
    replace the same output instead of creating duplicates.
    """
    temporary_path = final_path.with_name(
        final_path.stem + ".tmp.parquet"
    )

    try:
        dataframe.to_parquet(
            temporary_path,
            engine="pyarrow",
            index=False,
        )

        os.replace(temporary_path, final_path)

    finally:
        if temporary_path.exists():
            temporary_path.unlink()


def save_report(report):
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    with open(REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4, default=str)


def main():
    BRONZE_EVENTS_DIR.mkdir(parents=True, exist_ok=True)
    BRONZE_SNAPSHOTS_DIR.mkdir(parents=True, exist_ok=True)
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    try:
        create_watermark_table()

        last_processed_id = get_watermark()
        latest_change_id = get_latest_change_id()

        print("=" * 65)
        print("INCREMENTAL ORDERS EXTRACTION")
        print("=" * 65)

        print("Previous watermark:", last_processed_id)
        print("Latest available change ID:", latest_change_id)

        if latest_change_id <= last_processed_id:
            report = {
                "pipeline": PIPELINE_NAME,
                "status": "SUCCESS_NO_NEW_CHANGES",
                "previous_watermark": last_processed_id,
                "new_watermark": last_processed_id,
                "events_extracted": 0,
                "snapshots_extracted": 0,
                "message": "No new changes were available.",
                "executed_at_utc": datetime.now(
                    timezone.utc
                ).isoformat(),
            }

            save_report(report)

            print("\nNo new changes to extract.")
            print("Watermark remains:", last_processed_id)
            print("Report:", REPORT_PATH)
            return

        # Freeze the extraction range for this run.
        start_id = last_processed_id
        end_id = latest_change_id

        events = extract_events(start_id, end_id)
        snapshots = extract_order_snapshots(start_id, end_id)

        if events.empty:
            raise RuntimeError(
                "No events were returned for a non-empty "
                "change ID range. Watermark was not advanced."
            )

        # Deterministic names make retries safe for this range.
        batch_name = (
            f"batch_{start_id + 1:012d}_{end_id:012d}"
        )

        events_path = (
            BRONZE_EVENTS_DIR / f"{batch_name}.parquet"
        )

        snapshots_path = (
            BRONZE_SNAPSHOTS_DIR / f"{batch_name}.parquet"
        )

        print("\nExtracted events:", len(events))
        print("Extracted order snapshots:", len(snapshots))

        # Persist both datasets before advancing the watermark.
        write_parquet_atomically(events, events_path)
        write_parquet_atomically(snapshots, snapshots_path)

        # Verify the persisted files can be read.
        persisted_events = pd.read_parquet(events_path)
        persisted_snapshots = pd.read_parquet(snapshots_path)

        if len(persisted_events) != len(events):
            raise RuntimeError("Event Parquet verification failed.")

        if len(persisted_snapshots) != len(snapshots):
            raise RuntimeError("Snapshot Parquet verification failed.")

        report = {
            "pipeline": PIPELINE_NAME,
            "status": "FILES_WRITTEN_WATERMARK_PENDING",
            "previous_watermark": start_id,
            "new_watermark": end_id,
            "events_extracted": len(events),
            "snapshots_extracted": len(snapshots),
            "events_file": str(events_path.relative_to(PROJECT_ROOT)),
            "snapshots_file": str(
                snapshots_path.relative_to(PROJECT_ROOT)
            ),
            "executed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
        }

        save_report(report)

        # Advance only if the watermark has not changed
        # since this run read it.
        with ENGINE.begin() as connection:
            result = connection.execute(
                text("""
                    UPDATE pipeline_watermarks
                    SET last_change_id = :new_id,
                        updated_at = UTC_TIMESTAMP(6)
                    WHERE pipeline_name = :pipeline_name
                      AND last_change_id = :old_id
                """),
                {
                    "new_id": end_id,
                    "old_id": start_id,
                    "pipeline_name": PIPELINE_NAME,
                },
            )

            if result.rowcount != 1:
                raise RuntimeError(
                    "Watermark changed unexpectedly. "
                    "Do not assume this run completed."
                )

        report["status"] = "SUCCESS"
        save_report(report)

        print("\n" + "=" * 65)
        print("INCREMENTAL EXTRACTION COMPLETED")
        print("=" * 65)

        print("Events extracted:", len(events))
        print("Snapshots extracted:", len(snapshots))
        print("Previous watermark:", start_id)
        print("New watermark:", end_id)
        print("Events file:", events_path)
        print("Snapshots file:", snapshots_path)
        print("Report:", REPORT_PATH)

    finally:
        ENGINE.dispose()


if __name__ == "__main__":
    main()
