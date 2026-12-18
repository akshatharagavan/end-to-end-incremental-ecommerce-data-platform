
from datetime import datetime, timezone
from pathlib import Path
import json
import time

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import text

from src.warehouse.mysql_connection import get_mysql_engine


PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROCESSING_DIR = PROJECT_ROOT / "benchmarks" / "processing"
INCREMENTAL_REPORT = (
    PROJECT_ROOT / "docs" / "incremental_extraction_report.json"
)

OUTPUT_DIR = PROCESSING_DIR / "phase13_2_runs"
CSV_PATH = PROCESSING_DIR / "full_vs_incremental.csv"
SUMMARY_PATH = PROCESSING_DIR / "full_vs_incremental_summary.json"

CHUNK_SIZE = 10000
REPEATS = 3


def load_incremental_range():
    with open(INCREMENTAL_REPORT, "r", encoding="utf-8") as file:
        report = json.load(file)

    if report.get("status") != "SUCCESS":
        raise RuntimeError("The existing incremental report is not SUCCESS.")

    start_id = int(report["previous_watermark"])
    end_id = int(report["new_watermark"])

    if end_id <= start_id:
        raise RuntimeError("Invalid incremental change ID range.")

    return start_id, end_id


def run_full_extraction(engine, run_number):
    output_path = OUTPUT_DIR / f"full_run_{run_number}.parquet"
    temporary_path = OUTPUT_DIR / f"full_run_{run_number}.tmp.parquet"

    start = time.perf_counter()

    try:
        with engine.connect() as connection:
            expected_rows = int(
                pd.read_sql_query(
                    "SELECT COUNT(*) AS total FROM orders",
                    connection,
                ).iloc[0]["total"]
            )

        writer = None
        extracted_rows = 0

        try:
            for chunk in pd.read_sql_query(
                "SELECT * FROM orders ORDER BY order_id",
                engine,
                chunksize=CHUNK_SIZE,
            ):
                table = pa.Table.from_pandas(
                    chunk,
                    preserve_index=False,
                )

                if writer is None:
                    writer = pq.ParquetWriter(
                        temporary_path,
                        table.schema,
                        compression="snappy",
                    )

                writer.write_table(table)
                extracted_rows += len(chunk)

        finally:
            if writer is not None:
                writer.close()

        if writer is None:
            raise RuntimeError("Full extraction returned no rows.")

        if extracted_rows != expected_rows:
            raise RuntimeError(
                f"Full extraction mismatch: expected {expected_rows}, "
                f"got {extracted_rows}"
            )

        verified_rows = pq.ParquetFile(
            temporary_path
        ).metadata.num_rows

        if verified_rows != expected_rows:
            raise RuntimeError("Full Parquet verification failed.")

        temporary_path.replace(output_path)

        elapsed = time.perf_counter() - start

        return {
            "method": "Full",
            "run": run_number,
            "rows_read": extracted_rows,
            "events_read": 0,
            "output_files": 1,
            "output_bytes": output_path.stat().st_size,
            "elapsed_seconds": round(elapsed, 6),
            "correctness": "PASS",
        }

    finally:
        if temporary_path.exists():
            temporary_path.unlink()


def run_incremental_extraction(engine, start_id, end_id, run_number):
    events_path = OUTPUT_DIR / f"incremental_events_{run_number}.parquet"
    snapshots_path = OUTPUT_DIR / f"incremental_snapshots_{run_number}.parquet"

    events_query = text("""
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

    snapshots_query = text("""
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

    params = {"start_id": start_id, "end_id": end_id}

    start = time.perf_counter()

    with engine.connect() as connection:
        events = pd.read_sql_query(
            events_query, connection, params=params
        )

    with engine.connect() as connection:
        snapshots = pd.read_sql_query(
            snapshots_query, connection, params=params
        )

    if events.empty:
        raise RuntimeError("Incremental extraction returned no events.")

    if snapshots.empty:
        raise RuntimeError("Incremental extraction returned no snapshots.")

    events.to_parquet(events_path, engine="pyarrow", index=False)
    snapshots.to_parquet(snapshots_path, engine="pyarrow", index=False)

    persisted_events = pd.read_parquet(events_path)
    persisted_snapshots = pd.read_parquet(snapshots_path)

    if len(persisted_events) != len(events):
        raise RuntimeError("Incremental event verification failed.")

    if len(persisted_snapshots) != len(snapshots):
        raise RuntimeError("Incremental snapshot verification failed.")

    if not persisted_events["change_id"].is_monotonic_increasing:
        raise RuntimeError("Incremental event ordering verification failed.")

    elapsed = time.perf_counter() - start

    return {
        "method": "Incremental",
        "run": run_number,
        "rows_read": len(snapshots),
        "events_read": len(events),
        "output_files": 2,
        "output_bytes": (
            events_path.stat().st_size + snapshots_path.stat().st_size
        ),
        "elapsed_seconds": round(elapsed, 6),
        "correctness": "PASS",
    }


def main():
    PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    start_id, end_id = load_incremental_range()
    engine = get_mysql_engine("olist_source")

    results = []

    print("=" * 68)
    print("PHASE 13.2 - FULL VS INCREMENTAL EXTRACTION BENCHMARK")
    print("=" * 68)
    print(f"Incremental change ID range: {start_id} to {end_id}")
    print(f"Repeats: {REPEATS}")
    print("Read-only source benchmark. Production watermark will not change.")

    try:
        for run_number in range(1, REPEATS + 1):
            print(f"\nRUN {run_number}/{REPEATS}")

            full_result = run_full_extraction(engine, run_number)
            results.append(full_result)
            print(
                f"Full: {full_result['rows_read']:,} rows | "
                f"{full_result['elapsed_seconds']:.3f} seconds"
            )

            incremental_result = run_incremental_extraction(
                engine, start_id, end_id, run_number
            )
            results.append(incremental_result)
            print(
                f"Incremental: {incremental_result['events_read']:,} events, "
                f"{incremental_result['rows_read']:,} snapshots | "
                f"{incremental_result['elapsed_seconds']:.3f} seconds"
            )

        dataframe = pd.DataFrame(results)
        dataframe.to_csv(CSV_PATH, index=False)

        full_times = dataframe.loc[
            dataframe["method"] == "Full", "elapsed_seconds"
        ]
        incremental_times = dataframe.loc[
            dataframe["method"] == "Incremental", "elapsed_seconds"
        ]

        full_median = float(full_times.median())
        incremental_median = float(incremental_times.median())

        full_rows = int(
            dataframe.loc[dataframe["method"] == "Full", "rows_read"].median()
        )
        incremental_rows = int(
            dataframe.loc[
                dataframe["method"] == "Incremental", "rows_read"
            ].median()
        )

        summary = {
            "benchmark": "Full vs Incremental Extraction",
            "source_database": "olist_source",
            "source_table": "orders",
            "repeats": REPEATS,
            "incremental_change_id_range": {
                "start_exclusive": start_id,
                "end_inclusive": end_id,
            },
            "full_extraction": {
                "median_seconds": round(full_median, 6),
                "median_rows_read": full_rows,
            },
            "incremental_extraction": {
                "median_seconds": round(incremental_median, 6),
                "median_snapshots_read": incremental_rows,
                "events_read": int(
                    dataframe.loc[
                        dataframe["method"] == "Incremental",
                        "events_read",
                    ].median()
                ),
            },
            "comparison": {
                "row_reduction_percent": round(
                    (1 - incremental_rows / full_rows) * 100, 4
                ),
                "full_to_incremental_time_ratio": round(
                    full_median / incremental_median, 4
                ) if incremental_median else None,
                "faster_method": (
                    "Incremental"
                    if incremental_median < full_median
                    else "Full"
                ),
            },
            "correctness_check": (
                "PASS"
                if all(dataframe["correctness"] == "PASS")
                else "FAIL"
            ),
            "watermark_modified": False,
            "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        }

        with open(SUMMARY_PATH, "w", encoding="utf-8") as file:
            json.dump(summary, file, indent=4)

        print("\n" + "=" * 68)
        print("BENCHMARK SUMMARY")
        print("=" * 68)
        print(json.dumps(summary, indent=4))
        print("\nCSV:", CSV_PATH)
        print("Summary:", SUMMARY_PATH)

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()



