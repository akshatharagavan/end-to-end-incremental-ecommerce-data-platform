
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from src.quality.validate_silver_orders import validate_silver_dataframe
from src.warehouse.mysql_connection import get_mysql_engine


PROJECT_ROOT = Path(__file__).resolve().parents[1]

SILVER_PATH = PROJECT_ROOT / "data" / "silver" / "orders" / "current"
REPORT_DIR = PROJECT_ROOT / "docs" / "quality_reports"


def main():
    print("=" * 65)
    print("PHASE 7 - AUTOMATED SILVER DATA QUALITY VALIDATION")
    print("=" * 65)

    if not SILVER_PATH.exists():
        raise FileNotFoundError(
            f"Silver dataset not found: {SILVER_PATH}"
        )

    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    print("\n1. Reading Silver orders dataset...")
    silver_df = pd.read_parquet(SILVER_PATH)

    print("Silver records:", len(silver_df))
    print("Silver columns:", len(silver_df.columns))

    print("\n2. Reading MySQL reference data...")
    engine = get_mysql_engine("olist_source")

    try:
        with engine.connect() as connection:
            source_count = connection.execute(
                text("SELECT COUNT(*) FROM orders")
            ).scalar_one()

            customer_df = pd.read_sql_query(
                text("SELECT customer_id FROM customers"),
                connection,
            )
    finally:
        engine.dispose()

    customer_ids = set(
        customer_df["customer_id"].dropna().astype(str)
    )

    print("MySQL source orders:", source_count)
    print("MySQL customer IDs:", len(customer_ids))

    print("\n3. Running quality validations...")

    report = validate_silver_dataframe(
        df=silver_df,
        customer_ids=customer_ids,
        expected_row_count=int(source_count),
        include_gx=True,
    )

    print("\n" + "=" * 65)
    print("QUALITY CHECK RESULTS")
    print("=" * 65)

    for check in report["checks"]:
        status = "PASS" if check["passed"] else "FAIL"

        print(f"[{status}] {check['check']}")
        print(f"       Actual: {check['actual']}")
        print(f"       Expected: {check['expected']}")

        if check["details"]:
            print(f"       Details: {check['details']}")

    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%d_%H%M%S"
    )

    timestamped_report = (
        REPORT_DIR /
        f"silver_orders_quality_{timestamp}.json"
    )

    latest_report = (
        REPORT_DIR /
        "silver_orders_quality_latest.json"
    )

    report["source_order_count"] = int(source_count)
    report["source_customer_count"] = len(customer_ids)

    for report_path in [timestamped_report, latest_report]:
        report_path.write_text(
            json.dumps(report, indent=2, default=str),
            encoding="utf-8",
        )

    print("\n" + "=" * 65)
    print("FINAL QUALITY SUMMARY")
    print("=" * 65)

    print("Total records:", report["total_records"])
    print("Total checks:", report["total_checks"])
    print("Passed:", report["passed_checks"])
    print("Failed:", report["failed_checks"])
    print("Overall success:", report["success"])
    print("Timestamped report:", timestamped_report)
    print("Latest report:", latest_report)

    if not report["success"]:
        raise SystemExit(
            "DATA QUALITY VALIDATION FAILED. "
            "Inspect the JSON report before proceeding."
        )

    print("\nALL DATA QUALITY CHECKS PASSED.")


if __name__ == "__main__":
    main()
