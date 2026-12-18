
from pathlib import Path
from datetime import datetime, timezone
import json

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.warehouse.mysql_connection import get_mysql_engine


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze" / "orders" / "baseline"
REPORT_DIR = PROJECT_ROOT / "docs"

CHUNK_SIZE = 10000


def main():
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    engine = get_mysql_engine("olist_source")

    final_path = BRONZE_DIR / "orders_baseline.parquet"
    temporary_path = BRONZE_DIR / "orders_baseline.tmp.parquet"

    print("=" * 65)
    print("INITIAL ORDERS BASELINE EXTRACTION")
    print("=" * 65)

    try:
        with engine.connect() as connection:
            total_rows = int(
                pd.read_sql_query(
                    "SELECT COUNT(*) AS total FROM orders",
                    connection,
                ).iloc[0]["total"]
            )

        if total_rows == 0:
            raise RuntimeError("Source orders table is empty.")

        print("Expected source records:", total_rows)

        extracted_rows = 0
        writer = None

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

                print("Extracted records:", extracted_rows)

        finally:
            if writer is not None:
                writer.close()

        if writer is None:
            raise RuntimeError("No records were extracted.")

        if extracted_rows != total_rows:
            raise RuntimeError(
                f"Row count mismatch: expected {total_rows}, "
                f"extracted {extracted_rows}"
            )

        persisted_rows = pq.ParquetFile(
            temporary_path
        ).metadata.num_rows

        if persisted_rows != total_rows:
            raise RuntimeError("Baseline Parquet verification failed.")

        temporary_path.replace(final_path)

        report = {
            "dataset": "orders",
            "source_database": "olist_source",
            "source_table": "orders",
            "records_extracted": extracted_rows,
            "records_verified": persisted_rows,
            "chunk_size": CHUNK_SIZE,
            "output_file": str(
                final_path.relative_to(PROJECT_ROOT)
            ),
            "processed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "status": "SUCCESS",
        }

        report_path = REPORT_DIR / "baseline_extraction_report.json"

        with open(report_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        print("\n" + "=" * 65)
        print("BASELINE EXTRACTION SUCCESSFUL")
        print("=" * 65)
        print("Extracted:", extracted_rows)
        print("Verified:", persisted_rows)
        print("Parquet:", final_path)
        print("Report:", report_path)

    finally:
        if temporary_path.exists():
            temporary_path.unlink()

        engine.dispose()


if __name__ == "__main__":
    main()
