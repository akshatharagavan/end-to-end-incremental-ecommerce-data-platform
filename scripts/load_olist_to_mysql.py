
from pathlib import Path
import json
import pandas as pd

from sqlalchemy import text

from src.warehouse.mysql_connection import get_mysql_engine


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data" / "source" / "olist"
DOCS_DIR = PROJECT_ROOT / "docs"

PROFILE_FILE = DOCS_DIR / "olist_profile.json"
REPORT_FILE = DOCS_DIR / "mysql_source_load_report.csv"

READ_CHUNK_SIZE = 10_000
INSERT_CHUNK_SIZE = 1_000

# Original CSV filename -> MySQL table name
TABLE_MAPPING = {
    "olist_orders_dataset.csv": "orders",
    "olist_customers_dataset.csv": "customers",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv": "product_category_translation",
}


def load_expected_counts():
    with open(PROFILE_FILE, "r", encoding="utf-8") as file:
        profiles = json.load(file)

    return {
        item["file_name"]: item["row_count"]
        for item in profiles
    }


def recreate_table(engine, table_name):
    # These table names come from our fixed mapping above.
    with engine.begin() as connection:
        connection.execute(
            text(f"DROP TABLE IF EXISTS `{table_name}`")
        )


def load_csv(engine, file_name, table_name):
    file_path = DATA_DIR / file_name

    if not file_path.exists():
        raise FileNotFoundError(file_path)

    print(f"\nLoading {file_name} into {table_name}...")

    # Recreate the table so rerunning this full-load script
    # does not append duplicate records.
    recreate_table(engine, table_name)

    total_loaded = 0
    first_chunk = True

    for chunk in pd.read_csv(
        file_path,
        chunksize=READ_CHUNK_SIZE,
        dtype=str,
        encoding="utf-8",
        keep_default_na=False,
    ):
        chunk.to_sql(
            name=table_name,
            con=engine,
            if_exists="append",
            index=False,
            chunksize=INSERT_CHUNK_SIZE,
            method="multi",
        )

        total_loaded += len(chunk)
        first_chunk = False

        print(f"  Loaded: {total_loaded:,} rows", end="\r")

    if first_chunk:
        raise ValueError(f"No records found in {file_name}")

    with engine.connect() as connection:
        actual_count = connection.execute(
            text(f"SELECT COUNT(*) FROM `{table_name}`")
        ).scalar_one()

    print(f"\n  Completed: {actual_count:,} rows")

    return actual_count


def main():
    print("=" * 65)
    print("OLIST CSV TO MYSQL INGESTION")
    print("=" * 65)

    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    expected_counts = load_expected_counts()
    engine = get_mysql_engine("olist_source")

    results = []

    try:
        for file_name, table_name in TABLE_MAPPING.items():
            actual_count = load_csv(
                engine,
                file_name,
                table_name,
            )

            expected_count = expected_counts[file_name]

            results.append({
                "file_name": file_name,
                "table_name": table_name,
                "expected_rows": expected_count,
                "loaded_rows": actual_count,
                "status": (
                    "PASS"
                    if expected_count == actual_count
                    else "FAIL"
                ),
            })

        report = pd.DataFrame(results)
        report.to_csv(REPORT_FILE, index=False)

        print("\n" + "=" * 65)
        print("MYSQL INGESTION SUMMARY")
        print("=" * 65)

        print(report.to_string(index=False))

        passed = (report["status"] == "PASS").all()

        print("\nReport saved:", REPORT_FILE)

        if not passed:
            raise RuntimeError(
                "Some MySQL row counts do not match the source profile."
            )

        print("\nALL NINE TABLES LOADED AND VERIFIED SUCCESSFULLY!")

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
