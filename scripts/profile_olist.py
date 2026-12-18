
from pathlib import Path
import json
import pandas as pd

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data" / "source" / "olist"
DOCS_DIR = PROJECT_ROOT / "docs"

DOCS_DIR.mkdir(parents=True, exist_ok=True)

# Expected Olist files
EXPECTED_FILES = [
    "olist_orders_dataset.csv",
    "olist_customers_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "product_category_name_translation.csv",
]

CHUNK_SIZE = 100_000


def profile_csv(file_path):
    """Profile a CSV without loading the entire file into memory."""

    total_rows = 0
    missing_counts = {}
    columns = []

    for chunk in pd.read_csv(
        file_path,
        chunksize=CHUNK_SIZE,
        dtype=str,
        encoding="utf-8"
    ):
        if not columns:
            columns = list(chunk.columns)
            missing_counts = {column: 0 for column in columns}

        total_rows += len(chunk)

        for column in columns:
            missing_counts[column] += int(chunk[column].isna().sum())

    return {
        "file_name": file_path.name,
        "row_count": total_rows,
        "column_count": len(columns),
        "columns": columns,
        "missing_values": missing_counts,
        "total_missing_values": sum(missing_counts.values())
    }


def main():
    print("=" * 65)
    print("OLIST DATASET PROFILING")
    print("=" * 65)

    if not DATA_DIR.exists():
        raise FileNotFoundError(
            f"Dataset directory not found: {DATA_DIR}"
        )

    results = []

    for file_name in EXPECTED_FILES:
        file_path = DATA_DIR / file_name

        if not file_path.exists():
            raise FileNotFoundError(
                f"Missing expected dataset file: {file_name}"
            )

        print(f"\nProfiling: {file_name}")

        result = profile_csv(file_path)
        results.append(result)

        print(f"Rows: {result['row_count']:,}")
        print(f"Columns: {result['column_count']}")
        print(
            f"Missing values: "
            f"{result['total_missing_values']:,}"
        )

    # Save detailed report
    json_path = DOCS_DIR / "olist_profile.json"

    with open(json_path, "w", encoding="utf-8") as file:
        json.dump(results, file, indent=4)

    # Save summary report
    summary = [
        {
            "file_name": result["file_name"],
            "row_count": result["row_count"],
            "column_count": result["column_count"],
            "total_missing_values": result["total_missing_values"]
        }
        for result in results
    ]

    csv_path = DOCS_DIR / "olist_profile.csv"
    pd.DataFrame(summary).to_csv(csv_path, index=False)

    print("\n" + "=" * 65)
    print("DATASET PROFILING COMPLETED")
    print("=" * 65)

    print(f"\nDetailed report: {json_path}")
    print(f"Summary report: {csv_path}")

    print("\nTABLE SUMMARY")
    print(pd.DataFrame(summary).to_string(index=False))


if __name__ == "__main__":
    main()
