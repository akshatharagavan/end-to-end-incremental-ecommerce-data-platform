
from pathlib import Path
from datetime import datetime, timezone
import csv
import json
import time
import traceback

from sqlalchemy import text

from src.warehouse.mysql_connection import get_mysql_engine

from src.warehouse.build_warehouse import (
    read_source_tables,
    clear_fact_tables,
    load_customer_dimension,
    load_product_dimension,
    load_seller_dimension,
    load_date_dimension,
    build_order_fact,
    build_order_item_fact,
    verify_warehouse,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

OUTPUT_DIR = PROJECT_ROOT / "benchmarks" / "warehouse"

PRODUCTION_DB = "olist_warehouse"
BENCHMARK_DB = "olist_warehouse_benchmark"

TABLES = [
    "dim_customer",
    "dim_product",
    "dim_seller",
    "dim_date",
    "fact_orders",
    "fact_order_items",
]


def timed_stage(name, function, results):
    print("\n" + "=" * 65)
    print("STAGE:", name)
    print("=" * 65)

    start = time.perf_counter()

    result = function()

    elapsed = time.perf_counter() - start

    results.append({
        "stage": name,
        "elapsed_seconds": round(elapsed, 6),
    })

    print(f"\n{name} completed in {elapsed:.3f} seconds")

    return result


def get_table_counts(engine):
    counts = {}

    with engine.connect() as connection:
        for table in TABLES:
            counts[table] = connection.execute(
                text(f"SELECT COUNT(*) FROM `{table}`")
            ).scalar_one()

    return counts


def create_isolated_database(production_engine):
    """
    Create a new benchmark database and clone the
    production table structures.

    Existing benchmark databases are never overwritten.
    """

    print("\nCreating isolated benchmark database...")

    with production_engine.begin() as connection:

        existing = connection.execute(
            text("""
                SELECT SCHEMA_NAME
                FROM INFORMATION_SCHEMA.SCHEMATA
                WHERE SCHEMA_NAME = :schema_name
            """),
            {"schema_name": BENCHMARK_DB},
        ).scalar_one_or_none()

        if existing is not None:
            raise RuntimeError(
                f"{BENCHMARK_DB} already exists. "
                "Inspect it manually before running again. "
                "This script will not overwrite it."
            )

        connection.execute(
            text(f"CREATE DATABASE `{BENCHMARK_DB}`")
        )

        for table in TABLES:
            connection.execute(
                text(
                    f"CREATE TABLE `{BENCHMARK_DB}`.`{table}` "
                    f"LIKE `{PRODUCTION_DB}`.`{table}`"
                )
            )

    print("Created benchmark database and six table structures.")


def main():

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    print("=" * 70)
    print("PHASE 13.4 - WAREHOUSE LOADING PERFORMANCE")
    print("=" * 70)

    source_engine = get_mysql_engine("olist_source")
    production_engine = get_mysql_engine(PRODUCTION_DB)

    benchmark_engine = None
    benchmark_created = False

    timings = []
    report = None

    try:

        # --------------------------------------------------
        # 1. CAPTURE PRODUCTION COUNTS BEFORE BENCHMARK
        # --------------------------------------------------

        print("\nCapturing production warehouse counts...")

        production_before = get_table_counts(
            production_engine
        )

        print(production_before)

        # --------------------------------------------------
        # 2. CREATE ISOLATED BENCHMARK DATABASE
        # --------------------------------------------------

        create_isolated_database(production_engine)

        benchmark_created = True

        benchmark_engine = get_mysql_engine(BENCHMARK_DB)

        # --------------------------------------------------
        # 3. READ SOURCE TABLES
        # --------------------------------------------------

        data = timed_stage(
            "Source extraction",
            lambda: read_source_tables(source_engine),
            timings,
        )

        source_counts = {
            name: len(frame)
            for name, frame in data.items()
        }

        # --------------------------------------------------
        # 4. CLEAR EMPTY BENCHMARK FACT TABLES
        # --------------------------------------------------

        timed_stage(
            "Initial fact table preparation",
            lambda: clear_fact_tables(benchmark_engine),
            timings,
        )

        # --------------------------------------------------
        # 5. CUSTOMER DIMENSION - SCD TYPE 2
        # --------------------------------------------------

        customer_mapping = timed_stage(
            "Customer dimension SCD Type 2",
            lambda: load_customer_dimension(
                benchmark_engine,
                data["customers"],
            ),
            timings,
        )

        # --------------------------------------------------
        # 6. PRODUCT DIMENSION - SCD TYPE 1
        # --------------------------------------------------

        product_mapping = timed_stage(
            "Product dimension SCD Type 1",
            lambda: load_product_dimension(
                benchmark_engine,
                data["products"],
                data["product_category_translation"],
            ),
            timings,
        )

        # --------------------------------------------------
        # 7. SELLER DIMENSION - SCD TYPE 1
        # --------------------------------------------------

        seller_mapping = timed_stage(
            "Seller dimension SCD Type 1",
            lambda: load_seller_dimension(
                benchmark_engine,
                data["sellers"],
            ),
            timings,
        )

        # --------------------------------------------------
        # 8. DATE DIMENSION
        # --------------------------------------------------

        timed_stage(
            "Date dimension",
            lambda: load_date_dimension(
                benchmark_engine,
                data["orders"],
                data["order_items"],
            ),
            timings,
        )

        # --------------------------------------------------
        # 9. ORDERS FACT
        # --------------------------------------------------

        order_mapping = timed_stage(
            "Orders fact",
            lambda: build_order_fact(
                data["orders"],
                customer_mapping,
                benchmark_engine,
            ),
            timings,
        )

        # --------------------------------------------------
        # 10. ORDER ITEMS FACT
        # --------------------------------------------------

        timed_stage(
            "Order items fact",
            lambda: build_order_item_fact(
                data["order_items"],
                order_mapping,
                product_mapping,
                seller_mapping,
                benchmark_engine,
            ),
            timings,
        )

        # --------------------------------------------------
        # 11. VERIFY BENCHMARK WAREHOUSE
        # --------------------------------------------------

        checks = timed_stage(
            "Warehouse verification",
            lambda: verify_warehouse(benchmark_engine),
            timings,
        )

        benchmark_counts = get_table_counts(
            benchmark_engine
        )

        # --------------------------------------------------
        # 12. CORRECTNESS CHECKS
        # --------------------------------------------------

        expected_counts = {
            "dim_customer": len(data["customers"]),
            "dim_product": len(data["products"]),
            "dim_seller": len(data["sellers"]),
            "fact_orders": len(data["orders"]),
            "fact_order_items": len(data["order_items"]),
        }

        failures = []

        for table, expected in expected_counts.items():

            actual = benchmark_counts[table]

            if actual != expected:
                failures.append(
                    f"{table}: expected {expected}, got {actual}"
                )

        for key, value in checks.items():

            if (
                key.startswith("duplicate_")
                or key.startswith("unmatched_")
            ) and value != 0:
                failures.append(
                    f"{key}: expected 0, got {value}"
                )

        if failures:
            raise RuntimeError(
                "Benchmark warehouse verification failed: "
                + "; ".join(failures)
            )

        # --------------------------------------------------
        # 13. CAPTURE PRODUCTION COUNTS AFTER BENCHMARK
        # --------------------------------------------------

        production_after = get_table_counts(
            production_engine
        )

        production_unchanged = (
            production_before == production_after
        )

        if not production_unchanged:
            raise RuntimeError(
                "Production warehouse counts changed "
                "during the benchmark."
            )

        # --------------------------------------------------
        # 14. BUILD REPORT
        # --------------------------------------------------

        total_seconds = sum(
            row["elapsed_seconds"]
            for row in timings
        )

        report = {
            "benchmark": "Warehouse Loading Performance",
            "executed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "status": "SUCCESS",
            "source_database": "olist_source",
            "production_database": PRODUCTION_DB,
            "benchmark_database": BENCHMARK_DB,
            "benchmark_method": (
                "One full isolated warehouse load using "
                "actual project loading functions."
            ),
            "repetitions": 1,
            "foreign_key_constraints_copied": False,
            "source_row_counts": source_counts,
            "production_counts_before": production_before,
            "production_counts_after": production_after,
            "production_unchanged": production_unchanged,
            "benchmark_warehouse_counts": benchmark_counts,
            "integrity_checks": checks,
            "stage_timings": timings,
            "total_measured_stage_seconds": round(
                total_seconds,
                6,
            ),
            "correctness": "PASS",
        }

        json_path = (
            OUTPUT_DIR / "warehouse_loading_summary.json"
        )

        with open(
            json_path,
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(report, file, indent=4)

        csv_path = (
            OUTPUT_DIR / "warehouse_loading_timings.csv"
        )

        with open(
            csv_path,
            "w",
            newline="",
            encoding="utf-8",
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=[
                    "stage",
                    "elapsed_seconds",
                ],
            )

            writer.writeheader()
            writer.writerows(timings)

        print("\n" + "=" * 70)
        print("WAREHOUSE LOADING BENCHMARK RESULTS")
        print("=" * 70)

        for row in timings:
            print(
                f"{row['stage']}: "
                f"{row['elapsed_seconds']:.3f} seconds"
            )

        print(
            f"\nTotal measured stage time: "
            f"{total_seconds:.3f} seconds"
        )

        print("Correctness: PASS")
        print("Production warehouse unchanged: YES")
        print("JSON:", json_path)
        print("CSV:", csv_path)

    except Exception:
        print("\nBENCHMARK FAILED")
        traceback.print_exc()
        raise

    finally:

        if benchmark_engine is not None:
            benchmark_engine.dispose()

        # Remove only the isolated database created by this run.
        if benchmark_created:
            print("\nRemoving isolated benchmark database...")

            with production_engine.begin() as connection:
                connection.execute(
                    text(f"DROP DATABASE `{BENCHMARK_DB}`")
                )

            print("Benchmark database removed.")

        source_engine.dispose()
        production_engine.dispose()

    print("\nPHASE 13.4 BENCHMARK COMPLETED.")


if __name__ == "__main__":
    main()
