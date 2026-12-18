
"""
Phase 13.1: Pandas vs PySpark benchmark.

Both engines:
1. Read the same Silver Parquet dataset.
2. Group orders by order_status.
3. Count orders per status.
4. Compare results for correctness.

Measures dataset read + aggregation time.
Spark session startup is measured separately.
"""

from pathlib import Path
from time import perf_counter
import json
import statistics
import sys

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

INPUT_PATH = ROOT / "data" / "silver" / "orders" / "current"

OUTPUT_DIR = ROOT / "benchmarks" / "processing"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

RESULTS_FILE = OUTPUT_DIR / "pandas_vs_spark.csv"
SUMMARY_FILE = OUTPUT_DIR / "pandas_vs_spark_summary.json"

REPEATS = 3
NULL_LABEL = "__NULL_STATUS__"


def benchmark_pandas():
    start = perf_counter()

    df = pd.read_parquet(INPUT_PATH)

    if "order_status" not in df.columns:
        raise ValueError(
            f"order_status column not found. "
            f"Available columns: {list(df.columns)}"
        )

    grouped = (
        df["order_status"]
        .astype("string")
        .fillna(NULL_LABEL)
        .value_counts(sort=False)
    )

    result = {
        str(status): int(count)
        for status, count in grouped.items()
    }

    elapsed = perf_counter() - start

    return len(df), result, elapsed


def benchmark_spark(spark):
    start = perf_counter()

    df = spark.read.parquet(str(INPUT_PATH))

    if "order_status" not in df.columns:
        raise ValueError(
            f"order_status column not found. "
            f"Available columns: {df.columns}"
        )

    grouped = (
        df.withColumn(
            "_benchmark_status",
            F.coalesce(
                F.col("order_status").cast("string"),
                F.lit(NULL_LABEL)
            )
        )
        .groupBy("_benchmark_status")
        .agg(F.count("*").alias("order_count"))
        .collect()
    )

    result = {
        str(row["_benchmark_status"]): int(row["order_count"])
        for row in grouped
    }

    total_rows = sum(result.values())
    elapsed = perf_counter() - start

    return total_rows, result, elapsed


def main():
    print("=" * 65)
    print("PHASE 13.1 - PANDAS VS PYSPARK BENCHMARK")
    print("=" * 65)

    print(f"Input: {INPUT_PATH}")
    print(f"Repeats: {REPEATS}")

    if not INPUT_PATH.exists():
        raise FileNotFoundError(
            f"Silver dataset not found: {INPUT_PATH}"
        )

    if not list(INPUT_PATH.rglob("*.parquet")):
        raise FileNotFoundError(
            f"No Parquet files found inside: {INPUT_PATH}"
        )

    print("\nStarting Spark session...")

    spark_start = perf_counter()

    spark = (
        SparkSession.builder
        .appName("PandasVsSparkBenchmark")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    spark_startup_seconds = perf_counter() - spark_start

    print(
        f"Spark startup time: "
        f"{spark_startup_seconds:.3f} seconds"
    )

    records = []
    pandas_reference = None
    spark_reference = None

    try:
        for run in range(1, REPEATS + 1):
            print(f"\nRUN {run}/{REPEATS}")

            # Alternate execution order to reduce ordering bias.
            if run % 2 == 1:
                engines = ["Pandas", "PySpark"]
            else:
                engines = ["PySpark", "Pandas"]

            for engine in engines:
                if engine == "Pandas":
                    row_count, result, elapsed = benchmark_pandas()
                    pandas_reference = result
                else:
                    row_count, result, elapsed = benchmark_spark(spark)
                    spark_reference = result

                records.append({
                    "run": run,
                    "engine": engine,
                    "input_rows": row_count,
                    "output_groups": len(result),
                    "execution_seconds": round(elapsed, 6)
                })

                print(
                    f"{engine}: "
                    f"{row_count:,} rows | "
                    f"{len(result)} groups | "
                    f"{elapsed:.3f} seconds"
                )

        if pandas_reference != spark_reference:
            raise AssertionError(
                "Pandas and PySpark aggregation results differ!"
            )

        if not records:
            raise RuntimeError("No benchmark records were generated.")

        results_df = pd.DataFrame(records)
        results_df.to_csv(RESULTS_FILE, index=False)

        summary = {}

        for engine in ["Pandas", "PySpark"]:
            timings = results_df.loc[
                results_df["engine"] == engine,
                "execution_seconds"
            ].tolist()

            summary[engine] = {
                "median_seconds": round(
                    statistics.median(timings), 6
                ),
                "minimum_seconds": round(min(timings), 6),
                "maximum_seconds": round(max(timings), 6)
            }

        pandas_median = summary["Pandas"]["median_seconds"]
        spark_median = summary["PySpark"]["median_seconds"]

        summary["benchmark_metadata"] = {
            "input_path": str(INPUT_PATH),
            "repeats": REPEATS,
            "input_rows": records[0]["input_rows"],
            "output_groups": records[0]["output_groups"],
            "spark_startup_seconds": round(
                spark_startup_seconds, 6
            ),
            "correctness_check": "PASS",
            "python_version": sys.version.split()[0],
            "pandas_version": pd.__version__,
            "spark_version": spark.version
        }

        if pandas_median > 0:
            summary["comparison"] = {
                "faster_engine": (
                    "Pandas" if pandas_median < spark_median
                    else "PySpark"
                ),
                "pandas_to_spark_time_ratio": round(
                    spark_median / pandas_median, 3
                )
            }

        with open(SUMMARY_FILE, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=4)

        print("\n" + "=" * 65)
        print("BENCHMARK SUMMARY")
        print("=" * 65)

        print(json.dumps(summary, indent=4))

        print("\nCorrectness: PASS")
        print(f"CSV: {RESULTS_FILE}")
        print(f"Summary: {SUMMARY_FILE}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
