
from pathlib import Path
import csv
import json
import statistics
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.transformations.apply_incremental_orders import (
    transform_and_validate as incremental_transform,
    VALID_STATUSES,
    TIMESTAMP_COLUMNS,
)

BASELINE_PATH = (
    PROJECT_ROOT
    / "data"
    / "bronze"
    / "orders"
    / "baseline"
    / "orders_baseline.parquet"
)

INCREMENTAL_PATH = (
    PROJECT_ROOT
    / "data"
    / "bronze"
    / "orders"
    / "snapshots"
    / "batch_000000000017_000000000024.parquet"
)

CURRENT_PATH = (
    PROJECT_ROOT
    / "data"
    / "silver"
    / "orders"
    / "current"
)

OUTPUT_DIR = (
    PROJECT_ROOT
    / "benchmarks"
    / "processing"
)

RUNS = 3


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Phase13_Baseline_vs_Incremental_Benchmark")
        .master("local[1]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def baseline_transform(spark):
    """
    Reproduces the transformation and validation
    logic from build_silver_baseline.py.

    No files are written.
    """

    df = spark.read.parquet(str(BASELINE_PATH))

    input_count = df.count()

    # Normalize strings.
    for column_name, data_type in df.dtypes:
        if data_type == "string":
            df = df.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None).cast("string"),
                ).otherwise(F.trim(F.col(column_name))),
            )

    df = df.withColumn(
        "order_status",
        F.lower(F.col("order_status")),
    )

    # Parse timestamps using the baseline implementation.
    invalid_timestamp_flags = []

    for column_name in TIMESTAMP_COLUMNS:
        original_value = F.col(column_name)

        parsed_value = F.try_to_timestamp(
            original_value,
            F.lit("yyyy-MM-dd HH:mm:ss"),
        )

        flag_name = f"_invalid_{column_name}"

        df = df.withColumn(
            flag_name,
            original_value.isNotNull()
            & parsed_value.isNull(),
        )

        df = df.withColumn(
            column_name,
            parsed_value,
        )

        invalid_timestamp_flags.append(flag_name)

    # Detect duplicate order IDs.
    duplicate_window = Window.partitionBy("order_id")

    df = df.withColumn(
        "_order_id_count",
        F.count("*").over(duplicate_window),
    )

    reasons = [
        F.when(
            F.col("order_id").isNull(),
            F.lit("missing_order_id"),
        ),
        F.when(
            F.col("customer_id").isNull(),
            F.lit("missing_customer_id"),
        ),
        F.when(
            F.col("order_status").isNull(),
            F.lit("missing_order_status"),
        ),
        F.when(
            F.col("order_status").isNotNull()
            & (~F.col("order_status").isin(*VALID_STATUSES)),
            F.lit("invalid_order_status"),
        ),
        F.when(
            F.col("order_purchase_timestamp").isNull(),
            F.lit("missing_or_invalid_purchase_timestamp"),
        ),
        F.when(
            F.col("order_id").isNotNull()
            & (F.col("_order_id_count") > 1),
            F.lit("duplicate_order_id"),
        ),
    ]

    for flag_name in invalid_timestamp_flags:
        reasons.append(
            F.when(
                F.col(flag_name),
                F.lit(f"invalid_timestamp:{flag_name[9:]}"),
            )
        )

    df = (
        df.withColumn(
            "rejection_reasons",
            F.concat_ws("; ", *reasons),
        )
        .withColumn(
            "_last_change_id",
            F.lit(8).cast("long"),
        )
        .withColumn(
            "_baseline_batch",
            F.lit("INITIAL_BASELINE"),
        )
        .withColumn(
            "silver_processed_at",
            F.current_timestamp(),
        )
        .drop(
            *invalid_timestamp_flags,
            "_order_id_count",
        )
    )

    valid_df = df.filter(
        F.col("rejection_reasons") == ""
    )

    rejected_df = df.filter(
        F.col("rejection_reasons") != ""
    )

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    return {
        "input_count": input_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
    }


def benchmark_incremental_transform(spark):
    """
    Reuses the actual production incremental
    transformation and validation function.

    Does not invoke process_batch().
    """

    valid_df, rejected_df, input_count = (
        incremental_transform(
            spark,
            INCREMENTAL_PATH,
            INCREMENTAL_PATH.stem,
        )
    )

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    return {
        "input_count": input_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
        "valid_df": valid_df,
    }


def benchmark_incremental_merge(spark, incoming_df):
    """
    Reproduces the production merge calculations
    in memory.

    Deliberately excludes all writes and publishing.
    """

    current_df = spark.read.parquet(str(CURRENT_PATH))

    current_columns = current_df.columns

    incoming_columns = incoming_df.columns

    if set(current_columns) != set(incoming_columns):
        raise RuntimeError(
            "Silver schema mismatch. "
            f"Current columns: {current_columns}; "
            f"Incoming columns: {incoming_columns}"
        )

    current_schema = {
        field.name: field.dataType
        for field in current_df.schema.fields
    }

    for column_name in current_columns:
        incoming_df = incoming_df.withColumn(
            column_name,
            F.col(column_name).cast(
                current_schema[column_name]
            ),
        )

    current_count = current_df.count()
    incoming_count = incoming_df.count()

    current_tagged = current_df.withColumn(
        "_merge_priority",
        F.lit(1),
    )

    incoming_tagged = incoming_df.withColumn(
        "_merge_priority",
        F.lit(0),
    )

    combined_df = current_tagged.unionByName(
        incoming_tagged
    )

    latest_window = (
        Window.partitionBy("order_id")
        .orderBy(
            F.col("_last_change_id").desc(),
            F.col("_merge_priority").desc(),
        )
    )

    merged_df = (
        combined_df
        .withColumn(
            "_merge_row_number",
            F.row_number().over(latest_window),
        )
        .filter(
            F.col("_merge_row_number") == 1
        )
        .drop(
            "_merge_row_number",
            "_merge_priority",
        )
        .select(*current_columns)
    )

    merged_count = merged_df.count()

    duplicate_count = (
        merged_df
        .groupBy("order_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    null_id_count = (
        merged_df
        .filter(F.col("order_id").isNull())
        .count()
    )

    existing_ids = (
        current_df
        .select("order_id")
        .distinct()
    )

    insert_count = (
        incoming_df
        .join(
            existing_ids,
            on="order_id",
            how="left_anti",
        )
        .count()
    )

    update_or_replay_count = (
        incoming_count - insert_count
    )

    expected_count = current_count + insert_count

    if merged_count != expected_count:
        raise RuntimeError(
            f"Merge reconciliation failed: "
            f"expected {expected_count}, got {merged_count}"
        )

    if duplicate_count != 0 or null_id_count != 0:
        raise RuntimeError(
            "Merge uniqueness validation failed."
        )

    return {
        "current_count": current_count,
        "incoming_count": incoming_count,
        "insert_count": insert_count,
        "update_or_replay_count": update_or_replay_count,
        "merged_count": merged_count,
        "duplicate_count": duplicate_count,
        "null_id_count": null_id_count,
    }


def main():
    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    required_paths = [
        BASELINE_PATH,
        INCREMENTAL_PATH,
        CURRENT_PATH,
    ]

    for path in required_paths:
        if not path.exists():
            raise FileNotFoundError(
                f"Required benchmark input missing: {path}"
            )

    print("=" * 70)
    print("PHASE 13.3: BASELINE VS INCREMENTAL BENCHMARK")
    print("=" * 70)

    startup_start = time.perf_counter()

    spark = create_spark_session()

    startup_seconds = (
        time.perf_counter() - startup_start
    )

    print(
        f"\nSpark startup: {startup_seconds:.3f} seconds"
    )

    benchmark_rows = []
    correctness = True

    try:
        for run_number in range(1, RUNS + 1):

            print(
                f"\n========== RUN {run_number}/{RUNS} =========="
            )

            # ----------------------------------------
            # 1. Full baseline transformation
            # ----------------------------------------

            start = time.perf_counter()

            baseline_result = baseline_transform(spark)

            elapsed = time.perf_counter() - start

            baseline_pass = (
                baseline_result["input_count"] == 99446
                and baseline_result["valid_count"] == 99446
                and baseline_result["rejected_count"] == 0
            )

            benchmark_rows.append({
                "run": run_number,
                "stage": "Baseline transformation",
                "input_rows": baseline_result["input_count"],
                "valid_rows": baseline_result["valid_count"],
                "rejected_rows": baseline_result["rejected_count"],
                "elapsed_seconds": round(elapsed, 6),
                "correctness": "PASS" if baseline_pass else "FAIL",
            })

            correctness = correctness and baseline_pass

            print(
                f"Baseline: {elapsed:.3f}s | "
                f"Input={baseline_result['input_count']} | "
                f"Valid={baseline_result['valid_count']} | "
                f"Rejected={baseline_result['rejected_count']}"
            )

            # ----------------------------------------
            # 2. Incremental transformation
            # ----------------------------------------

            start = time.perf_counter()

            incremental_result = (
                benchmark_incremental_transform(spark)
            )

            elapsed = time.perf_counter() - start

            incremental_pass = (
                incremental_result["input_count"] == 8
                and incremental_result["valid_count"] == 8
                and incremental_result["rejected_count"] == 0
            )

            benchmark_rows.append({
                "run": run_number,
                "stage": "Incremental transformation",
                "input_rows": incremental_result["input_count"],
                "valid_rows": incremental_result["valid_count"],
                "rejected_rows": incremental_result["rejected_count"],
                "elapsed_seconds": round(elapsed, 6),
                "correctness": "PASS" if incremental_pass else "FAIL",
            })

            correctness = correctness and incremental_pass

            print(
                f"Incremental transform: {elapsed:.3f}s | "
                f"Input={incremental_result['input_count']} | "
                f"Valid={incremental_result['valid_count']} | "
                f"Rejected={incremental_result['rejected_count']}"
            )

            # ----------------------------------------
            # 3. Incremental in-memory merge
            # ----------------------------------------

            start = time.perf_counter()

            merge_result = benchmark_incremental_merge(
                spark,
                incremental_result["valid_df"],
            )

            elapsed = time.perf_counter() - start

            merge_pass = (
                merge_result["current_count"] == 99456
                and merge_result["incoming_count"] == 8
                and merge_result["insert_count"] == 0
                and merge_result["update_or_replay_count"] == 8
                and merge_result["merged_count"] == 99456
                and merge_result["duplicate_count"] == 0
                and merge_result["null_id_count"] == 0
            )

            benchmark_rows.append({
                "run": run_number,
                "stage": "Incremental merge replay",
                "input_rows": merge_result["incoming_count"],
                "valid_rows": merge_result["merged_count"],
                "rejected_rows": 0,
                "elapsed_seconds": round(elapsed, 6),
                "correctness": "PASS" if merge_pass else "FAIL",
            })

            correctness = correctness and merge_pass

            print(
                f"Incremental merge replay: {elapsed:.3f}s | "
                f"Current={merge_result['current_count']} | "
                f"Incoming={merge_result['incoming_count']} | "
                f"Inserts={merge_result['insert_count']} | "
                f"Updates/replays={merge_result['update_or_replay_count']} | "
                f"Final={merge_result['merged_count']}"
            )

        # --------------------------------------------
        # Save benchmark CSV
        # --------------------------------------------

        csv_path = (
            OUTPUT_DIR
            / "baseline_vs_incremental.csv"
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
                    "run",
                    "stage",
                    "input_rows",
                    "valid_rows",
                    "rejected_rows",
                    "elapsed_seconds",
                    "correctness",
                ],
            )

            writer.writeheader()
            writer.writerows(benchmark_rows)

        # --------------------------------------------
        # Calculate medians
        # --------------------------------------------

        summaries = {}

        for stage in [
            "Baseline transformation",
            "Incremental transformation",
            "Incremental merge replay",
        ]:

            rows = [
                row
                for row in benchmark_rows
                if row["stage"] == stage
            ]

            timings = [
                row["elapsed_seconds"]
                for row in rows
            ]

            median_seconds = statistics.median(
                timings
            )

            summaries[stage] = {
                "median_seconds": round(
                    median_seconds,
                    6,
                ),
                "min_seconds": round(
                    min(timings),
                    6,
                ),
                "max_seconds": round(
                    max(timings),
                    6,
                ),
                "runs": RUNS,
            }

        summary = {
            "benchmark": "Baseline vs Incremental Transformation",
            "spark_startup_seconds": round(
                startup_seconds,
                6,
            ),
            "baseline_input_rows": 99446,
            "incremental_input_rows": 8,
            "current_silver_rows": 99456,
            "incremental_batch": "17-24",
            "merge_mode": "idempotent replay",
            "merge_writes_performed": False,
            "watermark_modified": False,
            "production_silver_modified": False,
            "correctness": (
                "PASS" if correctness else "FAIL"
            ),
            "results": summaries,
        }

        summary_path = (
            OUTPUT_DIR
            / "baseline_vs_incremental_summary.json"
        )

        with open(
            summary_path,
            "w",
            encoding="utf-8",
        ) as file:

            json.dump(
                summary,
                file,
                indent=4,
            )

        print("\n" + "=" * 70)
        print("PHASE 13.3 BENCHMARK SUMMARY")
        print("=" * 70)

        print(
            "Spark startup:",
            f"{startup_seconds:.3f}s",
        )

        for stage, result in summaries.items():
            print(
                f"{stage}: "
                f"median={result['median_seconds']:.3f}s | "
                f"min={result['min_seconds']:.3f}s | "
                f"max={result['max_seconds']:.3f}s"
            )

        print("\nCorrectness:", summary["correctness"])
        print("CSV:", csv_path)
        print("Summary:", summary_path)

        if not correctness:
            raise RuntimeError(
                "Benchmark correctness checks failed. "
                "Inspect the output before using the results."
            )

        print("\nPHASE 13.3 BENCHMARK COMPLETED SUCCESSFULLY")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()


