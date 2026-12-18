
from pathlib import Path
from datetime import datetime, timezone
import json
import shutil

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_PATH = (
    PROJECT_ROOT / "data" / "bronze" / "orders"
    / "baseline" / "orders_baseline.parquet"
)

SILVER_DIR = PROJECT_ROOT / "data" / "silver" / "orders"
CURRENT_PATH = SILVER_DIR / "current"
TEMP_CURRENT_PATH = SILVER_DIR / "current_tmp"

QUARANTINE_DIR = (
    PROJECT_ROOT / "data" / "quarantine" / "orders"
)
BASELINE_QUARANTINE_PATH = QUARANTINE_DIR / "baseline"
TEMP_QUARANTINE_PATH = QUARANTINE_DIR / "baseline_tmp"

REPORT_DIR = PROJECT_ROOT / "docs" / "quality_reports"

# The baseline was extracted after the first eight source events.
BASELINE_WATERMARK = 8

VALID_STATUSES = [
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "unavailable",
    "canceled",
]

TIMESTAMP_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Project1_Silver_Baseline")
        .master("local[1]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    if not BRONZE_PATH.exists():
        raise FileNotFoundError(
            f"Baseline file not found: {BRONZE_PATH}"
        )

    # Never silently replace an existing cumulative Silver dataset.
    if CURRENT_PATH.exists():
        raise FileExistsError(
            f"Silver current dataset already exists: {CURRENT_PATH}. "
            "Do not overwrite it."
        )

    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    # Remove only incomplete temporary outputs from a previous attempt.
    for path in [TEMP_CURRENT_PATH, TEMP_QUARANTINE_PATH]:
        if path.exists():
            shutil.rmtree(path)

    spark = create_spark_session()

    try:
        print("=" * 65)
        print("BUILDING SILVER ORDERS BASELINE")
        print("=" * 65)

        df = spark.read.parquet(str(BRONZE_PATH))

        input_count = df.count()
        print("Input records:", input_count)

        # Normalize empty strings and trim text.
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

        # Parse timestamps and record malformed supplied values.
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

            df = df.withColumn(column_name, parsed_value)
            invalid_timestamp_flags.append(flag_name)

        # Identify duplicate order IDs.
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

        df = df.withColumn(
            "rejection_reasons",
            F.concat_ws("; ", *reasons),
        )

        # Record baseline provenance for subsequent incremental upserts.
        df = (
            df.withColumn(
                "_last_change_id",
                F.lit(BASELINE_WATERMARK).cast("long"),
            )
            .withColumn(
                "_baseline_batch",
                F.lit("INITIAL_BASELINE"),
            )
            .withColumn(
                "silver_processed_at",
                F.current_timestamp(),
            )
            .drop(*invalid_timestamp_flags)
            .drop("_order_id_count")
        )

        valid_df = df.filter(
            F.col("rejection_reasons") == ""
        )

        rejected_df = df.filter(
            F.col("rejection_reasons") != ""
        )

        valid_count = valid_df.count()
        rejected_count = rejected_df.count()

        print("Valid records:", valid_count)
        print("Rejected records:", rejected_count)

        # Write temporary datasets first.
        valid_df.write.mode("errorifexists").parquet(
            str(TEMP_CURRENT_PATH)
        )

        rejected_df.write.mode("errorifexists").parquet(
            str(TEMP_QUARANTINE_PATH)
        )

        # Verify persisted outputs.
        verified_valid = spark.read.parquet(
            str(TEMP_CURRENT_PATH)
        ).count()

        verified_rejected = spark.read.parquet(
            str(TEMP_QUARANTINE_PATH)
        ).count()

        if verified_valid != valid_count:
            raise RuntimeError(
                "Silver baseline verification failed."
            )

        if verified_rejected != rejected_count:
            raise RuntimeError(
                "Quarantine baseline verification failed."
            )

        if verified_valid + verified_rejected != input_count:
            raise RuntimeError(
                "Input reconciliation failed."
            )

        # Publish verified datasets.
        TEMP_CURRENT_PATH.rename(CURRENT_PATH)
        TEMP_QUARANTINE_PATH.rename(
            BASELINE_QUARANTINE_PATH
        )

        report = {
            "dataset": "orders",
            "batch": "INITIAL_BASELINE",
            "baseline_watermark": BASELINE_WATERMARK,
            "input_records": input_count,
            "valid_records": valid_count,
            "rejected_records": rejected_count,
            "silver_records_verified": verified_valid,
            "quarantine_records_verified": verified_rejected,
            "silver_path": str(
                CURRENT_PATH.relative_to(PROJECT_ROOT)
            ),
            "quarantine_path": str(
                BASELINE_QUARANTINE_PATH.relative_to(
                    PROJECT_ROOT
                )
            ),
            "processed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "status": "SUCCESS",
        }

        report_path = (
            REPORT_DIR / "silver_baseline_report.json"
        )

        with open(report_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        print("\n" + "=" * 65)
        print("SILVER BASELINE BUILD COMPLETED")
        print("=" * 65)

        print("Input records:", input_count)
        print("Valid records:", valid_count)
        print("Rejected records:", rejected_count)
        print("Verified Silver records:", verified_valid)
        print("Verified quarantine records:", verified_rejected)
        print("Baseline watermark:", BASELINE_WATERMARK)
        print("Silver location:", CURRENT_PATH)
        print("Report:", report_path)

        if rejected_count > 0:
            print("\nREJECTION REASONS:")
            rejected_df.groupBy(
                "rejection_reasons"
            ).count().show(truncate=False)

    finally:
        spark.stop()

        for path in [TEMP_CURRENT_PATH, TEMP_QUARANTINE_PATH]:
            if path.exists():
                shutil.rmtree(path)


if __name__ == "__main__":
    main()
