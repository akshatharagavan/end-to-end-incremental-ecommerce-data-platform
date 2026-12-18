
from pathlib import Path
from datetime import datetime, timezone
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze" / "orders" / "snapshots"
SILVER_DIR = PROJECT_ROOT / "data" / "silver" / "orders"
QUARANTINE_DIR = PROJECT_ROOT / "data" / "quarantine" / "orders"
REPORT_DIR = PROJECT_ROOT / "docs" / "quality_reports"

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
        .appName("Project1_Silver_Order_Transformation")
        .master("local[1]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def transform_batch(spark, snapshot_file):
    batch_name = snapshot_file.stem

    print("\n" + "=" * 65)
    print("PROCESSING BATCH:", batch_name)
    print("=" * 65)

    raw_df = spark.read.parquet(str(snapshot_file))

    # Normalize empty strings to NULL.
    df = raw_df

    for column_name in raw_df.columns:
        if dict(raw_df.dtypes)[column_name] == "string":
            df = df.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None).cast("string"),
                ).otherwise(F.trim(F.col(column_name))),
            )

    # Normalize order status.
    df = df.withColumn(
        "order_status",
        F.lower(F.col("order_status")),
    )

    # Convert timestamp columns into Spark timestamp types.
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
            original_value.isNotNull() & parsed_value.isNull(),
        )

        df = df.withColumn(column_name, parsed_value)

        invalid_timestamp_flags.append(flag_name)

    # Build validation reasons.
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
    ]

    # Check optional timestamp fields only when a value was supplied.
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

    df = df.withColumn(
        "silver_processed_at",
        F.current_timestamp(),
    )

    # Remove temporary validation flags from final datasets.
    df = df.drop(*invalid_timestamp_flags)

    valid_df = df.filter(F.col("rejection_reasons") == "")
    rejected_df = df.filter(F.col("rejection_reasons") != "")

    input_count = df.count()
    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    # Deterministic batch-specific output paths.
    silver_path = SILVER_DIR / batch_name
    quarantine_path = QUARANTINE_DIR / batch_name

    # Replace only this batch's output when rerunning.
    valid_df.write.mode("overwrite").parquet(str(silver_path))

    rejected_df.write.mode("overwrite").parquet(
        str(quarantine_path)
    )

    # Read-back verification.
    persisted_valid = spark.read.parquet(str(silver_path))
    persisted_rejected = spark.read.parquet(str(quarantine_path))

    persisted_valid_count = persisted_valid.count()
    persisted_rejected_count = persisted_rejected.count()

    if persisted_valid_count != valid_count:
        raise RuntimeError("Silver output verification failed.")

    if persisted_rejected_count != rejected_count:
        raise RuntimeError("Quarantine output verification failed.")

    report = {
        "batch_name": batch_name,
        "processed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "input_records": input_count,
        "valid_records": valid_count,
        "rejected_records": rejected_count,
        "silver_records_verified": persisted_valid_count,
        "quarantine_records_verified": persisted_rejected_count,
        "silver_path": str(silver_path.relative_to(PROJECT_ROOT)),
        "quarantine_path": str(
            quarantine_path.relative_to(PROJECT_ROOT)
        ),
        "status": "SUCCESS",
    }

    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    report_path = REPORT_DIR / f"{batch_name}.json"

    with open(report_path, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4)

    print("\nInput records:", input_count)
    print("Valid records:", valid_count)
    print("Rejected records:", rejected_count)
    print("Silver records verified:", persisted_valid_count)
    print("Quarantine records verified:", persisted_rejected_count)
    print("Report:", report_path)

    if rejected_count > 0:
        print("\nREJECTION REASONS:")
        rejected_df.groupBy("rejection_reasons").count().show(
            truncate=False
        )

    return report


def main():
    snapshot_files = sorted(BRONZE_DIR.glob("batch_*.parquet"))

    if not snapshot_files:
        raise FileNotFoundError(
            f"No Bronze snapshot files found in {BRONZE_DIR}"
        )

    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session()

    try:
        reports = []

        for snapshot_file in snapshot_files:
            report = transform_batch(spark, snapshot_file)
            reports.append(report)

        print("\n" + "=" * 65)
        print("SILVER TRANSFORMATION SUMMARY")
        print("=" * 65)

        total_input = sum(r["input_records"] for r in reports)
        total_valid = sum(r["valid_records"] for r in reports)
        total_rejected = sum(r["rejected_records"] for r in reports)

        print("Total input records:", total_input)
        print("Total valid records:", total_valid)
        print("Total rejected records:", total_rejected)
        print("Batches processed:", len(reports))

        print("\nALL SILVER BATCHES PROCESSED SUCCESSFULLY!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
