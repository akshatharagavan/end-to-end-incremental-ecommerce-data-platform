
from pathlib import Path
from datetime import datetime, timezone
import argparse
import json
import shutil

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_SNAPSHOTS_DIR = (
    PROJECT_ROOT / "data" / "bronze" / "orders" / "snapshots"
)

SILVER_DIR = PROJECT_ROOT / "data" / "silver" / "orders"
CURRENT_PATH = SILVER_DIR / "current"

QUARANTINE_DIR = (
    PROJECT_ROOT / "data" / "quarantine" / "orders" / "incremental"
)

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

REQUIRED_COLUMNS = [
    "order_id",
    "customer_id",
    "order_status",
    *TIMESTAMP_COLUMNS,
    "_source_change_id",
]


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Project1_Silver_Incremental_Merge")
        .master("local[1]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def normalize_strings(df):
    for column_name, data_type in df.dtypes:
        if data_type == "string":
            df = df.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None).cast("string"),
                ).otherwise(F.trim(F.col(column_name))),
            )

    return df


def transform_and_validate(spark, snapshot_file, batch_name):
    raw_df = spark.read.parquet(str(snapshot_file))

    missing_columns = [
        column_name
        for column_name in REQUIRED_COLUMNS
        if column_name not in raw_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Snapshot is missing required columns: {missing_columns}"
        )

    input_count = raw_df.count()

    df = normalize_strings(raw_df)

    df = df.withColumn(
        "order_status",
        F.lower(F.col("order_status")),
    )

    # Parse timestamps while preserving legitimate optional NULLs.
    invalid_timestamp_flags = []

    for column_name in TIMESTAMP_COLUMNS:
        original_value = F.col(column_name).cast("string")

        parsed_value = F.coalesce(
            F.try_to_timestamp(
                original_value,
                F.lit("yyyy-MM-dd HH:mm:ss"),
            ),
            F.try_to_timestamp(original_value),
        )

        flag_name = f"_invalid_{column_name}"

        df = df.withColumn(
            flag_name,
            original_value.isNotNull() & parsed_value.isNull(),
        )

        df = df.withColumn(column_name, parsed_value)

        invalid_timestamp_flags.append(flag_name)

    # Validate the source change ID.
    df = df.withColumn(
        "_source_change_id",
        F.col("_source_change_id").cast("long"),
    )

    # Detect duplicate order IDs in the incoming snapshot.
    duplicate_window = Window.partitionBy("order_id")

    df = df.withColumn(
        "_incoming_order_count",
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
            F.col("_source_change_id").isNull()
            | (F.col("_source_change_id") <= 0),
            F.lit("missing_or_invalid_source_change_id"),
        ),
        F.when(
            F.col("order_id").isNotNull()
            & (F.col("_incoming_order_count") > 1),
            F.lit("duplicate_order_id_in_batch"),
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
            F.col("_source_change_id"),
        )
        .withColumn(
            "_baseline_batch",
            F.lit(batch_name),
        )
        .withColumn(
            "silver_processed_at",
            F.current_timestamp(),
        )
        .drop(
            "_source_change_id",
            "_incoming_order_count",
            *invalid_timestamp_flags,
        )
    )

    valid_df = df.filter(F.col("rejection_reasons") == "")
    rejected_df = df.filter(F.col("rejection_reasons") != "")

    return valid_df, rejected_df, input_count


def publish_directory(temp_path, final_path, backup_path):
    """
    Publish a verified directory using a same-parent rename.

    If publishing fails after moving the old directory,
    attempt to restore the previous directory.
    """

    if backup_path.exists():
        if not final_path.exists():
            backup_path.rename(final_path)
        else:
            raise RuntimeError(
                f"Both current and backup paths exist: "
                f"{final_path}, {backup_path}. "
                "Inspect them before continuing."
            )

    if not temp_path.exists():
        raise FileNotFoundError(
            f"Temporary output does not exist: {temp_path}"
        )

    if final_path.exists():
        final_path.rename(backup_path)

    try:
        temp_path.rename(final_path)
    except Exception:
        if backup_path.exists() and not final_path.exists():
            backup_path.rename(final_path)
        raise

    if backup_path.exists():
        shutil.rmtree(backup_path)


def apply_incremental_merge(spark, incoming_df, batch_name):
    if not CURRENT_PATH.exists():
        raise FileNotFoundError(
            f"Current Silver dataset not found: {CURRENT_PATH}"
        )

    current_df = spark.read.parquet(str(CURRENT_PATH))

    required_silver_columns = [
        "order_id",
        "_last_change_id",
        "rejection_reasons",
    ]

    missing_silver_columns = [
        column_name
        for column_name in required_silver_columns
        if column_name not in current_df.columns
    ]

    if missing_silver_columns:
        raise ValueError(
            "Silver current dataset is missing required columns: "
            f"{missing_silver_columns}"
        )

    current_columns = current_df.columns

    # Ensure incoming records match the existing Silver schema.
    missing_output_columns = [
        column_name
        for column_name in current_columns
        if column_name not in incoming_df.columns
    ]

    extra_output_columns = [
        column_name
        for column_name in incoming_df.columns
        if column_name not in current_columns
    ]

    if missing_output_columns or extra_output_columns:
        raise ValueError(
            "Silver schema mismatch. "
            f"Missing: {missing_output_columns}; "
            f"Extra: {extra_output_columns}"
        )

    # Match incoming column order and types to current Silver.
    current_schema = {
        field.name: field.dataType
        for field in current_df.schema.fields
    }

    for column_name in current_columns:
        incoming_df = incoming_df.withColumn(
            column_name,
            F.col(column_name).cast(current_schema[column_name]),
        )

    current_count = current_df.count()
    incoming_count = incoming_df.count()

    # Current records win when change IDs are equal.
    current_tagged = (
        current_df
        .withColumn("_merge_priority", F.lit(1))
    )

    incoming_tagged = (
        incoming_df
        .withColumn("_merge_priority", F.lit(0))
    )

    combined_df = current_tagged.unionByName(incoming_tagged)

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
        .filter(F.col("_merge_row_number") == 1)
        .drop("_merge_row_number", "_merge_priority")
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

    if duplicate_count != 0 or null_id_count != 0:
        raise RuntimeError(
            "Merged Silver uniqueness verification failed. "
            f"Duplicates: {duplicate_count}; "
            f"Null order IDs: {null_id_count}"
        )

    # Every incoming order is either an insert or an update/replay.
    existing_ids = current_df.select("order_id").distinct()

    insert_count = (
        incoming_df
        .join(existing_ids, on="order_id", how="left_anti")
        .count()
    )

    update_or_replay_count = incoming_count - insert_count

    expected_count = current_count + insert_count

    if merged_count != expected_count:
        raise RuntimeError(
            "Merged row-count reconciliation failed. "
            f"Expected: {expected_count}; actual: {merged_count}"
        )

    temp_path = SILVER_DIR / f"current_tmp_{batch_name}"
    backup_path = SILVER_DIR / f"current_backup_{batch_name}"

    if temp_path.exists():
        shutil.rmtree(temp_path)

    if backup_path.exists():
        raise RuntimeError(
            f"Unexpected backup folder exists: {backup_path}. "
            "Inspect it before continuing."
        )

    merged_df.write.mode("errorifexists").parquet(str(temp_path))

    # Read back the temporary dataset before publishing.
    verified_df = spark.read.parquet(str(temp_path))
    verified_count = verified_df.count()

    verified_duplicates = (
        verified_df
        .groupBy("order_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    verified_null_ids = (
        verified_df
        .filter(F.col("order_id").isNull())
        .count()
    )

    if (
        verified_count != merged_count
        or verified_duplicates != 0
        or verified_null_ids != 0
    ):
        raise RuntimeError(
            "Temporary Silver output verification failed."
        )

    publish_directory(
        temp_path,
        CURRENT_PATH,
        backup_path,
    )

    # Verify the published current dataset.
    published_count = (
        spark.read.parquet(str(CURRENT_PATH)).count()
    )

    if published_count != merged_count:
        raise RuntimeError(
            "Published Silver row count does not match "
            "the verified temporary dataset."
        )

    return {
        "previous_silver_records": current_count,
        "incoming_valid_records": incoming_count,
        "new_orders_inserted": insert_count,
        "existing_orders_updated_or_replayed": update_or_replay_count,
        "final_silver_records": merged_count,
        "published_silver_records_verified": published_count,
        "duplicate_order_ids": duplicate_count,
        "null_order_ids": null_id_count,
    }


def process_batch(snapshot_file):
    if not snapshot_file.exists():
        raise FileNotFoundError(
            f"Snapshot file not found: {snapshot_file}"
        )

    if snapshot_file.suffix.lower() != ".parquet":
        raise ValueError("Input must be a Parquet file.")

    batch_name = snapshot_file.stem

    if not batch_name.startswith("batch_"):
        raise ValueError(
            "Snapshot filename must start with 'batch_'."
        )

    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session()

    try:
        print("=" * 70)
        print("INCREMENTAL SILVER ORDERS MERGE")
        print("=" * 70)
        print("Batch:", batch_name)
        print("Snapshot:", snapshot_file)

        valid_df, rejected_df, input_count = (
            transform_and_validate(
                spark,
                snapshot_file,
                batch_name,
            )
        )

        valid_count = valid_df.count()
        rejected_count = rejected_df.count()

        if valid_count + rejected_count != input_count:
            raise RuntimeError(
                "Incoming validation reconciliation failed."
            )

        print("\nIncoming records:", input_count)
        print("Valid records:", valid_count)
        print("Rejected records:", rejected_count)

        # Quarantine invalid incoming records separately.
        quarantine_path = QUARANTINE_DIR / batch_name
        quarantine_temp = (
            QUARANTINE_DIR / f"{batch_name}_tmp"
        )
        quarantine_backup = (
            QUARANTINE_DIR / f"{batch_name}_backup"
        )

        if quarantine_backup.exists():
            if not quarantine_path.exists():
                quarantine_backup.rename(quarantine_path)
            else:
                raise RuntimeError(
                    "Both quarantine and quarantine backup exist. "
                    "Inspect before continuing."
                )

        if quarantine_temp.exists():
            shutil.rmtree(quarantine_temp)

        rejected_df.write.mode("errorifexists").parquet(
            str(quarantine_temp)
        )

        verified_rejected = (
            spark.read.parquet(str(quarantine_temp)).count()
        )

        if verified_rejected != rejected_count:
            raise RuntimeError(
                "Quarantine verification failed."
            )

        # Apply valid incoming records to cumulative Silver.
        merge_report = apply_incremental_merge(
            spark,
            valid_df,
            batch_name,
        )

        publish_directory(
            quarantine_temp,
            quarantine_path,
            quarantine_backup,
        )

        report = {
            "dataset": "orders",
            "batch": batch_name,
            "input_records": input_count,
            "valid_records": valid_count,
            "rejected_records": rejected_count,
            "quarantine_records_verified": verified_rejected,
            **merge_report,
            "silver_path": str(
                CURRENT_PATH.relative_to(PROJECT_ROOT)
            ),
            "quarantine_path": str(
                quarantine_path.relative_to(PROJECT_ROOT)
            ),
            "processed_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "status": "SUCCESS",
        }

        report_path = REPORT_DIR / (
            f"{batch_name}_incremental_merge.json"
        )

        with open(report_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        print("\n" + "=" * 70)
        print("INCREMENTAL SILVER MERGE COMPLETED")
        print("=" * 70)

        for key, value in merge_report.items():
            print(f"{key}: {value}")

        print("Rejected records:", rejected_count)
        print("Report:", report_path)

        if rejected_count > 0:
            print("\nREJECTION REASONS:")
            rejected_df.groupBy(
                "rejection_reasons"
            ).count().show(truncate=False)

    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(
        description="Apply one Bronze orders snapshot batch to Silver."
    )

    parser.add_argument(
        "--file",
        required=True,
        help="Path to the specific Bronze snapshot Parquet file.",
    )

    args = parser.parse_args()

    snapshot_file = Path(args.file)

    if not snapshot_file.is_absolute():
        snapshot_file = PROJECT_ROOT / snapshot_file

    process_batch(snapshot_file)


if __name__ == "__main__":
    main()
