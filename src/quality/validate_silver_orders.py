
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pandas as pd
import great_expectations as gx


REQUIRED_COLUMNS = [
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "_last_change_id",
]

MANDATORY_NON_NULL_COLUMNS = [
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "_last_change_id",
]

VALID_ORDER_STATUSES = [
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "unavailable",
    "canceled",
]


def add_check(
    checks: list[dict[str, Any]],
    name: str,
    passed: bool,
    actual: Any,
    expected: Any,
    details: str = "",
) -> None:
    checks.append({
        "check": name,
        "passed": bool(passed),
        "actual": actual,
        "expected": expected,
        "details": details,
    })


def run_great_expectations_checks(
    df: pd.DataFrame,
) -> list[dict[str, Any]]:
    """
    Run Great Expectations against the in-memory Silver DataFrame.
    A unique datasource name is used for each execution so reruns
    do not collide with previously registered datasource names.
    """
    checks = []

    context = gx.get_context()

    run_id = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")
    datasource = context.data_sources.add_pandas(
        name=f"silver_orders_datasource_{run_id}"
    )

    asset = datasource.add_dataframe_asset(
        name="silver_orders_dataframe"
    )

    batch_definition = asset.add_batch_definition_whole_dataframe(
        "silver_orders_batch"
    )

    batch = batch_definition.get_batch(
        batch_parameters={"dataframe": df}
    )

    expectations = [
        (
            "GX: order_id is not null",
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="order_id"
            ),
        ),
        (
            "GX: order_id is unique",
            gx.expectations.ExpectColumnValuesToBeUnique(
                column="order_id"
            ),
        ),
        (
            "GX: customer_id is not null",
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="customer_id"
            ),
        ),
        (
            "GX: order_status is not null",
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="order_status"
            ),
        ),
        (
            "GX: order_status is valid",
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="order_status",
                value_set=VALID_ORDER_STATUSES,
            ),
        ),
        (
            "GX: purchase timestamp is not null",
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="order_purchase_timestamp"
            ),
        ),
        (
            "GX: change ID is not null",
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column="_last_change_id"
            ),
        ),
        (
            "GX: row count is within expected bounds",
            gx.expectations.ExpectTableRowCountToBeBetween(
                min_value=1,
                max_value=200000,
            ),
        ),
    ]

    for name, expectation in expectations:
        try:
            result = batch.validate(expectation)
            result_dict = result.to_json_dict()

            result_details = result_dict.get("result", {})
            add_check(
                checks=checks,
                name=name,
                passed=result.success,
                actual=result_details.get("unexpected_count"),
                expected="0 unexpected values",
                details=(
                    "Great Expectations validation passed."
                    if result.success
                    else "Great Expectations detected unexpected values."
                ),
            )

        except Exception as exc:
            add_check(
                checks=checks,
                name=name,
                passed=False,
                actual=None,
                expected="Expectation executed successfully",
                details=f"Expectation execution error: {exc}",
            )

    return checks


def run_custom_quality_checks(
    df: pd.DataFrame,
    customer_ids: set[str] | None = None,
    expected_row_count: int | None = None,
) -> list[dict[str, Any]]:
    checks = []

    # 1. Schema validation
    missing_columns = [
        column for column in REQUIRED_COLUMNS
        if column not in df.columns
    ]

    add_check(
        checks,
        "Required Silver columns exist",
        len(missing_columns) == 0,
        missing_columns,
        [],
    )

    if missing_columns:
        return checks

    # 2. Required-column null validation
    for column in MANDATORY_NON_NULL_COLUMNS:
        null_count = int(df[column].isna().sum())

        add_check(
            checks,
            f"{column} has no null values",
            null_count == 0,
            null_count,
            0,
        )

    # 3. Order ID uniqueness
    duplicate_count = int(df["order_id"].duplicated().sum())

    add_check(
        checks,
        "order_id is unique",
        duplicate_count == 0,
        duplicate_count,
        0,
    )

    # 4. Order status validation
    normalized_status = (
        df["order_status"]
        .astype("string")
        .str.strip()
        .str.lower()
    )

    invalid_status_count = int(
        (~normalized_status.isin(VALID_ORDER_STATUSES)).sum()
    )

    add_check(
        checks,
        "All order statuses belong to the approved list",
        invalid_status_count == 0,
        invalid_status_count,
        0,
    )

    # 5. Timestamp parsing and validation
    timestamp_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    parsed_timestamps: dict[str, pd.Series] = {}

    for column in timestamp_columns:
        original = df[column]
        parsed = pd.to_datetime(original, errors="coerce")
        parsed_timestamps[column] = parsed

        malformed_count = int(
            (original.notna() & parsed.isna()).sum()
        )

        add_check(
            checks,
            f"{column} contains no malformed supplied timestamps",
            malformed_count == 0,
            malformed_count,
            0,
        )

    # 6. Purchase timestamp is mandatory
    purchase_null_count = int(
        parsed_timestamps["order_purchase_timestamp"].isna().sum()
    )

    add_check(
        checks,
        "Purchase timestamp is valid and present",
        purchase_null_count == 0,
        purchase_null_count,
        0,
    )

    # 7. Delivery must not precede purchase
    purchase = parsed_timestamps["order_purchase_timestamp"]
    delivered = parsed_timestamps["order_delivered_customer_date"]

    chronology_violations = (
        delivered.notna()
        & purchase.notna()
        & (delivered < purchase)
    )

    chronology_count = int(chronology_violations.sum())

    add_check(
        checks,
        "Delivery timestamp is not earlier than purchase timestamp",
        chronology_count == 0,
        chronology_count,
        0,
    )

    # 8. Change ID validation
    change_ids = pd.to_numeric(
        df["_last_change_id"],
        errors="coerce",
    )

    invalid_change_ids = int(
        (change_ids.isna() | (change_ids <= 0)).sum()
    )

    add_check(
        checks,
        "_last_change_id contains positive numeric values",
        invalid_change_ids == 0,
        invalid_change_ids,
        0,
    )

    # 9. Referential integrity with source customers
    if customer_ids is not None:
        silver_customer_ids = set(
            df["customer_id"].dropna().astype(str)
        )

        missing_customers = silver_customer_ids - customer_ids

        add_check(
            checks,
            "Every Silver customer_id exists in MySQL customers",
            len(missing_customers) == 0,
            len(missing_customers),
            0,
            details=(
                f"Sample missing IDs: {list(missing_customers)[:5]}"
                if missing_customers
                else "All customer references exist."
            ),
        )

    # 10. Expected row count
    if expected_row_count is not None:
        add_check(
            checks,
            "Silver row count matches MySQL source",
            len(df) == expected_row_count,
            len(df),
            expected_row_count,
        )

    return checks


def validate_silver_dataframe(
    df: pd.DataFrame,
    customer_ids: set[str] | None = None,
    expected_row_count: int | None = None,
    include_gx: bool = True,
) -> dict[str, Any]:
    checks = []

    checks.extend(
        run_custom_quality_checks(
            df=df,
            customer_ids=customer_ids,
            expected_row_count=expected_row_count,
        )
    )

    if include_gx:
        checks.extend(run_great_expectations_checks(df))

    passed_count = sum(1 for item in checks if item["passed"])
    failed_count = len(checks) - passed_count

    return {
        "dataset": "silver_orders",
        "total_records": int(len(df)),
        "total_checks": len(checks),
        "passed_checks": passed_count,
        "failed_checks": failed_count,
        "success": failed_count == 0,
        "checks": checks,
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
    }
