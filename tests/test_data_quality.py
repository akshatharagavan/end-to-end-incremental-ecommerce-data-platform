
import pandas as pd
import pytest

from src.quality.validate_silver_orders import validate_silver_dataframe


@pytest.fixture
def valid_silver_dataframe():
    """Small, deterministic Silver dataset for isolated unit tests."""
    return pd.DataFrame(
        [
            {
                "order_id": "order-001",
                "customer_id": "customer-001",
                "order_status": "delivered",
                "order_purchase_timestamp": pd.Timestamp("2026-01-01 10:00:00"),
                "order_approved_at": pd.Timestamp("2026-01-01 10:05:00"),
                "order_delivered_carrier_date": pd.Timestamp("2026-01-02 08:00:00"),
                "order_delivered_customer_date": pd.Timestamp("2026-01-03 12:00:00"),
                "order_estimated_delivery_date": pd.Timestamp("2026-01-05 00:00:00"),
                "_last_change_id": 1,
            },
            {
                "order_id": "order-002",
                "customer_id": "customer-002",
                "order_status": "processing",
                "order_purchase_timestamp": pd.Timestamp("2026-01-02 11:00:00"),
                "order_approved_at": pd.Timestamp("2026-01-02 11:10:00"),
                "order_delivered_carrier_date": pd.NaT,
                "order_delivered_customer_date": pd.NaT,
                "order_estimated_delivery_date": pd.Timestamp("2026-01-08 00:00:00"),
                "_last_change_id": 2,
            },
        ]
    )


def failed_checks(report):
    return [
        check["check"]
        for check in report["checks"]
        if not check["passed"]
    ]


def test_valid_silver_dataframe_passes(valid_silver_dataframe):
    report = validate_silver_dataframe(
        valid_silver_dataframe,
        include_gx=False,
    )

    assert report["success"], failed_checks(report)
    assert report["total_records"] == 2


def test_duplicate_order_id_is_detected(valid_silver_dataframe):
    corrupted = valid_silver_dataframe.copy()
    corrupted.loc[1, "order_id"] = corrupted.loc[0, "order_id"]

    report = validate_silver_dataframe(
        corrupted,
        include_gx=True,
    )

    assert not report["success"]
    assert any(
        "order_id is unique" in check
        for check in failed_checks(report)
    )
    assert any(
        check.startswith("GX: order_id is unique")
        for check in failed_checks(report)
    )


def test_invalid_order_status_is_detected(valid_silver_dataframe):
    corrupted = valid_silver_dataframe.copy()
    corrupted.loc[0, "order_status"] = "invalid_status"

    report = validate_silver_dataframe(
        corrupted,
        include_gx=True,
    )

    assert not report["success"]
    assert any(
        "approved list" in check
        for check in failed_checks(report)
    )
    assert any(
        check.startswith("GX: order_status is valid")
        for check in failed_checks(report)
    )


def test_missing_customer_reference_is_detected(valid_silver_dataframe):
    # Neither Silver customer is present in this simulated source customer set.
    source_customer_ids = {"customer-003"}

    report = validate_silver_dataframe(
        valid_silver_dataframe,
        customer_ids=source_customer_ids,
        include_gx=False,
    )

    assert not report["success"]
    assert any(
        "customer_id exists" in check
        for check in failed_checks(report)
    )


def test_missing_purchase_timestamp_is_detected(valid_silver_dataframe):
    corrupted = valid_silver_dataframe.copy()
    corrupted.loc[0, "order_purchase_timestamp"] = pd.NaT

    report = validate_silver_dataframe(
        corrupted,
        include_gx=False,
    )

    assert not report["success"]
    assert any(
        "Purchase timestamp is valid and present"
        in check
        for check in failed_checks(report)
    )
