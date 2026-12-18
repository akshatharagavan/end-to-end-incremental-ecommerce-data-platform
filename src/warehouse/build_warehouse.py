
import hashlib
import json
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from src.warehouse.mysql_connection import get_mysql_engine


PROJECT_ROOT = Path(__file__).resolve().parents[2]
REPORT_DIR = PROJECT_ROOT / "docs" / "warehouse_reports"

UNKNOWN_DATE_KEY = 0
FUTURE_DATE = datetime(9999, 12, 31)


# ============================================================
# GENERAL HELPERS
# ============================================================

def clean_string(value):
    if pd.isna(value):
        return None

    value = str(value).strip()

    if value == "":
        return None

    return value


def date_key(value):
    if pd.isna(value):
        return UNKNOWN_DATE_KEY

    return int(pd.Timestamp(value).strftime("%Y%m%d"))


def make_customer_hash(row):
    fields = [
        row.get("customer_unique_id"),
        row.get("customer_zip_code_prefix"),
        row.get("customer_city"),
        row.get("customer_state"),
    ]

    content = "|".join(
        "" if pd.isna(value) else str(value).strip().lower()
        for value in fields
    )

    return hashlib.sha256(content.encode("utf-8")).hexdigest()


# ============================================================
# READ SOURCE TABLES
# ============================================================

def read_source_tables(source_engine):

    tables = [
        "orders",
        "customers",
        "order_items",
        "products",
        "sellers",
        "product_category_translation",
    ]

    data = {}

    for table in tables:

        data[table] = pd.read_sql(
            text(f"SELECT * FROM `{table}`"),
            source_engine
        )

        print(f"Read {table}: {len(data[table]):,} rows")

    return data


# ============================================================
# CLEAR FACT TABLES SAFELY
# ============================================================

def clear_fact_tables(engine):
    """
    Clear fact tables before dimension reloads.

    Foreign-key dependency:
        fact_order_items -> fact_orders

    Therefore:
        1. Delete fact_order_items first.
        2. Delete fact_orders second.

    Do not use TRUNCATE because these tables have
    foreign-key constraints.
    """

    print("\nClearing fact tables before dimension rebuild...")

    with engine.begin() as connection:

        connection.execute(
            text("DELETE FROM fact_order_items")
        )

        print("Cleared fact_order_items.")

        connection.execute(
            text("DELETE FROM fact_orders")
        )

        print("Cleared fact_orders.")

    print("Fact tables cleared successfully.")


# ============================================================
# CUSTOMER DIMENSION - SCD TYPE 2
# ============================================================

def load_customer_dimension(engine, customers):

    print("\nLoading dim_customer (SCD Type 2)...")

    customers = customers.copy()

    customer_columns = [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ]

    customers = customers[customer_columns]

    for column in customer_columns:
        customers[column] = customers[column].map(clean_string)

    if customers["customer_id"].isna().any():
        raise ValueError(
            "Customer dimension contains null customer IDs."
        )

    if customers["customer_id"].duplicated().any():
        raise ValueError(
            "Source customers contain duplicate customer IDs."
        )

    customers["attribute_hash"] = customers.apply(
        make_customer_hash,
        axis=1
    )

    run_time = datetime.now().replace(microsecond=0)

    with engine.begin() as connection:

        current_rows = connection.execute(
            text("""
                SELECT
                    customer_sk,
                    customer_id,
                    attribute_hash
                FROM dim_customer
                WHERE is_current = 1
            """)
        ).mappings().all()

        current = {
            row["customer_id"]: {
                "customer_sk": row["customer_sk"],
                "attribute_hash": row["attribute_hash"],
            }
            for row in current_rows
        }

        inserted = 0
        expired = 0
        unchanged = 0

        for row in customers.to_dict("records"):

            customer_id = row["customer_id"]
            existing = current.get(customer_id)

            if existing is not None:

                if existing["attribute_hash"] == row["attribute_hash"]:
                    unchanged += 1
                    continue

                connection.execute(
                    text("""
                        UPDATE dim_customer
                        SET effective_to = :effective_to,
                            is_current = 0
                        WHERE customer_sk = :customer_sk
                          AND is_current = 1
                    """),
                    {
                        "effective_to": run_time,
                        "customer_sk": existing["customer_sk"],
                    }
                )

                expired += 1

            connection.execute(
                text("""
                    INSERT INTO dim_customer (
                        customer_id,
                        customer_unique_id,
                        customer_zip_code_prefix,
                        customer_city,
                        customer_state,
                        attribute_hash,
                        effective_from,
                        effective_to,
                        is_current
                    )
                    VALUES (
                        :customer_id,
                        :customer_unique_id,
                        :customer_zip_code_prefix,
                        :customer_city,
                        :customer_state,
                        :attribute_hash,
                        :effective_from,
                        :effective_to,
                        1
                    )
                """),
                {
                    **row,
                    "effective_from": run_time,
                    "effective_to": FUTURE_DATE,
                }
            )

            inserted += 1

    customer_mapping = pd.read_sql(
        text("""
            SELECT customer_id, customer_sk
            FROM dim_customer
            WHERE is_current = 1
        """),
        engine
    )

    if customer_mapping["customer_id"].duplicated().any():
        raise ValueError(
            "Multiple current SCD2 customer records detected."
        )

    print(f"Inserted customer versions: {inserted:,}")
    print(f"Expired customer versions: {expired:,}")
    print(f"Unchanged customers: {unchanged:,}")
    print(
        f"Current customer records: {len(customer_mapping):,}"
    )

    return customer_mapping


# ============================================================
# GENERIC SIMPLE DIMENSION - SCD TYPE 1
# ============================================================

def load_simple_dimension(
    engine,
    dataframe,
    table_name,
    key_column,
    selected_columns
):

    print(f"\nLoading {table_name} (SCD Type 1)...")

    frame = dataframe[selected_columns].copy()

    for column in frame.columns:
        frame[column] = frame[column].map(clean_string)

    if frame[key_column].isna().any():
        raise ValueError(
            f"{table_name} has null natural keys."
        )

    frame = frame.drop_duplicates(
        subset=[key_column],
        keep="last"
    )

    with engine.begin() as connection:

        connection.execute(
            text(f"DELETE FROM {table_name}")
        )

    frame.to_sql(
        table_name,
        engine,
        if_exists="append",
        index=False,
        chunksize=2000,
        method="multi"
    )

    mapping = pd.read_sql(
        text(f"""
            SELECT
                {key_column},
                {table_name.replace("dim_", "")}_sk
            FROM {table_name}
        """),
        engine
    )

    print(
        f"Loaded {table_name}: {len(mapping):,} rows"
    )

    return mapping


# ============================================================
# PRODUCT DIMENSION - SCD TYPE 1
# ============================================================

def load_product_dimension(engine, products, translations):

    products = products.copy()
    translations = translations.copy()

    products["product_id"] = (
        products["product_id"].map(clean_string)
    )

    translations["product_category_name"] = (
        translations["product_category_name"].map(clean_string)
    )

    translations["product_category_name_english"] = (
        translations["product_category_name_english"].map(clean_string)
    )

    translations = translations.drop_duplicates(
        subset=["product_category_name"],
        keep="last"
    )

    products = products.merge(
        translations,
        on="product_category_name",
        how="left"
    )

    products["product_category_name_english"] = (
        products["product_category_name_english"].fillna("unknown")
    )

    products["product_category_name"] = (
        products["product_category_name"].fillna("not_provided")
    )

    numeric_columns = [
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ]

    for column in numeric_columns:

        products[column] = pd.to_numeric(
            products[column],
            errors="coerce"
        )

    products = products.rename(
        columns={
            "product_category_name_english": "product_category_english",
            "product_name_lenght": "product_name_length",
            "product_description_lenght": "product_description_length",
        }
    )

    selected = [
        "product_id",
        "product_category_name",
        "product_category_english",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ]

    mapping = load_simple_dimension(
        engine,
        products,
        "dim_product",
        "product_id",
        selected
    )

    return mapping


# ============================================================
# SELLER DIMENSION - SCD TYPE 1
# ============================================================

def load_seller_dimension(engine, sellers):

    sellers = sellers.copy()

    sellers = sellers.rename(
        columns={
            "seller_zip_code_prefix": "seller_zip_code_prefix",
            "seller_city": "seller_city",
            "seller_state": "seller_state",
        }
    )

    return load_simple_dimension(
        engine,
        sellers,
        "dim_seller",
        "seller_id",
        [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ]
    )


# ============================================================
# DATE DIMENSION
# ============================================================

def load_date_dimension(engine, orders, order_items):

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    values = []

    for column in date_columns:

        parsed = pd.to_datetime(
            orders[column],
            errors="coerce"
        )

        values.extend(
            parsed.dropna().dt.date.tolist()
        )

    shipping_dates = pd.to_datetime(
        order_items["shipping_limit_date"],
        errors="coerce"
    )

    values.extend(
        shipping_dates.dropna().dt.date.tolist()
    )

    if not values:
        raise ValueError(
            "No valid dates found in source data."
        )

    start_date = min(values)
    end_date = max(values)

    date_rows = [
        {
            "date_key": UNKNOWN_DATE_KEY,
            "full_date": None,
            "calendar_year": None,
            "calendar_quarter": None,
            "calendar_month": None,
            "month_name": "Unknown",
            "day_of_month": None,
            "day_of_week": None,
            "day_name": "Unknown",
            "is_weekend": 0,
        }
    ]

    current_date = start_date

    while current_date <= end_date:

        date_rows.append(
            {
                "date_key": int(
                    current_date.strftime("%Y%m%d")
                ),
                "full_date": current_date,
                "calendar_year": current_date.year,
                "calendar_quarter": (
                    (current_date.month - 1) // 3 + 1
                ),
                "calendar_month": current_date.month,
                "month_name": current_date.strftime("%B"),
                "day_of_month": current_date.day,
                "day_of_week": current_date.isoweekday(),
                "day_name": current_date.strftime("%A"),
                "is_weekend": int(
                    current_date.weekday() >= 5
                ),
            }
        )

        current_date += timedelta(days=1)

    with engine.begin() as connection:

        connection.execute(
            text("DELETE FROM dim_date")
        )

        connection.execute(
            text("""
                INSERT INTO dim_date (
                    date_key,
                    full_date,
                    calendar_year,
                    calendar_quarter,
                    calendar_month,
                    month_name,
                    day_of_month,
                    day_of_week,
                    day_name,
                    is_weekend
                )
                VALUES (
                    :date_key,
                    :full_date,
                    :calendar_year,
                    :calendar_quarter,
                    :calendar_month,
                    :month_name,
                    :day_of_month,
                    :day_of_week,
                    :day_name,
                    :is_weekend
                )
            """),
            date_rows
        )

    print(
        f"\nLoaded dim_date: {len(date_rows):,} rows"
    )


# ============================================================
# ORDERS FACT TABLE
# GRAIN: ONE ROW PER ORDER
# ============================================================

def build_order_fact(orders, customer_mapping, engine):

    print("\nBuilding fact_orders...")

    frame = orders.copy()

    frame = frame.merge(
        customer_mapping,
        on="customer_id",
        how="left",
        validate="many_to_one"
    )

    if frame["customer_sk"].isna().any():
        raise ValueError(
            "Some orders have no customer dimension match."
        )

    timestamp_columns = {
        "order_purchase_timestamp": "purchase_timestamp",
        "order_approved_at": "approved_timestamp",
        "order_delivered_carrier_date": "carrier_timestamp",
        "order_delivered_customer_date": "delivered_timestamp",
        "order_estimated_delivery_date": "estimated_delivery_timestamp",
    }

    for source_column, target_column in timestamp_columns.items():

        frame[target_column] = pd.to_datetime(
            frame[source_column],
            errors="coerce"
        )

    date_mapping = {
        "purchase_timestamp": "purchase_date_key",
        "approved_timestamp": "approved_date_key",
        "carrier_timestamp": "carrier_date_key",
        "delivered_timestamp": "delivered_date_key",
        "estimated_delivery_timestamp": "estimated_delivery_date_key",
    }

    for timestamp_column, key_column in date_mapping.items():

        frame[key_column] = (
            frame[timestamp_column].map(date_key)
        )

    frame["order_status"] = (
        frame["order_status"].map(clean_string)
    )

    frame["delivery_days"] = (
        frame["delivered_timestamp"]
        - frame["purchase_timestamp"]
    ).dt.total_seconds() / 86400

    frame["approval_to_carrier_days"] = (
        frame["carrier_timestamp"]
        - frame["approved_timestamp"]
    ).dt.total_seconds() / 86400

    frame["is_delivered"] = (
        frame["order_status"].eq("delivered")
    ).astype(int)

    frame["is_canceled"] = (
        frame["order_status"].eq("canceled")
    ).astype(int)

    output_columns = [
        "order_id",
        "customer_sk",
        "purchase_date_key",
        "approved_date_key",
        "carrier_date_key",
        "delivered_date_key",
        "estimated_delivery_date_key",
        "order_status",
        "purchase_timestamp",
        "approved_timestamp",
        "carrier_timestamp",
        "delivered_timestamp",
        "estimated_delivery_timestamp",
        "delivery_days",
        "approval_to_carrier_days",
        "is_delivered",
        "is_canceled",
    ]

    result = frame[output_columns].copy()

    if result["order_id"].duplicated().any():
        raise ValueError(
            "Duplicate order IDs found in fact_orders."
        )

    # Fact tables were already cleared in clear_fact_tables().
    # Do not delete them here because dimensions have been reloaded.

    result.to_sql(
        "fact_orders",
        engine,
        if_exists="append",
        index=False,
        chunksize=2000,
        method="multi"
    )

    order_mapping = pd.read_sql(
        text("""
            SELECT order_id, order_sk
            FROM fact_orders
        """),
        engine
    )

    print(
        f"Loaded fact_orders: {len(result):,} rows"
    )

    return order_mapping


# ============================================================
# ORDER ITEMS FACT TABLE
# GRAIN: ONE ROW PER ORDER_ID + ORDER_ITEM_ID
# ============================================================

def build_order_item_fact(
    order_items,
    order_mapping,
    product_mapping,
    seller_mapping,
    engine
):

    print("\nBuilding fact_order_items...")

    frame = order_items.copy()

    frame["order_item_id"] = pd.to_numeric(
        frame["order_item_id"],
        errors="coerce"
    )

    frame["price"] = pd.to_numeric(
        frame["price"],
        errors="coerce"
    )

    frame["freight_value"] = pd.to_numeric(
        frame["freight_value"],
        errors="coerce"
    )

    frame["shipping_limit_date"] = pd.to_datetime(
        frame["shipping_limit_date"],
        errors="coerce"
    )

    frame = frame.merge(
        order_mapping,
        on="order_id",
        how="left",
        validate="many_to_one"
    )

    frame = frame.merge(
        product_mapping,
        on="product_id",
        how="left",
        validate="many_to_one"
    )

    frame = frame.merge(
        seller_mapping,
        on="seller_id",
        how="left",
        validate="many_to_one"
    )

    required_keys = [
        "order_sk",
        "product_sk",
        "seller_sk",
        "order_item_id",
    ]

    for column in required_keys:

        if frame[column].isna().any():
            raise ValueError(
                f"Unmatched or invalid values in order-item key: {column}"
            )

    frame["shipping_limit_date_key"] = (
        frame["shipping_limit_date"].map(date_key)
    )

    frame["total_item_value"] = (
        frame["price"] + frame["freight_value"]
    )

    frame["quantity"] = 1

    output_columns = [
        "order_sk",
        "order_id",
        "order_item_id",
        "product_sk",
        "seller_sk",
        "shipping_limit_date_key",
        "price",
        "freight_value",
        "total_item_value",
        "quantity",
    ]

    result = frame[output_columns].copy()

    if result.duplicated(
        subset=["order_id", "order_item_id"]
    ).any():

        raise ValueError(
            "Duplicate order-item grain detected."
        )

    # fact_order_items was cleared before dimension reloads.

    result.to_sql(
        "fact_order_items",
        engine,
        if_exists="append",
        index=False,
        chunksize=2000,
        method="multi"
    )

    print(
        f"Loaded fact_order_items: {len(result):,} rows"
    )


# ============================================================
# WAREHOUSE VERIFICATION
# ============================================================

def verify_warehouse(engine):

    print("\nRunning warehouse verification...")

    checks = {}

    queries = {

        "customers": """
            SELECT COUNT(*)
            FROM dim_customer
            WHERE is_current = 1
        """,

        "products": """
            SELECT COUNT(*)
            FROM dim_product
        """,

        "sellers": """
            SELECT COUNT(*)
            FROM dim_seller
        """,

        "dates": """
            SELECT COUNT(*)
            FROM dim_date
        """,

        "orders": """
            SELECT COUNT(*)
            FROM fact_orders
        """,

        "order_items": """
            SELECT COUNT(*)
            FROM fact_order_items
        """,

        "duplicate_orders": """
            SELECT COUNT(*)
            FROM (
                SELECT order_id
                FROM fact_orders
                GROUP BY order_id
                HAVING COUNT(*) > 1
            ) x
        """,

        "duplicate_order_items": """
            SELECT COUNT(*)
            FROM (
                SELECT order_id, order_item_id
                FROM fact_order_items
                GROUP BY order_id, order_item_id
                HAVING COUNT(*) > 1
            ) x
        """,

        "unmatched_customers": """
            SELECT COUNT(*)
            FROM fact_orders f
            LEFT JOIN dim_customer d
              ON f.customer_sk = d.customer_sk
            WHERE d.customer_sk IS NULL
        """,

        "unmatched_products": """
            SELECT COUNT(*)
            FROM fact_order_items f
            LEFT JOIN dim_product d
              ON f.product_sk = d.product_sk
            WHERE d.product_sk IS NULL
        """,

        "unmatched_sellers": """
            SELECT COUNT(*)
            FROM fact_order_items f
            LEFT JOIN dim_seller d
              ON f.seller_sk = d.seller_sk
            WHERE d.seller_sk IS NULL
        """,
    }

    with engine.connect() as connection:

        for name, query in queries.items():

            checks[name] = connection.execute(
                text(query)
            ).scalar_one()

    print("\nWAREHOUSE COUNTS")

    for name, value in checks.items():

        print(f"{name}: {value:,}")

    failures = [
        name
        for name, value in checks.items()
        if (
            name.startswith("duplicate_")
            or name.startswith("unmatched_")
        )
        and value != 0
    ]

    if failures:

        raise ValueError(
            f"Warehouse verification failed: {failures}"
        )

    return checks


# ============================================================
# MAIN PIPELINE
# ============================================================

def main():

    print("=" * 60)
    print("PHASE 8 - MYSQL DATA WAREHOUSE BUILD")
    print("=" * 60)

    source_engine = get_mysql_engine("olist_source")

    warehouse_engine = get_mysql_engine(
        "olist_warehouse"
    )

    try:

        # ----------------------------------------------------
        # 1. READ SOURCE TABLES
        # ----------------------------------------------------

        data = read_source_tables(source_engine)

        # ----------------------------------------------------
        # 2. CLEAR FACT TABLES FIRST
        # ----------------------------------------------------

        clear_fact_tables(warehouse_engine)

        # ----------------------------------------------------
        # 3. LOAD CUSTOMER DIMENSION - SCD TYPE 2
        # ----------------------------------------------------

        customer_mapping = load_customer_dimension(
            warehouse_engine,
            data["customers"]
        )

        # ----------------------------------------------------
        # 4. LOAD PRODUCT DIMENSION - SCD TYPE 1
        # ----------------------------------------------------

        product_mapping = load_product_dimension(
            warehouse_engine,
            data["products"],
            data["product_category_translation"]
        )

        # ----------------------------------------------------
        # 5. LOAD SELLER DIMENSION - SCD TYPE 1
        # ----------------------------------------------------

        seller_mapping = load_seller_dimension(
            warehouse_engine,
            data["sellers"]
        )

        # ----------------------------------------------------
        # 6. LOAD DATE DIMENSION
        # ----------------------------------------------------

        load_date_dimension(
            warehouse_engine,
            data["orders"],
            data["order_items"]
        )

        # ----------------------------------------------------
        # 7. BUILD ORDERS FACT TABLE
        # ----------------------------------------------------

        order_mapping = build_order_fact(
            data["orders"],
            customer_mapping,
            warehouse_engine
        )

        # ----------------------------------------------------
        # 8. BUILD ORDER ITEMS FACT TABLE
        # ----------------------------------------------------

        build_order_item_fact(
            data["order_items"],
            order_mapping,
            product_mapping,
            seller_mapping,
            warehouse_engine
        )

        # ----------------------------------------------------
        # 9. VERIFY WAREHOUSE
        # ----------------------------------------------------

        checks = verify_warehouse(
            warehouse_engine
        )

        # ----------------------------------------------------
        # 10. SAVE EXECUTION REPORT
        # ----------------------------------------------------

        report = {
            "status": "SUCCESS",
            "executed_at": datetime.now().isoformat(),
            "warehouse": "olist_warehouse",
            "source": "olist_source",
            "counts": checks,
            "customer_dimension_strategy": "SCD Type 2",
            "product_dimension_strategy": "SCD Type 1",
            "seller_dimension_strategy": "SCD Type 1",
            "fact_orders_grain": "One row per order",
            "fact_order_items_grain": (
                "One row per order_id and order_item_id"
            ),
            "fact_deletion_order": [
                "fact_order_items",
                "fact_orders",
            ],
        }

        REPORT_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        report_path = (
            REPORT_DIR / "phase8_warehouse_report.json"
        )

        report_path.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8"
        )

        print("\n" + "=" * 60)
        print("PHASE 8 WAREHOUSE BUILD SUCCESSFUL")
        print(f"Report: {report_path}")
        print("=" * 60)

    finally:

        source_engine.dispose()
        warehouse_engine.dispose()


if __name__ == "__main__":
    main()
