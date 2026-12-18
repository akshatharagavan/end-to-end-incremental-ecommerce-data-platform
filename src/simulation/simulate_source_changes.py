
from datetime import datetime, timezone
import json
from pathlib import Path

from sqlalchemy import text

from src.warehouse.mysql_connection import get_mysql_engine


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DOCS_DIR = PROJECT_ROOT / "docs"

BATCH_ID = "PHASE11_POSITIVE_001"
NEW_ORDER_COUNT = 5
UPDATE_ORDER_COUNT = 3

ENGINE = get_mysql_engine("olist_source")


def create_control_tables(connection):
    connection.execute(text("""
        CREATE TABLE IF NOT EXISTS simulation_batches (
            batch_id VARCHAR(100) PRIMARY KEY,
            created_at DATETIME(6) NOT NULL
        )
    """))

    connection.execute(text("""
        CREATE TABLE IF NOT EXISTS source_change_log (
            change_id BIGINT AUTO_INCREMENT PRIMARY KEY,
            batch_id VARCHAR(100) NOT NULL,
            entity_type VARCHAR(50) NOT NULL,
            entity_id VARCHAR(100) NOT NULL,
            operation VARCHAR(10) NOT NULL,
            changed_at DATETIME(6) NOT NULL,
            INDEX idx_changed_at (changed_at),
            INDEX idx_entity (entity_type, entity_id)
        )
    """))


def main():
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    report = {
        "batch_id": BATCH_ID,
        "created_at_utc": None,
        "new_orders": [],
        "updated_orders": [],
        "status": "NOT_STARTED",
    }

    try:
        with ENGINE.begin() as connection:
            create_control_tables(connection)

            # Prevent accidental duplicate execution of this batch.
            existing_batch = connection.execute(
                text("""
                    SELECT batch_id
                    FROM simulation_batches
                    WHERE batch_id = :batch_id
                """),
                {"batch_id": BATCH_ID},
            ).first()

            if existing_batch:
                print(
                    f"Batch {BATCH_ID} has already been executed."
                )
                print("No additional changes were made.")
                return

            now = datetime.now(timezone.utc).replace(tzinfo=None)
            report["created_at_utc"] = now.isoformat()

            connection.execute(
                text("""
                    INSERT INTO simulation_batches
                    (batch_id, created_at)
                    VALUES (:batch_id, :created_at)
                """),
                {
                    "batch_id": BATCH_ID,
                    "created_at": now,
                },
            )

            # Find a source row to use as a template for synthetic orders.
            template = connection.execute(
                text("""
                    SELECT customer_id
                    FROM orders
                    WHERE customer_id IS NOT NULL
                    LIMIT 1
                """)
            ).mappings().first()

            if not template:
                raise RuntimeError(
                    "No existing customer_id found in orders."
                )

            customer_id = template["customer_id"]

            # Create five clearly identifiable synthetic orders.
            for number in range(1, NEW_ORDER_COUNT + 1):
                order_id = (
                    f"SIMPHASE11POS001ORDER{number:03d}"
                )

                purchase_timestamp = (
                    now.strftime("%Y-%m-%d %H:%M:%S")
                )

                connection.execute(
                    text("""
                        INSERT INTO orders (
                            order_id,
                            customer_id,
                            order_status,
                            order_purchase_timestamp,
                            order_approved_at,
                            order_delivered_carrier_date,
                            order_delivered_customer_date,
                            order_estimated_delivery_date
                        )
                        VALUES (
                            :order_id,
                            :customer_id,
                            'created',
                            :purchase_timestamp,
                            NULL,
                            NULL,
                            NULL,
                            NULL
                        )
                    """),
                    {
                        "order_id": order_id,
                        "customer_id": customer_id,
                        "purchase_timestamp": purchase_timestamp,
                    },
                )

                connection.execute(
                    text("""
                        INSERT INTO source_change_log (
                            batch_id,
                            entity_type,
                            entity_id,
                            operation,
                            changed_at
                        )
                        VALUES (
                            :batch_id,
                            'orders',
                            :entity_id,
                            'INSERT',
                            :changed_at
                        )
                    """),
                    {
                        "batch_id": BATCH_ID,
                        "entity_id": order_id,
                        "changed_at": now,
                    },
                )

                report["new_orders"].append(order_id)

            # Select three eligible existing orders for status updates.
            candidates = connection.execute(
                text("""
                    SELECT order_id, order_status
                    FROM orders
                    WHERE order_status IN (
                        'processing',
                        'shipped',
                        'invoiced',
                        'approved'
                    )
                    ORDER BY order_id
                    LIMIT :limit
                    FOR UPDATE
                """),
                {"limit": UPDATE_ORDER_COUNT},
            ).mappings().all()

            for candidate in candidates:
                order_id = candidate["order_id"]
                old_status = candidate["order_status"]

                connection.execute(
                    text("""
                        UPDATE orders
                        SET order_status = 'delivered'
                        WHERE order_id = :order_id
                    """),
                    {"order_id": order_id},
                )

                connection.execute(
                    text("""
                        INSERT INTO source_change_log (
                            batch_id,
                            entity_type,
                            entity_id,
                            operation,
                            changed_at
                        )
                        VALUES (
                            :batch_id,
                            'orders',
                            :entity_id,
                            'UPDATE',
                            :changed_at
                        )
                    """),
                    {
                        "batch_id": BATCH_ID,
                        "entity_id": order_id,
                        "changed_at": now,
                    },
                )

                report["updated_orders"].append({
                    "order_id": order_id,
                    "previous_status": old_status,
                    "new_status": "delivered",
                })

        # The database transaction has committed successfully.
        report["status"] = "SUCCESS"

        report_path = DOCS_DIR / "source_simulation_report.json"

        with open(report_path, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        print("\n" + "=" * 60)
        print("SOURCE DATA SIMULATION COMPLETED")
        print("=" * 60)

        print("Batch ID:", BATCH_ID)
        print("New orders:", len(report["new_orders"]))
        print("Updated orders:", len(report["updated_orders"]))
        print(
            "Change events:",
            len(report["new_orders"]) +
            len(report["updated_orders"]),
        )
        print("Report:", report_path)

    finally:
        ENGINE.dispose()


if __name__ == "__main__":
    main()
