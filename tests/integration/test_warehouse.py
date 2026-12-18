
import pytest
from sqlalchemy import text

from src.warehouse.mysql_connection import get_mysql_engine


pytestmark = pytest.mark.integration


def test_warehouse_fact_orders_count():
    engine = get_mysql_engine("olist_warehouse")
    try:
        with engine.connect() as connection:
            count = connection.execute(
                text("SELECT COUNT(*) FROM fact_orders")
            ).scalar_one()

        assert count == 99456
    finally:
        engine.dispose()


def test_warehouse_order_items_count():
    engine = get_mysql_engine("olist_warehouse")
    try:
        with engine.connect() as connection:
            count = connection.execute(
                text("SELECT COUNT(*) FROM fact_order_items")
            ).scalar_one()

        assert count == 112650
    finally:
        engine.dispose()


def test_no_duplicate_orders():
    engine = get_mysql_engine("olist_warehouse")
    try:
        with engine.connect() as connection:
            duplicates = connection.execute(text("""
                SELECT COUNT(*)
                FROM (
                    SELECT order_id
                    FROM fact_orders
                    GROUP BY order_id
                    HAVING COUNT(*) > 1
                ) AS duplicate_orders
            """)).scalar_one()

        assert duplicates == 0
    finally:
        engine.dispose()


def test_no_duplicate_order_items():
    engine = get_mysql_engine("olist_warehouse")
    try:
        with engine.connect() as connection:
            duplicates = connection.execute(text("""
                SELECT COUNT(*)
                FROM (
                    SELECT order_id, order_item_id
                    FROM fact_order_items
                    GROUP BY order_id, order_item_id
                    HAVING COUNT(*) > 1
                ) AS duplicate_items
            """)).scalar_one()

        assert duplicates == 0
    finally:
        engine.dispose()


def test_all_fact_orders_have_customers():
    engine = get_mysql_engine("olist_warehouse")
    try:
        with engine.connect() as connection:
            unmatched = connection.execute(text("""
                SELECT COUNT(*)
                FROM fact_orders
                WHERE customer_sk IS NULL
            """)).scalar_one()

        assert unmatched == 0
    finally:
        engine.dispose()
