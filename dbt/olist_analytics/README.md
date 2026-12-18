
# Olist Analytics — dbt Project

## Overview

This project implements the analytics engineering layer
of the Olist e-commerce data platform using dbt and MySQL.

## Source

The dbt project reads from the MySQL database:

- olist_warehouse

## Target

The dbt project builds analytical models in:

- olist_analytics

## Model layers

### Staging
- stg_orders
- stg_order_items
- stg_customers
- stg_products
- stg_sellers
- stg_dates

### Intermediate
- int_orders_enriched
- int_order_items_enriched

### Marts
- mart_monthly_sales
- mart_category_performance
- mart_order_status_summary
- fct_order_items_incremental

## Data quality

- Not-null tests
- Unique-key tests
- Relationship tests
- Custom SQL data tests

## Incremental strategy

The order-item incremental model uses the natural
business key:

(order_id, order_item_id)

It is append-only and assumes existing order-item
business events are immutable. Corrections require
a full refresh.
