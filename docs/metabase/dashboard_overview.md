
# Phase 12 - Metabase BI Dashboard

## Objective

Build a business intelligence layer on top of the
Olist MySQL data warehouse using Metabase.

## Architecture

Olist Source MySQL
    -> Incremental ELT Pipeline
    -> Bronze Parquet
    -> Spark Silver
    -> MySQL Data Warehouse
    -> Metabase BI Dashboard

## Database

- Database: olist_warehouse
- BI Tool: Metabase
- Connection: MySQL
- Access: Dedicated read-only account

## Dashboard

Olist E-Commerce Analytics Dashboard

### KPIs
- Total Orders
- Product Revenue
- Average Order Value

### Visualisations
- Monthly Product Revenue
- Monthly Order Trend
- Order Status Distribution
- Top Product Categories
- Top Products
- Customer Distribution by State
- Seller Performance
- Freight vs Product Value
- Monthly Business Summary

### Filters
- Purchase Date
- Order Status
- Customer State

## Data Modelling

- fact_orders: order-level facts
- fact_order_items: order-item-level facts
- dim_customer: SCD Type 2
- dim_product: product attributes
- dim_seller: seller attributes
- dim_date: calendar attributes

## Security

Metabase connects through a dedicated MySQL account
with SELECT-only access to olist_warehouse.

## Validation

Dashboard KPIs are reconciled against MySQL warehouse
queries. The dashboard is a read-only consumption layer.

## Limitations

This is a local development and portfolio implementation.
Metabase uses MySQL as its analytical source; it does not
represent a production Redshift deployment.
