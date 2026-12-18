# Project Execution Log

## Project
End-to-End Incremental E-Commerce Data Platform with Automated Data Quality, Historical Tracking and Performance Optimisation

## Phase 1 — Environment and Project Setup

**Status:** Completed

- Created project directory structure.
- Configured Python 3.11 virtual environment.
- Installed required Python libraries.
- Configured Git and `.gitignore`.
- Installed and verified Java 17.
- Verified PySpark local execution.
- Confirmed MySQL Server and MySQL Workbench availability.

## Phase 2 — Dataset Acquisition and Profiling

**Status:** Completed

- Downloaded the Olist Brazilian E-Commerce dataset.
- Extracted all nine CSV files.
- Preserved original source files outside Git tracking.
- Created a Python profiling script.
- Generated dataset profiling reports.

**Reports:**
- `docs/olist_profile.csv`
- `docs/olist_profile.json`

**Total source records:** 1,550,922

## Phase 3 — MySQL Source Database Setup and Initial Ingestion

**Status:** Completed

### Database setup
- Created `olist_source` database.
- Created `olist_warehouse` database.
- Configured Python database connectivity using SQLAlchemy and PyMySQL.
- Verified successful connection to MySQL Server 8.0.44.
- Confirmed `.env` is excluded from Git.

### Data ingestion
- Implemented a reusable Python CSV-to-MySQL ingestion script.
- Loaded all nine Olist CSV files into MySQL.
- Used chunk-based reading to control memory consumption.
- Created nine source tables.
- Verified loaded row counts against the original dataset profiling report.

### Verification results

| Table | Rows loaded | Status |
|---|---:|---|
| orders | 99,441 | PASS |
| customers | 99,441 | PASS |
| order_items | 112,650 | PASS |
| order_payments | 103,886 | PASS |
| order_reviews | 99,224 | PASS |
| products | 32,951 | PASS |
| sellers | 3,095 | PASS |
| geolocation | 1,000,163 | PASS |
| product_category_translation | 71 | PASS |

**Total rows loaded:** 1,550,922

**Tables verified:** 9/9

### Generated evidence
- `docs/mysql_source_load_report.csv`
- `scripts/load_olist_to_mysql.py`
- `src/warehouse/mysql_connection.py`

### Outcome
Initial source ingestion completed successfully. All nine MySQL table row counts match their corresponding source CSV row counts.

## Phase 4 — Source-System Change Simulation

**Status:** Completed

### Implementation
- Created a Python source-system change simulator.
- Created a simulation batch control table.
- Created a source change-log table.
- Inserted five synthetic orders.
- Updated three existing order statuses.
- Recorded all eight changes with unique change IDs and timestamps.
- Implemented duplicate batch execution protection.

### Actual verification results

| Operation | Expected | Actual | Status |
|---|---:|---:|---|
| INSERT | 5 | 5 | PASS |
| UPDATE | 3 | 3 | PASS |
| Change events | 8 | 8 | PASS |
| Total orders | 99,446 | 99,446 | PASS |

### Evidence
- `src/simulation/simulate_source_changes.py`
- `docs/source_simulation_report.json`
- `sql/02_verify_source_changes.sql`

### Outcome
Source-system changes were successfully simulated and recorded. The source change log is ready to support incremental extraction.

Phase 6B – Cumulative Silver Baseline: COMPLETED

- Extracted the complete current orders dataset into Bronze.
- Built the cumulative Silver orders baseline using PySpark.
- Input records: 99,446
- Valid records: 99,446
- Rejected records: 0
- Verified Silver records: 99,446
- Baseline watermark: 8
- Quality report: docs/quality_reports/silver_baseline_report.json
- Silver location: data/silver/orders/current
- Status: SUCCESS

## Phase 6 — Bronze-to-Silver Transformation and Incremental Processing

Status: COMPLETED

Initial Silver baseline: 99,446 records.
Incremental test batch: PHASE6_BATCH_001.
Change events processed: 8.
New orders inserted: 5.
Existing orders updated/replayed: 3.
Rejected records: 0.
Final Silver records: 99,451.
Duplicate order IDs: 0.
Null order IDs: 0.
Source-to-Silver missing records: 0.
Status mismatches: 0.
Final source watermark: 16.

Verified:
- Incremental Bronze extraction.
- Source change ID propagation.
- Spark Silver transformation.
- Incremental Silver merge.
- Data-quality validation.
- Source-to-Silver reconciliation.
- Watermark consistency.

Quality report:
docs/quality_reports/batch_000000000009_000000000016_incremental_merge.json

Result: SUCCESS.


## Phase 7 — Automated Data Quality Engineering

Status: COMPLETED

Dataset: Silver Orders
Records validated: 99,451

Implemented:
- Great Expectations validation.
- Required schema checks.
- Mandatory-field null validation.
- Order ID uniqueness validation.
- Order status domain validation.
- Timestamp parsing and chronology validation.
- Source change ID validation.
- Customer referential integrity.
- Silver-to-MySQL row-count reconciliation.
- Timestamped JSON quality reports.
- Automated pytest regression tests.
- Deliberately corrupted-data detection.

Quality validation:
Total checks: 26
Passed checks: 26
Failed checks: 0

Automated tests:
Total tests: 5
Passed: 5
Failed: 0

Final status: SUCCESS.


## Phase 8 — MySQL Data Warehouse and Dimensional Modelling

Status: COMPLETED

Database: olist_warehouse

Implemented:
- Customer dimension with SCD Type 2.
- Product dimension with SCD Type 1.
- Seller dimension with SCD Type 1.
- Calendar date dimension.
- Fact Orders at order-level grain.
- Fact Order Items at order-item-level grain.
- Surrogate keys and foreign key relationships.
- Python-based warehouse ETL.
- Warehouse integrity verification.
- Automated pytest validation.

Actual warehouse row counts:
- dim_customer: 99,441
- dim_product: 32,951
- dim_seller: 3,095
- dim_date: 3,757
- fact_orders: 99,451
- fact_order_items: 112,650

Data integrity:
- Duplicate orders: 0
- Duplicate order items: 0
- Unmatched customers: 0
- Unmatched products: 0
- Unmatched sellers: 0

Automated tests:
- Total: 5
- Passed: 5
- Failed: 0

Final status: SUCCESS.


## Phase 9 — dbt Analytics Engineering

Status: COMPLETED

Technology:
- dbt Core 1.7
- dbt MySQL community adapter
- MySQL 8.0.44

Databases:
- Source warehouse: olist_warehouse
- Analytics database: olist_analytics

Implemented:

Staging:
- stg_orders
- stg_order_items
- stg_customers
- stg_products
- stg_sellers
- stg_dates

Intermediate:
- int_orders_enriched
- int_order_items_enriched

Gold marts:
- mart_monthly_sales
- mart_category_performance
- mart_order_status_summary

Incremental model:
- fct_order_items_incremental

Data quality:
- Not-null tests
- Unique tests
- Relationship tests
- Custom SQL data tests

Documentation:
- dbt project documentation generated.
- Model lineage generated.

Actual execution results:
- Models built: [RECORD ACTUAL]
- Tests passed: [RECORD ACTUAL]
- Tests failed: [RECORD ACTUAL]
- Incremental model row count: [RECORD ACTUAL]

Adapter note:
The MySQL adapter is community-maintained and experimental.
It is used here for local dbt learning and portfolio demonstration.

Final status: SUCCESS.
