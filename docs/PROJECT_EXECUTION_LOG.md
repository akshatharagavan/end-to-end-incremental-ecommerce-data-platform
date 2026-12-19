# **Project Execution Log**

## **Project information**

**Project name:** End-to-End Incremental E-Commerce Data Platform

**Project scope:** Incremental data ingestion, distributed processing, automated data quality, historical tracking, dimensional warehousing, analytics engineering, workflow orchestration and performance optimisation.

**Implementation:** Local-first Data Engineering platform

**Dataset:** Olist Brazilian E-Commerce Public Dataset

**Primary language:** Python and SQL

**Project status:** Core implementation and validation completed

**Execution environment:** Windows, WSL Ubuntu, MySQL and Docker

## **Phase 1 — Environment and Project Setup**

**Status:** COMPLETED

### **Objective**

Establish a reproducible local development environment for implementing and testing the complete data engineering platform.

### **Implementation**

- Created the project directory structure for ingestion, transformation, quality validation, warehousing, orchestration, analytics and testing.
- Configured Python 3.11 virtual environments for project development and dbt.
- Installed project dependencies for Python-based data processing and database connectivity.
- Configured Git for source control.
- Created `.gitignore` to exclude credentials, generated datasets, virtual environments and runtime artifacts.
- Installed Java 17 for local PySpark execution.
- Configured Hadoop filesystem utilities for Spark file operations on Windows.
- Installed and verified MySQL Server and MySQL Workbench.
- Configured WSL Ubuntu for Apache Airflow execution.
- Installed Docker Desktop for containerised testing.

### **Environment verification**

| Component      | Verification                            |
| -------------- | --------------------------------------- |
| Python 3.11    | Functional                              |
| Java 17        | Functional                              |
| PySpark        | Local execution verified                |
| MySQL Server   | Connection verified                     |
| Git            | Configured                              |
| WSL Ubuntu     | Functional                              |
| Apache Airflow | Local environment configured            |
| Docker Desktop | Container execution verified            |
| dbt            | Separate virtual environment configured |

### **Engineering decisions**

- Used separate Python environments to reduce dependency conflicts.
- Used WSL for Airflow rather than running the scheduler directly on Windows.
- Restricted processing concurrency to accommodate the development machine's memory and CPU resources.
- Kept generated data and local credentials outside Git tracking.

## **Phase 2 — Dataset Acquisition and Profiling**

**Status:** COMPLETED

### **Objective**

Acquire and profile the Olist dataset to understand source-table sizes, relationships, data types and processing requirements.

### **Implementation**

- Downloaded the Olist Brazilian E-Commerce Public Dataset.
- Extracted all nine source CSV files.
- Preserved original source files outside Git tracking.
- Implemented a Python-based profiling process.
- Generated CSV and JSON profiling reports.
- Identified the transactional and descriptive tables required for warehouse modelling.
- Established source record counts for subsequent ingestion verification.

### **Source dataset inventory**

| Source table                   | Records       |
| ------------------------------ | ------------- |
| `orders`                       | 99,441        |
| `customers`                    | 99,441        |
| `order_items`                  | 112,650       |
| `order_payments`               | 103,886       |
| `order_reviews`                | 99,224        |
| `products`                     | 32,951        |
| `sellers`                      | 3,095         |
| `geolocation`                  | 1,000,163     |
| `product_category_translation` | 71            |
| **Total**                      | **1,550,922** |

### **Generated evidence**

- `docs/olist_profile.csv`
- `docs/olist_profile.json`

## **Phase 3 — MySQL Source Database Setup and Initial Ingestion**

**Status:** COMPLETED

### **Objective**

Load the original Olist datasets into a relational source database and establish the database infrastructure required for incremental processing.

### **Database setup**

- Created the `olist_source` database.
- Created the `olist_warehouse` database.
- Configured Python database connectivity using SQLAlchemy and PyMySQL.
- Verified connectivity to MySQL Server 8.0.44.
- Configured local database credentials through environment variables.
- Excluded `.env` from Git tracking.

### **Data ingestion implementation**

- Implemented a reusable CSV-to-MySQL ingestion script.
- Used chunk-based CSV reading to control memory consumption.
- Loaded all nine Olist source tables.
- Compared MySQL record counts against the original profiling reports.
- Generated a source ingestion verification report.

### **Verification results**

| Table                          | Rows loaded   | Status   |
| ------------------------------ | ------------- | -------- |
| `orders`                       | 99,441        | PASS     |
| `customers`                    | 99,441        | PASS     |
| `order_items`                  | 112,650       | PASS     |
| `order_payments`               | 103,886       | PASS     |
| `order_reviews`                | 99,224        | PASS     |
| `products`                     | 32,951        | PASS     |
| `sellers`                      | 3,095         | PASS     |
| `geolocation`                  | 1,000,163     | PASS     |
| `product_category_translation` | 71            | PASS     |
| **Total**                      | **1,550,922** | **PASS** |

### **Generated evidence**

- `docs/mysql_source_load_report.csv`
- `scripts/load_olist_to_mysql.py`
- `src/warehouse/mysql_connection.py`

## **Phase 4 — Source-System Change Simulation**

**Status:** COMPLETED

### **Objective**

Simulate realistic source-system changes so that the platform can process newly inserted and updated records incrementally.

### **Implementation**

- Created a Python-based source change simulator.
- Created a simulation batch control table.
- Created a source change-log table.
- Implemented deterministic change generation using a fixed random seed.
- Inserted five synthetic orders.
- Updated three existing order statuses.
- Recorded changes with unique change IDs and timestamps.
- Implemented duplicate batch execution protection.

### **Actual verification results**

| Operation     | Expected | Actual | Status |
| ------------- | -------- | ------ | ------ |
| INSERT        | 5        | 5      | PASS   |
| UPDATE        | 3        | 3      | PASS   |
| Change events | 8        | 8      | PASS   |
| Total orders  | 99,446   | 99,446 | PASS   |

### **Change tracking**

The source change log provides a monotonically increasing change ID that supports watermark-based extraction.

Each recorded event identifies a source change and allows the extraction process to determine which changes have not yet been processed.

### **Generated evidence**

- `src/simulation/simulate_source_changes.py`
- `docs/source_simulation_report.json`
- `sql/02_verify_source_changes.sql`

## **Phase 5 — Incremental Extraction and Bronze Storage**

**Status:** COMPLETED

### **Objective**

Implement change-based extraction that processes new source events without repeatedly extracting the entire orders dataset.

### **Implementation**

- Implemented incremental extraction using source change IDs.
- Implemented persistent watermark tracking.
- Extracted source changes beyond the previously processed watermark.
- Stored incremental events in Parquet format.
- Maintained Bronze-layer baseline and incremental snapshot storage.
- Generated extraction reports for individual batches.
- Preserved source change identifiers for downstream processing.
- Implemented no-change detection.

### **Bronze storage design**

| Storage component     | Purpose                                  |
| --------------------- | ---------------------------------------- |
| Baseline              | Initial complete source dataset          |
| Incremental events    | New and updated source records           |
| Incremental snapshots | Batch-specific extracted data            |
| Extraction reports    | Batch metadata and execution results     |
| Watermark             | Tracks the processed source change range |

### **Initial incremental extraction**

| Metric                  | Result  |
| ----------------------- | ------- |
| Starting watermark      | 0       |
| Ending watermark        | 8       |
| Change events extracted | 8       |
| Insert events           | 5       |
| Update events           | 3       |
| Extraction status       | SUCCESS |

### **Verification**

- Source change IDs were preserved.
- Extracted events were written to Bronze storage.
- Batch-level extraction results were recorded.
- Watermark progression was verified.
- Repeated extraction with no new changes was supported.

## **Phase 6A — PySpark Transformation and Silver Processing**

**Status:** COMPLETED

### **Objective**

Implement a Spark-based transformation layer for preparing extracted order records for downstream analytical processing.

### **Implementation**

- Configured local PySpark execution.
- Implemented Bronze-to-Silver transformation logic.
- Read extracted Parquet datasets using Spark.
- Applied schema and data-type validation.
- Standardised order records for downstream processing.
- Implemented duplicate detection and handling.
- Separated valid and invalid records.
- Implemented incremental merge logic for the current Silver dataset.
- Generated transformation and validation reports.

### **Processing workflow**

```mermaid
flowchart LR
    A[Bronze Parquet] --> B[PySpark Read]
    B --> C[Schema Validation]
    C --> D[Transformation]
    D --> E[Data Quality Checks]
    E -->|Valid| F[Silver Merge]
    E -->|Invalid| G[Quarantine]
```

### **Engineering considerations**

- Spark execution was configured for local resource constraints.
- Transformation logic was separated from source extraction.
- Invalid records were isolated from valid Silver data.
- Incremental processing was designed to update the current dataset rather than rebuild it for every batch.

## **Phase 6B — Cumulative Silver Baseline**

**Status:** COMPLETED

### **Objective**

Establish a complete, validated Silver orders dataset that can serve as the starting point for subsequent incremental merges.

### **Implementation**

- Extracted the complete current orders dataset into Bronze.
- Built the cumulative Silver orders baseline using PySpark.
- Validated transformed records.
- Verified the Silver dataset record count.
- Established the baseline watermark.

### **Actual verification results**

| Metric                  | Result |
| ----------------------- | ------ |
| Input records           | 99,446 |
| Valid records           | 99,446 |
| Rejected records        | 0      |
| Verified Silver records | 99,446 |
| Baseline watermark      | 8      |

### **Generated evidence**

- `docs/quality_reports/silver_baseline_report.json`
- `data/silver/orders/current`

## **Phase 6C — Incremental Silver Merge and Reconciliation**

**Status:** COMPLETED

### **Objective**

Validate that subsequent source changes can be merged into the existing Silver dataset without introducing duplicate orders or losing existing records.

### **Implementation**

- Executed the `PHASE6_BATCH_001` source change simulation.
- Extracted the next incremental change range.
- Transformed the extracted records using PySpark.
- Merged new orders into the current Silver dataset.
- Applied updates to existing orders.
- Validated the merged dataset.
- Reconciled source and Silver records.
- Verified watermark consistency.

### **Actual execution results**

| Metric                  | Result |
| ----------------------- | ------ |
| Initial Silver records  | 99,446 |
| Change events processed | 8      |
| New orders inserted     | 5      |
| Existing orders updated | 3      |
| Rejected records        | 0      |
| Final Silver records    | 99,451 |
| Starting watermark      | 8      |
| Final watermark         | 16     |

### **Reconciliation results**

| Validation                       | Result |
| -------------------------------- | ------ |
| Duplicate order IDs              | 0      |
| Null order IDs                   | 0      |
| Source-to-Silver missing records | 0      |
| Status mismatches                | 0      |

### **Verified capabilities**

- Incremental Bronze extraction.
- Source change ID propagation.
- Spark Silver transformation.
- Incremental Silver merge.
- Data quality validation.
- Source-to-Silver reconciliation.
- Watermark consistency.

### **Generated evidence**

`docs/quality_reports/batch_000000000009_000000000016_incremental_merge.json`

## **Phase 7 — Automated Data Quality Engineering**

**Status:** COMPLETED

### **Objective**

Implement automated data quality checks to prevent invalid, inconsistent or incomplete records from reaching the analytical warehouse.

### **Dataset**

Silver orders dataset

**Validated records:** 99,451 at the recorded Phase 7 execution snapshot.

### **Implementation**

- Integrated Great Expectations and custom validation logic.
- Implemented required schema checks.
- Implemented mandatory-field null validation.
- Implemented order ID uniqueness validation.
- Validated order status domains.
- Implemented timestamp parsing and chronology validation.
- Validated source change IDs.
- Implemented customer referential integrity checks.
- Implemented Silver-to-MySQL record-count reconciliation.
- Generated JSON quality reports.
- Implemented automated pytest regression tests.
- Tested deliberately corrupted data to verify invalid-record detection.

### **Data quality validation results**

| Metric        | Result |
| ------------- | ------ |
| Total checks  | 26     |
| Passed checks | 26     |
| Failed checks | 0      |
| Pass rate     | 100%   |

### **Automated test results**

| Metric      | Result |
| ----------- | ------ |
| Total tests | 5      |
| Passed      | 5      |
| Failed      | 0      |

### **Validation categories**

| Category              | Validation purpose                         |
| --------------------- | ------------------------------------------ |
| Schema                | Required columns and expected structure    |
| Completeness          | Mandatory-field null checks                |
| Uniqueness            | Duplicate order ID detection               |
| Validity              | Accepted order status values               |
| Temporal integrity    | Timestamp parsing and chronology           |
| Change tracking       | Source change ID validation                |
| Referential integrity | Customer relationship validation           |
| Reconciliation        | Source and Silver record-count consistency |

### **Reliability improvements**

- Used synthetic DataFrames for isolated regression testing.
- Reduced dependence on the full local dataset during unit tests.
- Separated invalid records for inspection.
- Preserved machine-readable quality results for execution auditing.

## **Phase 8 — MySQL Data Warehouse and Dimensional Modelling**

**Status:** COMPLETED

### **Objective**

Build a dimensional warehouse that supports analytical queries, historical tracking and downstream business reporting.

### **Database**

`olist_warehouse`

### **Implementation**

- Created fact and dimension tables.
- Implemented a customer dimension with SCD Type 2 handling.
- Implemented product and seller dimensions with SCD Type 1 handling.
- Created a calendar date dimension.
- Implemented order-level fact storage.
- Implemented order-item-level fact storage.
- Configured surrogate keys and foreign key relationships.
- Implemented Python-based warehouse loading.
- Implemented warehouse integrity verification.
- Added automated pytest integration tests.

### **Dimensional model**

```mermaid
flowchart LR
    dim_customer --> fact_orders
    dim_date --> fact_orders
    fact_orders --> fact_order_items
    dim_date --> fact_order_items
    dim_product --> fact_order_items
    dim_seller --> fact_order_items
```

### **Table grain**

| Table              | Grain                                           |
| ------------------ | ----------------------------------------------- |
| `dim_customer`     | Customer dimension record or historical version |
| `dim_product`      | Product                                         |
| `dim_seller`       | Seller                                          |
| `dim_date`         | Calendar date                                   |
| `fact_orders`      | Order                                           |
| `fact_order_items` | Order item                                      |

### **Slowly Changing Dimensions**

#### **SCD Type 1**

Implemented for product and seller dimensions.

- Updates tracked attributes without retaining previous attribute values.
- Supports maintenance of current descriptive information.

#### **SCD Type 2**

Implemented for the customer dimension.

- Preserves historical dimension versions when tracked attributes change.
- Supports historical analysis through dimension versioning.
- Uses surrogate keys to distinguish dimension records.

### **Initial warehouse verification**

| Table              | Recorded rows |
| ------------------ | ------------- |
| `dim_customer`     | 99,441        |
| `dim_product`      | 32,951        |
| `dim_seller`       | 3,095         |
| `dim_date`         | 3,757         |
| `fact_orders`      | 99,451        |
| `fact_order_items` | 112,650       |

### **Data integrity verification**

| Validation            | Result |
| --------------------- | ------ |
| Duplicate orders      | 0      |
| Duplicate order items | 0      |
| Unmatched customers   | 0      |
| Unmatched products    | 0      |
| Unmatched sellers     | 0      |

### **Automated integration tests**

| Metric      | Result |
| ----------- | ------ |
| Total tests | 5      |
| Passed      | 5      |
| Failed      | 0      |

### **Warehouse backup**

A warehouse backup was created before integrating Airflow orchestration.

`D:\DataEngineering\Backups\olist_warehouse_before_airflow.sql`

## **Phase 9 — dbt Analytics Engineering**

**Status:** COMPLETED

### **Objective**

Build a modular analytics transformation layer using dbt, with tested staging, intermediate and business-facing analytical models.

### **Technology**

- dbt Core 1.7.20
- dbt MySQL adapter 1.7.0a1
- MySQL Server 8.0.44
- Python 3.11

### **Databases**

| Database          | Purpose                      |
| ----------------- | ---------------------------- |
| `olist_warehouse` | Source dimensional warehouse |
| `olist_analytics` | dbt analytical models        |

### **Implementation**

- Configured a dedicated dbt Python environment.
- Configured MySQL connectivity through `profiles.yml`.
- Used environment variables for database credentials.
- Defined warehouse sources.
- Implemented staging models.
- Implemented intermediate enrichment models.
- Implemented business-facing marts.
- Implemented an incremental fact model.
- Configured schema and custom SQL tests.
- Verified model lineage through the dbt dependency graph.

### **Staging models**

- `stg_orders`
- `stg_order_items`
- `stg_customers`
- `stg_products`
- `stg_sellers`
- `stg_dates`

### **Intermediate models**

- `int_orders_enriched`
- `int_order_items_enriched`

### **Analytical marts**

- `mart_monthly_sales`
- `mart_category_performance`
- `mart_order_status_summary`

### **Incremental model**

- `fct_order_items_incremental`

### **dbt validation**

Executed:

```
dbt debug
```

Recorded connection verification:

```
Connection test: [OK connection ok]
All checks passed!
```

Executed:

```
dbt build
```

### **Recorded build results**

| Metric                               | Result  |
| ------------------------------------ | ------- |
| Models                               | 12      |
| Tests                                | 25      |
| Sources                              | 6       |
| Successful model and test executions | 37      |
| Failed executions                    | 0       |
| Incremental fact model rows          | 112,650 |
| Earlier `stg_orders` snapshot        | 99,451  |

### **Data quality tests**

- Not-null tests.
- Unique-key tests.
- Relationship tests.
- Custom SQL data tests.

### **Documentation and lineage**

- Model builds, tests and model lineage worked as expected.
- `dbt docs generate` encountered a MySQL adapter compatibility limitation involving multiple information schemas, so the automated documentation catalog was not produced.
- The working dbt models and successful build results were preserved.

### **Adapter limitation**

The project uses a community-maintained experimental MySQL adapter. The adapter is suitable for this local portfolio implementation, but its compatibility and support limitations should be considered before production adoption.

## **Phase 10 — Apache Airflow Pipeline Orchestration**

**Status:** COMPLETED

### **Objective**

Orchestrate the incremental data pipeline through a scheduled workflow with explicit task dependencies and conditional execution.

### **Environment**

- WSL Ubuntu 24.04
- Apache Airflow 3.4.1
- Python 3.12
- LocalExecutor
- MySQL-backed Airflow metadata database

### **Implementation**

- Configured a dedicated Airflow environment.
- Configured the Airflow metadata database.
- Created the incremental pipeline DAG.
- Integrated pipeline execution stages with Airflow.
- Implemented task dependencies.
- Implemented conditional execution for positive-data and no-change runs.
- Restricted concurrency to manage local resource usage.
- Verified scheduler health.
- Verified DAG import status.
- Executed incremental and no-change pipeline runs.

### **DAG**

`olist_incremental_pipeline`

### **Orchestration workflow**

```mermaid
flowchart TD
    A[Start Pipeline] --> B[Incremental Extraction]
    B --> C{New Changes?}
    C -->|Yes| D[PySpark Transformation]
    D --> E[Data Quality Validation]
    E --> F[Warehouse Loading]
    F --> G[dbt Analytics]
    G --> H[Complete]
    C -->|No| I[Skip Processing]
    I --> H
```

### **Runtime configuration**

| Setting                      | Value             |
| ---------------------------- | ----------------- |
| Executor                     | LocalExecutor     |
| Parallelism                  | 1                 |
| Maximum active tasks per DAG | 1                 |
| Metadata database            | MySQL             |
| DAG import errors            | 0 at verification |

### **Execution verification**

| Scenario                          | Result                    |
| --------------------------------- | ------------------------- |
| Scheduler health check            | Passed                    |
| DAG import validation             | Passed                    |
| Positive-data pipeline run        | Successful                |
| No-change pipeline run            | Successful                |
| Unnecessary downstream processing | Skipped on no-change path |

### **Latest recorded incremental batch**

| Metric                                | Result |
| ------------------------------------- | ------ |
| Starting watermark                    | 16     |
| Ending watermark                      | 24     |
| Change events                         | 8      |
| Source orders after simulated changes | 99,456 |

### **Troubleshooting**

**Problem:** Pipeline tasks remained queued.

**Investigation:**

- Checked scheduler health.
- Checked DAG import errors.
- Inspected DAG processing logs.
- Verified the DAG's paused state.

**Resolution:** Unpaused the DAG and verified subsequent execution.

## **Phase 11 — Metabase Business Analytics Dashboard**

**Status:** COMPLETED

### **Objective**

Deliver business-facing analytics using the processed warehouse and analytical data.

### **Implementation**

- Connected Metabase to the local MySQL analytics environment.
- Created analytical queries for business reporting.
- Built KPI visualisations.
- Created time-series and categorical charts.
- Created a monthly business summary.
- Assembled visualisations into the Olist E-Commerce Analytics Dashboard.

### **Dashboard KPIs**

| KPI                 | Recorded value |
| ------------------- | -------------- |
| Total orders        | 99,456         |
| Product revenue     | 13,591,643.70  |
| Average order value | 137.75         |

These figures represent the recorded dashboard snapshot.

### **Dashboard visualisations**

| Visualisation                  | Business purpose                                           |
| ------------------------------ | ---------------------------------------------------------- |
| Monthly Product Revenue        | Track revenue trends over time                             |
| Monthly Order Trend            | Monitor order volume                                       |
| Order Status Distribution      | Understand order fulfilment status                         |
| Top 10 Product Categories      | Compare category revenue and units sold                    |
| Customer Distribution by State | Analyse geographical distribution                          |
| Top 20 Seller Performance      | Compare seller-level performance                           |
| Freight vs Product Value       | Examine the relationship between freight and product value |
| Monthly Business Summary       | Review monthly orders and revenue metrics                  |

### **Generated evidence**

`11_metabase_business_dashboard.png`

The combined dashboard image presents the upper and lower dashboard sections as one continuous visual.

## **Phase 12 — SQL Query Optimisation**

**Status:** COMPLETED

### **Objective**

Investigate query execution plans and measure the effect of indexing on analytical SQL workloads.

### **Implementation**

- Selected analytical queries for performance experiments.
- Examined execution plans using `EXPLAIN ANALYZE`.
- Recorded baseline query execution times.
- Evaluated indexed execution plans.
- Compared default and explicitly forced-index plans where applicable.
- Documented measured runtime differences.
- Included results in the consolidated performance report.

### **Recorded benchmark results**

| Query | Baseline/default | Indexed plan | Measured reduction |
| ----- | ---------------- | ------------ | ------------------ |
| Q1    | 203.20 ms        | 63.06 ms     | 68.97%             |
| Q2    | 463.40 ms        | 308.60 ms    | 33.42%             |
| Q3    | 549.00 ms        | 473.40 ms    | 13.77%             |

### **Interpretation**

- Q1 recorded the largest measured reduction.
- Q2 demonstrated a measurable improvement with indexing.
- Q3 showed a smaller improvement.
- Some experiments used explicitly forced indexes.
- Results reflect the tested queries and local environment, not guaranteed improvements across all workloads.

### **Generated evidence**

- SQL optimisation scripts in `sql/`
- SQL benchmark artifacts in `benchmarks/sql/`
- `benchmarks/reports/phase13_performance_report/phase13_sql_results.csv`

## **Phase 13 — Performance Benchmarking and Consolidated Reporting**

**Status:** COMPLETED

### **Objective**

Measure pipeline performance across extraction, transformation, warehouse loading and orchestration stages.

### **Implementation**

- Benchmarked Pandas and PySpark processing.
- Measured Spark startup overhead separately.
- Compared full and incremental extraction.
- Compared baseline and incremental transformation.
- Measured warehouse loading duration.
- Recorded Airflow task and DAG execution durations.
- Generated consolidated JSON, CSV and Markdown reports.
- Generated performance comparison charts.
- Documented benchmark limitations and execution context.

### **Phase 13.1 — Processing benchmarks**

| Benchmark                 | Recorded result    |
| ------------------------- | ------------------ |
| Pandas processing median  | 0.378 s            |
| PySpark processing median | 1.500 s            |
| Spark startup overhead    | Approximately 58 s |

### **Phase 13.2 — Extraction benchmarks**

| Benchmark              | Median runtime |
| ---------------------- | -------------- |
| Full extraction        | 2.746 s        |
| Incremental extraction | 0.941 s        |

Incremental extraction processed a smaller change range than full extraction. The measurements demonstrate the observed benefit of change-based processing for the tested workload.

### **Phase 13.3 — Transformation benchmarks**

| Benchmark                  | Median runtime |
| -------------------------- | -------------- |
| Baseline transformation    | 5.613 s        |
| Incremental transformation | 1.554 s        |

### **Phase 13.4 — Warehouse loading benchmark**

| Benchmark         | Recorded duration |
| ----------------- | ----------------- |
| Warehouse loading | 265.560 s         |

### **Phase 13.5 — Airflow orchestration benchmark**

| Benchmark               | Recorded duration |
| ----------------------- | ----------------- |
| Total task duration     | 504.301 s         |
| DAG wall-clock duration | 512.909 s         |

### **Generated performance reports**

```
benchmarks/
└── reports/
    ├── build_phase13_report.py
    └── phase13_performance_report/
        ├── PHASE13_PERFORMANCE_REPORT.md
        ├── phase13_consolidated_summary.json
        ├── phase13_sql_results.csv
        └── charts/
            ├── 01_pandas_vs_spark.png
            ├── 02_full_vs_incremental_extraction.png
            ├── 03_transformation_comparison.png
            ├── 04_warehouse_stage_timings.png
            └── 05_airflow_task_timings.png
```

### **Benchmark visualisations**

| Chart                                   | Purpose                                          |
| --------------------------------------- | ------------------------------------------------ |
| `01_pandas_vs_spark.png`                | Compare processing runtimes                      |
| `02_full_vs_incremental_extraction.png` | Compare extraction strategies                    |
| `03_transformation_comparison.png`      | Compare baseline and incremental transformations |
| `04_warehouse_stage_timings.png`        | Identify warehouse loading time distribution     |
| `05_airflow_task_timings.png`           | Examine orchestration task durations             |

### **Benchmark limitations**

- Measurements were collected on the local development machine.
- Full and incremental operations processed different data volumes.
- Spark startup overhead was measured separately.
- Pandas and Spark have different execution models.
- The results do not establish universal performance superiority.
- Larger datasets and different hardware may produce different results.

## **Phase 14 — Docker-Based Automated Testing**

**Status:** COMPLETED

### **Objective**

Provide a repeatable, containerised environment for executing automated tests independently of the full local pipeline.

### **Implementation**

- Created a Dockerfile for the test environment.
- Created Docker Compose configuration.
- Defined the `ci-tests` service.
- Created a dedicated CI dependency file.
- Included required Python database and testing dependencies.
- Configured isolated unit test execution.
- Verified Docker-based test execution.

### **Dependencies**

The CI environment includes dependencies required for:

- Python data processing.
- SQLAlchemy database connectivity.
- PyMySQL connectivity.
- Environment variable loading.
- Pytest execution.
- Data quality regression tests.

### **Test execution**

```
docker compose run --rm ci-tests
```

### **Recorded result**

```
5 passed, 5 deselected
```

The integration tests were deselected because they require a configured MySQL environment.

### **Troubleshooting**

**Problem:** Docker test collection failed because required dependencies were missing.

**Resolution:**

- Added SQLAlchemy.
- Added PyMySQL.
- Added python-dotenv.
- Updated the CI dependency configuration.
- Rebuilt and reran the test environment.

## **Phase 15 — GitHub Actions CI Automation**

**Status:** COMPLETED

### **Objective**

Automate repository-level validation when project changes are pushed or submitted through pull requests.

### **Implementation**

- Created a GitHub Actions workflow.
- Configured workflow execution for pushes and pull requests targeting `main`.
- Added Python source compilation checks.
- Added automated unit test execution.
- Added Docker-based test execution.
- Separated database-dependent integration tests from isolated CI tests.

### **CI validation workflow**

```mermaid
flowchart LR
    A[Push or Pull Request] --> B[GitHub Actions]
    B --> C[Environment Setup]
    C --> D[Python Compilation]
    D --> E[Unit Tests]
    E --> F[Docker Tests]
    F --> G[Workflow Result]
```

### **Validation commands**

```
python -m compileall -q src tests
```

```
python -m pytest -m "not integration" -q
```

```
docker compose run --rm ci-tests
```

### **Test separation**

| Test category           | Execution environment              |
| ----------------------- | ---------------------------------- |
| Python compilation      | Local and CI                       |
| Unit tests              | Local and CI                       |
| Docker unit tests       | Docker and CI                      |
| MySQL integration tests | Configured local MySQL environment |
| Full pipeline execution | Local Airflow environment          |

### **Engineering decisions**

- Avoided requiring a running local MySQL instance for isolated CI tests.
- Used synthetic test data for repeatable quality validation.
- Excluded credentials and generated datasets from the repository.
- Kept full pipeline execution separate from lightweight CI validation.

## **Phase 16 — End-to-End Incremental Pipeline Validation**

**Status:** COMPLETED

### **Objective**

Verify that the integrated platform processes new source changes through ingestion, transformation, quality validation, warehousing and analytics.

### **Implementation**

- Executed additional source change batches.
- Verified watermark advancement.
- Processed incremental Bronze data.
- Executed Spark Silver transformations.
- Validated incremental merge results.
- Loaded warehouse changes.
- Executed downstream analytics processing.
- Verified no-change execution behaviour.
- Recorded pipeline execution evidence.

### **Watermark progression**

| Execution stage                   | Starting watermark | Ending watermark |
| --------------------------------- | ------------------ | ---------------- |
| Initial incremental extraction    | 0                  | 8                |
| Phase 6 incremental batch         | 8                  | 16               |
| Latest recorded incremental batch | 16                 | 24               |

### **Latest recorded data volume**

| Component                    | Recorded records |
| ---------------------------- | ---------------- |
| Source orders                | 99,456           |
| Silver current orders        | 99,456           |
| Warehouse `fact_orders`      | 99,456           |
| Warehouse `fact_order_items` | 112,650          |
| Warehouse `dim_customer`     | 99,441           |
| Warehouse `dim_product`      | 32,951           |
| Warehouse `dim_seller`       | 3,095            |
| Bronze incremental events    | 24               |
| Bronze incremental snapshots | 24               |

### **No-change execution**

- Verified that a run with no new source changes followed the no-data branch.
- Verified that unnecessary downstream processing was skipped.
- Confirmed that the no-change scenario did not require a full dataset reload.

### **Replay and idempotency**

- Evaluated incremental merge and replay behaviour separately from the current production-style Silver dataset.
- Implemented duplicate simulation batch protection.
- Verified incremental processing and no-change handling.

### **Scope limitation**

The validated scope includes baseline loading, incremental processing and no-change handling. A complete historical recovery exercise or arbitrary-date backfill has not been established by these tests.

## **Phase 17 — Repository Organisation and Portfolio Documentation**

**Status:** COMPLETED

### **Objective**

Prepare the platform for reproducible technical review, GitHub portfolio presentation and interview discussion.

### **Implementation**

- Organised source code by pipeline responsibility.
- Separated ingestion, transformation, quality and warehouse modules.
- Organised Airflow DAGs.
- Organised dbt models and tests.
- Added benchmark scripts and reports.
- Added SQL verification scripts.
- Added automated tests.
- Documented dataset attribution and usage notes.
- Excluded local credentials and generated datasets.
- Prepared architecture and workflow diagrams.
- Collected execution screenshots.
- Prepared the project README and execution log.

### **Repository structure**

```
Project1_Batch_ELT/
├── airflow/
│   └── dags/
├── benchmarks/
│   ├── airflow/
│   ├── processing/
│   ├── reports/
│   ├── sql/
│   └── warehouse/
├── dbt/
│   └── olist_analytics/
├── docs/
│   ├── quality_reports/
│   ├── dataset_notes.md
│   └── PROJECT_EXECUTION_LOG.md
├── scripts/
├── sql/
├── src/
│   ├── ingestion/
│   ├── quality/
│   ├── simulation/
│   ├── transformations/
│   └── warehouse/
├── tests/
│   └── integration/
├── screenshots/
├── Dockerfile
├── compose.yaml
├── requirements-ci.txt
├── .gitignore
├── .dockerignore
└── README.md
```

### **Portfolio evidence**

| No. | Evidence                       | Filename                                |
| --- | ------------------------------ | --------------------------------------- |
| 1   | Airflow DAG overview           | `01_airflow_dag_overview.png`           |
| 2   | Airflow task instances         | `02_airflow_task_instances.png`         |
| 3   | Airflow pipeline run status    | `03_airflow_pipeline_run_status.png`    |
| 4   | Airflow dependency graph       | `04_airflow_dependency_graph.png`       |
| 5   | Incremental merge results      | `05_incremental_merge_results.png`      |
| 6   | Silver data quality            | `06_silver_data_quality.png`            |
| 7   | Baseline extraction results    | `07_baseline_extraction_results.png`    |
| 8   | MySQL warehouse counts         | `08_mysql_warehouse_counts.png`         |
| 9   | dbt build and tests            | `09_dbt_build_and_tests.png`            |
| 10  | dbt lineage graph              | `10_dbt_lineage_graph.png`              |
| 11  | Metabase business dashboard    | `11_metabase_business_dashboard.png`    |
| 12  | Full vs incremental extraction | `12_full_vs_incremental_extraction.png` |
| 13  | Airflow task timings           | `13_airflow_task_timings.png`           |
| 14  | Transformation comparison      | `14_transformation_comparison.png`      |
| 15  | Warehouse stage timings        | `15_warehouse_stage_timings.png`        |

The combined Metabase dashboard replaces the need for a separate lower-section screenshot.

### **Repository hygiene**

Excluded from version control:

- Database credentials and `.env` files.
- Python virtual environments.
- Raw source datasets.
- Generated Parquet datasets.
- Local database backups.
- Airflow runtime logs.
- Temporary processing files.
- Docker runtime artifacts.
- Local caches.

# **Final Project Verification Summary**

## **Data volume**

| Component                             | Recorded result |
| ------------------------------------- | --------------- |
| Original source tables                | 9               |
| Original source records               | 1,550,922       |
| Initial source orders                 | 99,441          |
| Source orders after simulated changes | 99,456          |
| Bronze baseline orders                | 99,446          |
| Bronze incremental events             | 24              |
| Silver current orders                 | 99,456          |
| Warehouse fact orders                 | 99,456          |
| Warehouse fact order items            | 112,650         |
| Customer dimension records            | 99,441          |
| Product dimension records             | 32,951          |
| Seller dimension records              | 3,095           |

**Snapshot note:** These values come from different recorded execution stages. The Bronze baseline was created after the first five simulated inserts. Subsequent changes were processed incrementally.

## **Data quality and testing**

| Validation                | Result              |
| ------------------------- | ------------------- |
| Initial source ingestion  | 9/9 tables verified |
| Silver quality checks     | 26 passed, 0 failed |
| Local unit tests          | 5 passed, 0 failed  |
| MySQL integration tests   | 5 passed, 0 failed  |
| Docker unit tests         | 5 passed, 0 failed  |
| dbt build                 | 37 passed, 0 failed |
| Airflow positive-data run | Successful          |
| Airflow no-change run     | Successful          |
| Latest recorded watermark | 24                  |

## **Performance summary**

| Benchmark                         | Recorded result    |
| --------------------------------- | ------------------ |
| Pandas processing median          | 0.378 s            |
| PySpark processing median         | 1.500 s            |
| Spark startup overhead            | Approximately 58 s |
| Full extraction median            | 2.746 s            |
| Incremental extraction median     | 0.941 s            |
| Baseline transformation median    | 5.613 s            |
| Incremental transformation median | 1.554 s            |
| Warehouse loading                 | 265.560 s          |
| Airflow total task duration       | 504.301 s          |
| Airflow DAG wall-clock duration   | 512.909 s          |

## **Phase completion matrix**

| Phase | Description                               | Status    |
| ----- | ----------------------------------------- | --------- |
| 1     | Environment and project setup             | Completed |
| 2     | Dataset acquisition and profiling         | Completed |
| 3     | MySQL source ingestion                    | Completed |
| 4     | Source change simulation                  | Completed |
| 5     | Incremental extraction and Bronze storage | Completed |
| 6A    | PySpark transformation                    | Completed |
| 6B    | Cumulative Silver baseline                | Completed |
| 6C    | Incremental Silver merge                  | Completed |
| 7     | Automated data quality                    | Completed |
| 8     | Dimensional warehouse                     | Completed |
| 9     | dbt analytics engineering                 | Completed |
| 10    | Airflow orchestration                     | Completed |
| 11    | Metabase dashboard                        | Completed |
| 12    | SQL query optimisation                    | Completed |
| 13    | Performance benchmarking                  | Completed |
| 14    | Docker automated testing                  | Completed |
| 15    | GitHub Actions CI                         | Completed |
| 16    | End-to-end incremental validation         | Completed |
| 17    | Repository and portfolio documentation    | Completed |

# **Final Engineering Assessment**

The project demonstrates an integrated, local-first data engineering platform capable of:

- Simulating source-system inserts and updates.
- Extracting changes using persistent watermarks.
- Maintaining Bronze and Silver Parquet datasets.
- Transforming and merging records using PySpark.
- Validating data quality and isolating invalid records.
- Loading a dimensional MySQL warehouse.
- Supporting SCD Type 1 and Type 2 dimension handling.
- Building tested dbt analytical models.
- Orchestrating incremental and no-change workflows using Airflow.
- Delivering business analytics through Metabase.
- Measuring processing performance and SQL query execution plans.
- Executing automated tests using Docker and GitHub Actions.

## **Current scope and limitations**

The platform has been implemented and validated in a local development environment.

The following are outside the currently validated scope:

- Production-scale distributed Spark cluster execution.
- Production deployment on AWS or Azure.
- Continuous streaming ingestion.
- Production-grade disaster recovery.
- Arbitrary-date historical backfill.
- Large-scale concurrency and load testing.
- Production deployment of the experimental dbt MySQL adapter.

These limitations do not invalidate the completed local implementation. They define the boundary of the project's verified capabilities.

## **Final outcome**

The End-to-End Incremental E-Commerce Data Platform has successfully progressed from raw dataset acquisition to an orchestrated, validated and analytically accessible data warehouse.

The platform demonstrates incremental ingestion, distributed transformation, data quality engineering, dimensional modelling, analytics engineering, workflow orchestration, performance benchmarking and automated testing within a single integrated project.

**Final project status: SUCCESS — Local implementation and recorded validation completed.**
