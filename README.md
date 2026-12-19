# End-to-End Incremental E-Commerce Data Platform

> A local-first data engineering platform for incremental ingestion, distributed processing, data quality validation, dimensional warehousing and business analytics using Python, PySpark, Airflow, MySQL, dbt and Metabase.

![Python](https://img.shields.io/badge/Python-3.11-blue)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-orange)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-Orchestration-017CEE)
![MySQL](https://img.shields.io/badge/MySQL-Warehouse-4479A1)
![dbt](https://img.shields.io/badge/dbt-Analytics-FF694B)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED)
![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF)

## 1. Project Overview

E-commerce platforms continuously generate new orders and updates to existing records. Reprocessing the entire dataset for every change introduces unnecessary processing overhead and delays the availability of analytical data.

This project implements an end-to-end batch ELT platform that addresses this problem through change-based extraction, watermark tracking, incremental transformations, data quality validation and dimensional warehouse loading.

Built using the Olist Brazilian E-Commerce Public Dataset, the platform simulates source changes and processes them through a Bronze–Silver–Warehouse–Analytics architecture.

The resulting warehouse supports business reporting through dbt models and a Metabase dashboard.

### Engineering highlights

- **Incremental ingestion:** Extracts new and updated records using change IDs and persistent watermarks.
- **Distributed processing:** Uses PySpark to transform, validate and merge incremental datasets.
- **Data quality:** Implements 26 Silver-layer validation checks, referential validation and invalid-record quarantine.
- **Dimensional modelling:** Maintains fact tables and SCD Type 1 and Type 2 dimensions.
- **Workflow orchestration:** Uses Airflow to coordinate pipeline stages and skip unnecessary processing when no changes are available.
- **Analytics engineering:** Builds tested dbt staging, intermediate and analytical models.
- **Performance engineering:** Benchmarks extraction, transformation, warehouse loading and orchestration.
- **Automated testing:** Integrates Docker-based unit testing and GitHub Actions CI.

## 2. Project at a Glance

| Metric | Recorded result |
|---|---:|
| Initial source orders | 99,441 |
| Orders after simulated changes | 99,456 |
| Warehouse order items | 112,650 |
| Customer dimension records | 99,441 |
| Product dimension records | 32,951 |
| Seller dimension records | 3,095 |
| Bronze incremental events | 24 |
| Silver data quality checks | 26 passed |
| dbt build | 37 passed |
| Docker unit tests | 5 passed |
| MySQL integration tests | 5 passed |

*Metrics are taken from recorded local execution snapshots. Different pipeline stages were measured at different execution points.*

## 3. System Architecture

```mermaid
flowchart TD
    A["Olist E-Commerce Dataset"] --> B["MySQL Source"]
    B --> C["Python Change Simulator"]
    C --> D["Incremental Extraction"]
    D --> W["Watermark Tracking"]
    D --> E["Bronze - Parquet"]
    E --> F["Silver - PySpark"]
    F --> G["Data Quality Validation"]
    G -->|Invalid records| H["Quarantine"]
    G -->|Valid records| I["MySQL Data Warehouse"]
    I --> J["Fact and SCD Dimension Tables"]
    J --> K["dbt Analytics Models"]
    K --> L["Metabase Dashboard"]

    M["Apache Airflow"] -.-> D
    M -.-> F
    M -.-> G
    M -.-> I
    M -.-> K
```

### Processing layers

| Layer | Responsibility |
|---|---|
| Source | MySQL tables containing the Olist dataset and simulated changes |
| Ingestion | Change-based extraction using persistent watermarks |
| Bronze | Baseline extracts, incremental events and snapshots stored as Parquet |
| Silver | PySpark transformations, deduplication and incremental merging |
| Quarantine | Isolation of invalid records for inspection |
| Warehouse | Fact tables and historical dimensions |
| Analytics | dbt staging, intermediate and mart models |
| BI | Metabase dashboards for business reporting |
| Orchestration | Airflow scheduling, task dependencies and conditional execution |

## 4. Incremental Processing Workflow

The pipeline is designed to avoid unnecessary full-dataset processing when only a small subset of source records changes.

### Baseline processing

1. Extract the initial source dataset from MySQL.
2. Persist the baseline in Bronze as Parquet.
3. Transform and validate records using PySpark.
4. Establish the current Silver dataset.
5. Load warehouse facts and dimensions.
6. Build downstream dbt analytics models.

### Incremental processing

1. Simulate new orders and updates to existing orders.
2. Read the previously committed watermark.
3. Extract changes beyond the watermark.
4. Persist incremental events in Bronze.
5. Transform and validate the incoming records.
6. Merge valid changes into the current Silver dataset.
7. Update warehouse facts and dimensions.
8. Execute downstream analytics models.
9. Track the processed change range.

### No-change handling

When no new source changes are detected, Airflow follows a separate execution path that skips unnecessary downstream processing.

This behaviour was verified through a successful no-change DAG run.

## 5. Data Quality and Reliability

The Silver layer implements validation before records are published to the warehouse.

Validation includes:

- Required-column checks.
- Null checks for critical fields.
- Duplicate order ID detection.
- Referential validation.
- Record-count reconciliation.
- Validation of incremental merge results.
- Isolation of invalid records in quarantine.

### Recorded validation results

| Validation | Result |
|---|---|
| Silver quality checks | 26 passed, 0 failed |
| dbt models and tests | 37 passed, 0 errors |
| Local unit tests | 5 passed |
| MySQL integration tests | 5 passed |
| Docker unit tests | 5 passed |
| Airflow incremental execution | Successful |
| Airflow no-change execution | Successful |
| Latest recorded watermark advancement | 16 → 24 |

### Idempotency and replay

Incremental merge and replay behaviour was benchmarked separately from the production Silver dataset.

The project demonstrates baseline loading, incremental processing and no-change handling. Full historical recovery and arbitrary-date backfill are outside the currently validated scope.

## 6. Dimensional Data Warehouse

The warehouse separates transactional facts from descriptive dimensions to support analytical queries.

| Table | Recorded rows |
|---|---:|
| `fact_orders` | 99,456 |
| `fact_order_items` | 112,650 |
| `dim_customer` | 99,441 |
| `dim_product` | 32,951 |
| `dim_seller` | 3,095 |

### Slowly Changing Dimensions

The warehouse implements SCD Type 1 and Type 2 handling to support different dimension-update requirements.

- **SCD Type 1:** Updates dimension attributes without retaining previous values.
- **SCD Type 2:** Preserves historical dimension versions when tracked attributes change.

The warehouse supports downstream analytics across orders, customers, products and sellers.

## 7. Performance Benchmarks

Benchmarks were executed locally to measure processing behaviour across individual pipeline stages.

### Extraction and transformation

| Operation | Median runtime |
|---|---:|
| Full extraction | 2.746 s |
| Incremental extraction | 0.941 s |
| Baseline transformation | 5.613 s |
| Incremental transformation | 1.554 s |
| Pandas processing | 0.378 s |
| PySpark processing | 1.500 s |

### Pipeline execution

| Operation | Recorded duration |
|---|---:|
| Warehouse loading | 265.560 s |
| Airflow total task duration | 504.301 s |
| Airflow DAG wall-clock duration | 512.909 s |
| Spark startup overhead | Approximately 58 s |

### Benchmark visualisations

#### Full vs incremental extraction

![Full vs incremental extraction](screenshots/13_full_vs_incremental_extraction.png)

#### Airflow task execution duration

![Airflow task execution duration](screenshots/14_airflow_task_timings.png)

#### Baseline vs incremental transformation

![Transformation comparison](screenshots/15_transformation_comparison.png)

#### Warehouse loading stage timings

![Warehouse loading stage timings](screenshots/16_warehouse_stage_timings.png)

**Interpretation:** These are measurements from the local development environment. Full and incremental operations process different volumes of data. Spark startup overhead is reported separately, and the results should not be interpreted as universal performance comparisons.

Benchmark reports and original charts are available in:

`benchmarks/reports/phase13_performance_report/`

## 8. SQL Query Optimisation

SQL performance experiments were conducted using `EXPLAIN ANALYZE` to examine query execution plans and the effect of indexing.

| Query | Default/baseline | Indexed plan | Measured reduction |
|---|---:|---:|---:|
| Q1 | 203.20 ms | 63.06 ms | 68.97% |
| Q2 | 463.40 ms | 308.60 ms | 33.42% |
| Q3 | 549.00 ms | 473.40 ms | 13.77% |

Some experiments explicitly forced index usage. These results represent measured local query-plan comparisons, not guaranteed improvements across all workloads.

## 9. Business Analytics Dashboard

The Metabase dashboard provides an analytical view of e-commerce performance using the warehouse and dbt analytics models.

### Dashboard coverage

- Total orders.
- Product revenue.
- Average order value.
- Monthly revenue and order trends.
- Order status distribution.
- Top product categories.
- Customer distribution by state.
- Seller performance.
- Freight versus product value.
- Monthly business summary.

![Olist E-Commerce Analytics Dashboard](screenshots/11_metabase_business_dashboard.png)

The dashboard shown represents a recorded analytical snapshot and may differ from later warehouse counts after additional simulated changes.

## 10. Orchestration and Execution Evidence

### Airflow DAG overview

![Airflow DAG overview](screenshots/01_airflow_dag_overview.png)

### Incremental pipeline execution

![Airflow dependency graph](screenshots/04_airflow_dependency_graph.png)

### Incremental merge results

![Incremental merge results](screenshots/05_incremental_merge_results.png)

### Silver data quality validation

![Silver data quality](screenshots/06_silver_data_quality.png)

### Warehouse verification

![MySQL warehouse counts](screenshots/08_mysql_warehouse_counts.png)

### dbt build and tests

![dbt build and tests](screenshots/09_dbt_build_and_tests.png)

### dbt model lineage

![dbt lineage graph](screenshots/10_dbt_lineage_graph.png)

Additional execution screenshots are available in the [screenshots directory](screenshots/).

## 11. Technology Stack

| Category | Technologies |
|---|---|
| Languages | Python, SQL |
| Data processing | Pandas, Apache Spark, PySpark |
| Database | MySQL |
| Storage | Parquet |
| Orchestration | Apache Airflow |
| Analytics engineering | dbt Core |
| Data quality | Great Expectations, custom validation |
| Data modelling | Dimensional modelling, SCD Type 1 and Type 2 |
| Business intelligence | Metabase |
| Containerisation | Docker, Docker Compose |
| CI/CD | GitHub Actions |
| Version control | Git, GitHub |

## 12. Repository Structure

```text
.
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
└── README.md
```

## 13. Running the Project

### Prerequisites

- Python 3.11.
- MySQL.
- Java compatible with the project's PySpark version.
- Docker Desktop.
- Apache Airflow environment for orchestration.
- dbt Core and the MySQL adapter.

### Run Docker-based unit tests

From the repository root:

```bash
docker compose run --rm ci-tests
```

This runs the isolated unit test suite without starting the complete data pipeline.

### Run local unit tests

```bash
python -m pytest -m "not integration" -q
```

### Run MySQL integration tests

```bash
python -m pytest -m integration -q
```

Integration tests require the configured MySQL databases and project environment variables.

### Validate Python compilation

```bash
python -m compileall -q src tests
```

### Build dbt analytics models

From the dbt project directory, with the dbt environment and MySQL credentials configured:

```bash
dbt debug
dbt build
```

### Environment configuration

Database credentials must be configured locally using environment variables.

Do not commit credentials, `.env` files, virtual environments, generated datasets or local runtime artifacts to the repository.

## 14. CI/CD

GitHub Actions runs automated checks on pushes and pull requests targeting `main`.

The workflow includes:

- Python source compilation.
- Unit test execution.
- Docker-based test execution.

MySQL integration tests are executed separately because they depend on the configured local database environment.

## 15. Engineering Challenges and Solutions

| Challenge | Solution |
|---|---|
| Avoiding unnecessary full-dataset processing | Implemented change-based extraction and watermark tracking |
| Handling updates to existing records | Implemented incremental Silver merging and SCD dimension processing |
| Preventing invalid data from reaching the warehouse | Added validation, reconciliation and quarantine |
| Handling runs without new data | Implemented conditional Airflow execution paths |
| Limited development machine resources | Restricted Airflow concurrency and ran resource-intensive services separately |
| Spark filesystem requirements on Windows | Configured Hadoop binaries and `HADOOP_HOME` |
| Tests depending on local datasets | Refactored quality tests to use synthetic DataFrames |
| Missing dependencies during Docker test collection | Added required database and environment dependencies |
| dbt documentation catalog limitation | Preserved successful model builds and documented the catalog-generation issue |

## 16. Dataset and Attribution

This project uses the Brazilian E-Commerce Public Dataset by Olist.

Dataset attribution, licensing information and usage notes are documented in [docs/dataset_notes.md](docs/dataset_notes.md).

Raw datasets and generated processing artifacts are not required to be committed to the repository.

## 17. Project Scope

The platform is implemented and validated as a local-first data engineering system.

The current implementation covers:

- Baseline and incremental ingestion.
- Bronze and Silver processing.
- Data quality validation and quarantine.
- Dimensional warehouse loading.
- dbt analytics and testing.
- Airflow orchestration.
- Metabase reporting.
- Performance benchmarking.
- Docker-based testing and CI automation.

The project does not claim a deployed AWS S3, Glue, Athena or Redshift environment.

All performance results are local measurements and may vary with hardware, dataset size and software versions.

## 18. Author - Akshatha (me)
![Linkedin](https://www.linkedin.com/in/akshatha-veeraragavan/)
![Github](https://github.com/akshatharagavan)
Developed as a hands-on Data Engineering portfolio project demonstrating incremental data ingestion, distributed processing, data quality engineering, dimensional modelling, workflow orchestration, analytics engineering and automated testing.
