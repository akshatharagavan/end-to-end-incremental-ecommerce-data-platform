# End-to-End Incremental E-Commerce Data Platform

An end-to-end batch data engineering platform that simulates changing e-commerce data, processes incremental updates with PySpark, validates data quality, maintains a dimensional warehouse, and delivers analytics through dbt and Metabase.

## Architecture

```mermaid
flowchart TD
    A["Olist Brazilian E-Commerce Dataset"]
    B["MySQL Source Database"]
    C["Python Change Simulator"]
    D["Incremental Extraction + Watermarks"]
    E["Bronze Layer - Parquet"]
    F["PySpark Silver Transformation"]
    G["Data Quality Validation"]
    H["Quarantine Invalid Records"]
    I["MySQL Data Warehouse"]
    J["SCD Type 1 / Type 2 Dimensions"]
    K["dbt Analytics Models"]
    L["Metabase Dashboard"]

    M["Apache Airflow Orchestration"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    G --> I
    I --> J
    J --> K
    K --> L

    M -. orchestrates .-> D
    M -. orchestrates .-> F
    M -. orchestrates .-> G
    M -. orchestrates .-> I
    M -. orchestrates .-> K
```

### Processing layers

| Layer | Responsibility |
|---|---|
| Source | MySQL source tables containing Olist e-commerce data |
| Bronze | Baseline extracts, incremental events and snapshots stored as Parquet |
| Silver | PySpark transformations, deduplication and validation |
| Quarantine | Invalid records isolated for inspection |
| Warehouse | MySQL fact and dimension tables with historical tracking |
| Analytics | dbt staging, intermediate and mart models |
| BI | Metabase dashboard for analytical reporting |

Airflow orchestrates the incremental pipeline, while GitHub Actions runs automated CI checks.

## Technology Stack

- **Languages:** Python, SQL
- **Processing:** Pandas, Apache Spark, PySpark
- **Databases:** MySQL
- **Orchestration:** Apache Airflow
- **Transformation:** dbt Core
- **Data quality:** Great Expectations and custom validation
- **Storage:** Parquet
- **BI:** Metabase
- **Containerisation:** Docker, Docker Compose
- **CI/CD:** GitHub Actions
- **Version control:** Git and GitHub

## Key Features

- Deterministic source-data change simulation using a fixed random seed.
- Incremental extraction using change IDs and watermarks.
- Bronze baseline, event and snapshot Parquet storage.
- PySpark Silver transformation and incremental merge.
- Data quality checks, invalid-record quarantine and referential validation.
- Dimensional warehouse with SCD Type 1 and SCD Type 2 handling.
- dbt staging, intermediate and analytical models with tests.
- Airflow orchestration with separate no-change and positive-data execution paths.
- SQL query optimisation using indexes and `EXPLAIN ANALYZE`.
- Performance benchmarking across extraction, transformation, warehouse loading and orchestration.
- Docker-based automated unit testing.
- GitHub Actions CI workflow.

## Verified Project Metrics

The following figures are from recorded local project runs. They describe specific execution snapshots, not a claim that every layer was populated in one identical run.

### Data volume

| Component | Verified records |
|---|---:|
| Initial source orders | 99,441 |
| Source orders after simulated changes | 99,456 |
| Bronze baseline orders | 99,446 |
| Bronze incremental events | 24 |
| Bronze incremental snapshots | 24 |
| Silver current orders | 99,456 |
| Warehouse `fact_orders` | 99,456 |
| Warehouse `fact_order_items` | 112,650 |
| Warehouse `dim_customer` | 99,441 |
| Warehouse `dim_product` | 32,951 |
| Warehouse `dim_seller` | 3,095 |
| dbt `stg_orders` in an earlier successful build | 99,451 |

The source and Bronze baseline counts reflect different execution points: the baseline was created after five simulated inserts. The dbt staging count is from an earlier build and is not presented as the final warehouse count.

### Runtime benchmarks

| Benchmark | Recorded result |
|---|---:|
| Pandas processing median | 0.378 seconds |
| PySpark processing median | 1.500 seconds |
| Spark startup overhead | Approximately 58 seconds |
| Full extraction median | 2.746 seconds |
| Incremental extraction median | 0.941 seconds |
| Baseline transformation median | 5.613 seconds |
| Incremental transformation median | 1.554 seconds |
| Warehouse loading benchmark | 265.56 seconds |
| Airflow total task duration | 504.301 seconds |
| Airflow DAG wall-clock duration | 512.909 seconds |

**Benchmark interpretation:** These are local measurements on the development machine. Pandas and Spark have different startup and execution overheads. Full and incremental extraction process different amounts of data, so these timings should not be interpreted as a universal performance comparison. The Spark startup overhead is reported separately.

### SQL optimisation

| Query benchmark | Recorded result |
|---|---:|
| Q1 default plan | 203.20 ms |
| Q1 forced-index plan | 63.06 ms |
| Q1 measured difference | 68.97% lower |
| Q2 baseline | 463.4 ms |
| Q2 indexed | 308.6 ms |
| Q2 measured difference | 33.42% lower |
| Q3 default plan | 549 ms |
| Q3 forced-index plan | 473.4 ms |
| Q3 measured difference | 13.77% lower |

Some comparisons use explicitly forced indexes. These results demonstrate measured query-plan experiments, not guaranteed improvements across all workloads.

### Testing and reliability

| Validation | Result |
|---|---|
| Local unit tests | 5 passed, 0 failed |
| MySQL integration tests | 5 passed, 0 failed |
| Docker unit tests | 5 passed, 0 failed |
| dbt build | 37 passed, 0 failed |
| Silver data quality | 26 checks passed, 0 failed |
| Airflow positive-data run | Successful |
| Airflow no-change run | Successful; processing correctly skipped |
| Latest recorded incremental watermark | 16 → 24 |
| Latest recorded incremental batch | 8 events |
| No-change rerun | Verified without new source changes |

### Backfill and idempotency

- A baseline/full extraction was executed to establish the initial Silver dataset.
- Incremental processing was subsequently exercised using change batches.
- A no-change Airflow run followed the no-data branch and skipped unnecessary processing.
- Incremental merge and replay benchmarking was performed separately from production Silver data.
- The latest recorded successful incremental batch advanced the watermark from 16 to 24.

These results demonstrate baseline loading, incremental processing and no-change handling. They do not claim a complete historical recovery or arbitrary-date backfill test.

## Problems Encountered and How They Were Fixed

This project involved resolving several practical development and integration issues.

| Problem | Resolution |
|---|---|
| Spark file writes on Windows encountered Hadoop filesystem requirements | Configured Hadoop binaries and `HADOOP_HOME` for local Spark execution. |
| Java compatibility across tools | Kept Java 17 for PySpark and used a separate Java 25 runtime for Metabase. |
| Airflow tasks remained queued | Investigated scheduler and DAG state, identified the paused DAG and unpaused it. |
| Limited laptop memory | Used WSL LocalExecutor with restricted Airflow parallelism and ran resource-intensive services separately. |
| Docker test collection failed due to missing dependencies | Added SQLAlchemy, PyMySQL and python-dotenv to CI dependencies. |
| Unit tests depended too heavily on local data | Refactored data-quality tests to use synthetic DataFrames. |
| dbt documentation catalog generation encountered an adapter limitation | Documented the catalog-generation issue separately; dbt model builds and tests completed successfully. |
| Generated Parquet files and local runtime artifacts could inflate Git history | Excluded generated data, local environments, credentials and runtime files using `.gitignore` and `.dockerignore`. |

## Screenshots

Screenshots of actual project executions are maintained in the `screenshots/` directory.

### Airflow DAG run

![Airflow DAG successful run](screenshots/airflow-dag.png)

Shows the successful incremental pipeline execution and task states.

### dbt lineage

![dbt lineage graph](screenshots/dbt-lineage.png)

Shows dependencies between staging, intermediate and mart models.

### Metabase dashboard

![Metabase analytics dashboard](screenshots/metabase-dashboard.png)

Shows the analytical dashboard built on the warehouse.

### Spark UI

![Spark UI execution](screenshots/spark-ui.png)

Include this screenshot only if a genuine Spark UI execution screenshot is available. Do not use this placeholder to imply that a skew experiment was performed.

## Running the Tests

### Prerequisites

- Python 3.11
- Dependencies from `requirements-ci.txt`
- Docker Desktop for the containerised test run
- MySQL and configured project environment for integration tests

### One-command test run

From the project root:

```bash
docker compose run --rm ci-tests
```

This builds/runs the Docker test environment and executes the isolated unit tests. It does **not** start the complete data pipeline.

### Local unit tests

```bash
python -m pytest -m "not integration" -q
```

### MySQL integration tests

```bash
python -m pytest -m integration -q
```

Integration tests require the configured local MySQL databases and project environment variables.

### Compile Python source

```bash
python -m compileall -q src tests
```

## Repository Structure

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

## Dataset and Attribution

This project uses the Brazilian E-Commerce Public Dataset by Olist.

Dataset attribution, licensing information and usage notes are documented in [`docs/dataset_notes.md`](docs/dataset_notes.md). Please review those terms before redistributing dataset contents.

## Project Status and Scope

The local data engineering pipeline, warehouse, analytics models, dashboard, benchmarks, Docker tests and GitHub Actions CI have been implemented and validated.

The project is designed as a local-first implementation. It does not claim a deployed AWS S3, Glue, Athena, Redshift or other cloud environment.

All reported performance figures are local benchmark observations and may vary with hardware, data volume and software versions.

## CI/CD

GitHub Actions runs on pushes and pull requests targeting `main`.

The workflow checks Python compilation, unit tests and Docker-based test execution. MySQL integration tests are run separately because they depend on the local project database environment.

## Author

Developed as a hands-on Data Engineering portfolio project to demonstrate incremental ingestion, distributed processing, data quality, dimensional modelling, orchestration, analytics and CI automation.