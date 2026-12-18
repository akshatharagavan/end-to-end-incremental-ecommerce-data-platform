# Phase 13 - Performance Benchmark Report

Generated: 2026-12-17T07:18:12.089616+00:00

## 1. Executive summary

This report consolidates measured performance results from the Olist incremental data engineering platform. It uses recorded benchmark runs and actual Airflow task metadata. No pipeline stages were rerun to create this report.

## 2. Pandas vs PySpark

Input: 99,456 Silver orders. The benchmark grouped records by order status. Spark startup was measured separately and is not included in the per-run execution times.

| Engine | Median execution time (seconds) |
| --- | --- |
| Pandas | 0.378 |
| PySpark | 1.5 |

Interpretation: Pandas was faster for this modest local workload. This does not establish that Pandas is faster than Spark for large or distributed workloads.

## 3. Full vs incremental extraction

| Method | Median time (seconds) |
| --- | --- |
| Full | 2.746 |
| Incremental | 0.941 |

- Row reduction reported by the benchmark: 99.992%.
- Full-to-incremental time ratio reported by the benchmark: 2.9184.
- The incremental benchmark processed the recorded 8-event change batch, while the full benchmark read the complete 99,456-row snapshot.
- These are different workloads and output semantics; the timing ratio should not be interpreted as a universal speedup for equivalent work.
- Watermark modified during benchmark: False.

## 4. Baseline vs incremental transformation

| Stage | Median time (seconds) |
| --- | --- |
| Baseline transformation | 5.613 |
| Incremental transformation | 1.554 |
| Incremental merge replay | 8.245 |

- Baseline transformation processed the full 99,446-row baseline input.
- Incremental transformation validated the 8-row change batch.
- Incremental merge replay read the current Silver dataset and replayed the batch without writing to production Silver.
- These stages have different workloads and must not be presented as a direct like-for-like speed comparison.
- Production Silver modified during benchmark: False.

## 5. Warehouse loading

| Stage | Execution time (seconds) |
| --- | --- |
| Source extraction | 6.668 |
| Initial fact table preparation | 0.214 |
| Customer dimension SCD Type 2 | 118.444 |
| Product dimension SCD Type 1 | 14.565 |
| Seller dimension SCD Type 1 | 0.773 |
| Date dimension | 1.612 |
| Orders fact | 74.314 |
| Order items fact | 47.297 |
| Warehouse verification | 1.678 |

Total measured stage time: **265.564892 seconds** (4.43 minutes).

- Benchmark repetitions: 1.
- Production warehouse unchanged: True.
- The benchmark used an isolated database with matching table structures and indexes, but foreign-key constraints were not copied.
- This is a single full-load measurement, not a repeated statistical benchmark.

### Warehouse integrity

| Metric | Observed value |
| --- | --- |
| customers | 99441 |
| products | 32951 |
| sellers | 3095 |
| dates | 3757 |
| orders | 99456 |
| order_items | 112650 |
| duplicate_orders | 0 |
| duplicate_order_items | 0 |
| unmatched_customers | 0 |
| unmatched_products | 0 |
| unmatched_sellers | 0 |

## 6. Airflow orchestration

| Task | State | Duration (seconds) |
| --- | --- | --- |
| extract_orders | success | 12.01 |
| check_extraction | success | 0.612 |
| skip_no_changes | skipped | 0.0 |
| merge_silver | success | 91.467 |
| run_quality_checks | success | 24.126 |
| rebuild_warehouse | success | 334.343 |
| run_dbt_build | success | 41.381 |
| pipeline_complete | success | 0.362 |

- Sum of task durations: **504.301 seconds**.
- DAG wall-clock duration: **512.909 seconds**.
- Successful tasks: 7.
- Intentionally skipped tasks: 1.
- Failed or other task states: [].

The warehouse rebuild task took 334.343 seconds, representing approximately 66.3% of the summed task execution time. This identifies warehouse rebuilding as the main orchestration bottleneck in the measured run.

## 7. SQL optimisation results

The following table reproduces the existing SQL benchmark CSV. Values are not recalculated or altered.

| query | baseline_avg_ms | optimised_avg_ms | improvement_percent | optimisation |
| --- | --- | --- | --- | --- |
| Q1 | 203.20 | 63.06 | 68.97 | FORCE INDEX idx_fact_orders_status_date |
| Q2 | 463.40 | 308.60 | 33.42 | Covering index on product_sk price freight_value |
| Q3 | 549.00 | 473.40 | 13.77 | FORCE INDEX idx_fact_orders_status_date |

Interpret SQL timings in the context of the recorded query plans and benchmark method. In particular, distinguish forced-index measurements from optimizer-selected plans.

## 8. Performance charts

### Pandas vs PySpark

![Pandas vs PySpark](charts/01_pandas_vs_spark.png)

### Full vs incremental extraction

![Full vs incremental extraction](charts/02_full_vs_incremental_extraction.png)

### Transformation stages

![Transformation stages](charts/03_transformation_comparison.png)

### Warehouse loading stages

![Warehouse loading stages](charts/04_warehouse_stage_timings.png)

### Airflow task durations

![Airflow task durations](charts/05_airflow_task_timings.png)

## 9. Key engineering findings

1. Pandas performed better for the tested modest local aggregation workload; Spark's distributed processing overhead was not justified at this scale.
2. Incremental extraction reduced the amount of data read substantially for the tested small change batch.
3. Incremental transformation validated a much smaller input than the baseline transformation.
4. Customer SCD Type 2 loading was the longest isolated warehouse stage. Its row-by-row insertion approach is a candidate for batching or bulk-loading optimisation.
5. The Airflow warehouse rebuild task dominated the measured DAG task execution time.
6. SQL index performance should be described per query and execution plan, not generalized across all workloads.

## 10. Benchmark limitations

- Results were collected on one local development machine and are environment-dependent.
- Pandas/PySpark and full/incremental comparisons use different execution characteristics and, in some cases, different workload sizes.
- The warehouse benchmark used one isolated full-load run and did not copy foreign-key constraints.
- Airflow timings describe one recorded DAG run.
- SQL results are limited to the queries and execution plans recorded in the original CSV.
- These measurements are engineering benchmarks, not production-scale capacity or SLA guarantees.

## 11. Interview-ready summary

I benchmarked the pipeline across processing engines, full versus incremental extraction, baseline versus incremental transformation, warehouse loading, SQL optimisation and Airflow orchestration. I used recorded run-level timings, correctness checks and isolated warehouse benchmarking to avoid modifying production project data. The results showed that incremental processing reduced the volume of data handled for small change batches, while the current warehouse rebuild and row-by-row SCD Type 2 loading were the main performance bottlenecks. I documented the workload differences and benchmark limitations rather than presenting misleading universal speedup claims.

## 12. Source artifacts

- `benchmarks/processing/pandas_vs_spark.csv`
- `benchmarks/processing/full_vs_incremental.csv`
- `benchmarks/processing/baseline_vs_incremental.csv`
- `benchmarks/warehouse/warehouse_loading_timings.csv`
- `benchmarks/airflow/airflow_task_timings.csv`
- `benchmarks/sql/performance_results.csv`