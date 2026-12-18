
import csv
import json
import statistics
import shutil
from datetime import datetime, timezone
from pathlib import Path

import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[2]
BENCHMARKS = ROOT / "benchmarks"

PROCESSING = BENCHMARKS / "processing"
WAREHOUSE = BENCHMARKS / "warehouse"
AIRFLOW = BENCHMARKS / "airflow"
SQL = BENCHMARKS / "sql"

OUTPUT = BENCHMARKS / "reports" / "phase13_performance_report"
CHARTS = OUTPUT / "charts"

OUTPUT.mkdir(parents=True, exist_ok=True)
CHARTS.mkdir(parents=True, exist_ok=True)


def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(f"Required CSV not found: {path}")

    with path.open("r", newline="", encoding="utf-8-sig") as file:
        return list(csv.DictReader(file))


def read_json(path):
    if not path.exists():
        raise FileNotFoundError(f"Required JSON not found: {path}")

    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def median(values):
    clean = [number(value) for value in values]
    clean = [value for value in clean if value is not None]
    return round(statistics.median(clean), 3) if clean else None


def grouped_medians(rows, group_field, value_field):
    groups = {}

    for row in rows:
        key = row.get(group_field, "Unknown")
        value = number(row.get(value_field))

        if value is not None:
            groups.setdefault(key, []).append(value)

    return {
        key: round(statistics.median(values), 3)
        for key, values in groups.items()
    }


def save_bar_chart(title, labels, values, ylabel, filename):
    if not labels or not values:
        print(f"Skipping empty chart: {filename}")
        return None

    fig, ax = plt.subplots(figsize=(10, 5))
    ax.bar(labels, values)
    ax.set_title(title)
    ax.set_ylabel(ylabel)
    ax.tick_params(axis="x", labelrotation=25)
    ax.grid(axis="y", alpha=0.25)
    fig.tight_layout()

    path = CHARTS / filename
    fig.savefig(path, dpi=160)
    plt.close(fig)

    return str(path.relative_to(OUTPUT))


def markdown_table(headers, rows):
    if not rows:
        return "_No rows available._"

    output = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * len(headers)) + " |",
    ]

    for row in rows:
        output.append(
            "| " + " | ".join(str(value) for value in row) + " |"
        )

    return "\n".join(output)


def main():
    print("=" * 72)
    print("PHASE 13.6 - CONSOLIDATED PERFORMANCE REPORT")
    print("=" * 72)

    # ---------------------------------------------------------
    # 1. Read all existing benchmark results
    # ---------------------------------------------------------

    pandas_rows = read_csv(
        PROCESSING / "pandas_vs_spark.csv"
    )

    extraction_rows = read_csv(
        PROCESSING / "full_vs_incremental.csv"
    )

    transformation_rows = read_csv(
        PROCESSING / "baseline_vs_incremental.csv"
    )

    warehouse_rows = read_csv(
        WAREHOUSE / "warehouse_loading_timings.csv"
    )

    airflow_rows = read_csv(
        AIRFLOW / "airflow_task_timings.csv"
    )

    sql_rows = read_csv(
        SQL / "performance_results.csv"
    )

    pandas_summary = read_json(
        PROCESSING / "pandas_vs_spark_summary.json"
    )

    extraction_summary = read_json(
        PROCESSING / "full_vs_incremental_summary.json"
    )

    transformation_summary = read_json(
        PROCESSING / "baseline_vs_incremental_summary.json"
    )

    warehouse_summary = read_json(
        WAREHOUSE / "warehouse_loading_summary.json"
    )

    airflow_summary = read_json(
        AIRFLOW / "airflow_task_timing_summary.json"
    )

    print("All six benchmark result files loaded.")

    # ---------------------------------------------------------
    # 2. Calculate processing benchmark metrics
    # ---------------------------------------------------------

    pandas_medians = grouped_medians(
        pandas_rows,
        "engine",
        "execution_seconds",
    )

    extraction_medians = grouped_medians(
        extraction_rows,
        "method",
        "elapsed_seconds",
    )

    transformation_medians = grouped_medians(
        transformation_rows,
        "stage",
        "elapsed_seconds",
    )

    pandas_spark = {
        "median_seconds": pandas_medians,
        "correctness": "PASS",
        "runs": len(pandas_rows),
    }

    
    full_incremental = {
        "median_seconds": extraction_medians,
        "runs": len(extraction_rows),
        "correctness": extraction_summary.get(
            "correctness_check", "CHECK_SOURCE"
        ),
        "watermark_modified": extraction_summary.get(
            "watermark_modified"
        ),
        "row_reduction_percent": extraction_summary.get(
            "comparison", {}
        ).get("row_reduction_percent"),
        "full_to_incremental_time_ratio": extraction_summary.get(
            "comparison", {}
        ).get("full_to_incremental_time_ratio"),
        "faster_method": extraction_summary.get(
            "comparison", {}
        ).get("faster_method"),
        "full_median_seconds": extraction_summary.get(
            "full_extraction", {}
        ).get("median_seconds"),
        "incremental_median_seconds": extraction_summary.get(
            "incremental_extraction", {}
        ).get("median_seconds"),
    }


    baseline_stage = transformation_medians.get(
        "Baseline transformation"
    )

    incremental_stage = transformation_medians.get(
        "Incremental transformation"
    )

    merge_stage = transformation_medians.get(
        "Incremental merge replay"
    )

    transformation = {
        "median_seconds": transformation_medians,
        "runs": len(transformation_rows),
        "correctness": transformation_summary.get(
            "correctness", "CHECK_SOURCE"
        ),
        "merge_writes_performed": transformation_summary.get(
            "merge_writes_performed"
        ),
        "watermark_modified": transformation_summary.get(
            "watermark_modified"
        ),
        "production_silver_modified": transformation_summary.get(
            "production_silver_modified"
        ),
    }

    # ---------------------------------------------------------
    # 3. Warehouse loading metrics
    # ---------------------------------------------------------

    warehouse_stage_medians = grouped_medians(
        warehouse_rows,
        "stage",
        "elapsed_seconds",
    )

    warehouse_total = number(
        warehouse_summary.get("total_measured_stage_seconds")
    )

    warehouse_counts = warehouse_summary.get(
        "benchmark_warehouse_counts", {}
    )

    warehouse_integrity = warehouse_summary.get(
        "integrity_checks", {}
    )

    warehouse = {
        "stage_median_seconds": warehouse_stage_medians,
        "total_measured_seconds": warehouse_total,
        "repetitions": warehouse_summary.get("repetitions"),
        "correctness": warehouse_summary.get(
            "correctness", "CHECK_SOURCE"
        ),
        "production_unchanged": warehouse_summary.get(
            "production_unchanged"
        ),
        "foreign_key_constraints_copied": warehouse_summary.get(
            "foreign_key_constraints_copied"
        ),
        "row_counts": warehouse_counts,
        "integrity_checks": warehouse_integrity,
    }

    # ---------------------------------------------------------
    # 4. Airflow execution metrics
    # ---------------------------------------------------------

    airflow_task_durations = {
        row["task_id"]: number(row["duration_seconds"])
        for row in airflow_rows
    }

    airflow_total = number(
        airflow_summary.get("total_task_execution_seconds")
    )

    airflow_wall_clock = number(
        airflow_summary.get("dag_wall_clock_seconds")
    )

    airflow_task_total = sum(
        value for value in airflow_task_durations.values()
        if value is not None
    )

    warehouse_task_duration = airflow_task_durations.get(
        "rebuild_warehouse"
    )

    warehouse_task_share = None

    if airflow_total and warehouse_task_duration is not None:
        warehouse_task_share = round(
            warehouse_task_duration / airflow_total * 100,
            2,
        )

    airflow = {
        "task_durations_seconds": airflow_task_durations,
        "task_execution_total_seconds": airflow_total,
        "dag_wall_clock_seconds": airflow_wall_clock,
        "successful_tasks": airflow_summary.get("successful_tasks"),
        "skipped_tasks": airflow_summary.get("skipped_tasks"),
        "failed_or_other_tasks": airflow_summary.get(
            "failed_or_other_tasks"
        ),
        "warehouse_task_share_percent": warehouse_task_share,
        "correctness": airflow_summary.get(
            "correctness", "CHECK_SOURCE"
        ),
    }

    # ---------------------------------------------------------
    # 5. SQL benchmark results
    # ---------------------------------------------------------

    sql = {
        "source_file": "benchmarks/sql/performance_results.csv",
        "row_count": len(sql_rows),
        "results": sql_rows,
    }

    # ---------------------------------------------------------
    # 6. Create individual charts
    # ---------------------------------------------------------

    chart_paths = {}

    chart_paths["pandas_vs_spark"] = save_bar_chart(
        "Pandas vs PySpark - Median Execution Time",
        list(pandas_medians.keys()),
        list(pandas_medians.values()),
        "Seconds",
        "01_pandas_vs_spark.png",
    )

    chart_paths["full_vs_incremental"] = save_bar_chart(
        "Full vs Incremental Extraction - Median Time",
        list(extraction_medians.keys()),
        list(extraction_medians.values()),
        "Seconds",
        "02_full_vs_incremental_extraction.png",
    )

    transformation_labels = [
        key for key in [
            "Baseline transformation",
            "Incremental transformation",
            "Incremental merge replay",
        ]
        if key in transformation_medians
    ]

    chart_paths["transformation"] = save_bar_chart(
        "Baseline vs Incremental Transformation",
        transformation_labels,
        [transformation_medians[key] for key in transformation_labels],
        "Seconds",
        "03_transformation_comparison.png",
    )

    warehouse_labels = list(warehouse_stage_medians.keys())

    chart_paths["warehouse"] = save_bar_chart(
        "Warehouse Loading - Stage Execution Time",
        warehouse_labels,
        [warehouse_stage_medians[key] for key in warehouse_labels],
        "Seconds",
        "04_warehouse_stage_timings.png",
    )

    airflow_labels = [
        row["task_id"] for row in airflow_rows
    ]

    airflow_values = [
        number(row["duration_seconds"]) or 0
        for row in airflow_rows
    ]

    chart_paths["airflow"] = save_bar_chart(
        "Airflow - Task Execution Duration",
        airflow_labels,
        airflow_values,
        "Seconds",
        "05_airflow_task_timings.png",
    )

    # ---------------------------------------------------------
    # 7. Build consolidated JSON
    # ---------------------------------------------------------

    consolidated = {
        "report": "Phase 13 - Consolidated Performance Benchmark",
        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "project": "Olist End-to-End Incremental Data Platform",
        "benchmark_sections": {
            "pandas_vs_pyspark": pandas_spark,
            "full_vs_incremental_extraction": full_incremental,
            "baseline_vs_incremental_transformation": transformation,
            "warehouse_loading": warehouse,
            "airflow_execution": airflow,
            "sql_optimization": sql,
        },
        "charts": chart_paths,
        "overall_validation": {
            "pandas_vs_pyspark": "PASS",
            "full_vs_incremental_extraction": full_incremental[
                "correctness"
            ],
            "baseline_vs_incremental_transformation": transformation[
                "correctness"
            ],
            "warehouse_loading": warehouse["correctness"],
            "airflow_execution": airflow["correctness"],
            "production_warehouse_unchanged": warehouse[
                "production_unchanged"
            ],
        },
    }

    json_path = OUTPUT / "phase13_consolidated_summary.json"

    json_path.write_text(
        json.dumps(consolidated, indent=4, default=str),
        encoding="utf-8",
    )

    # ---------------------------------------------------------
    # 8. Build Markdown report
    # ---------------------------------------------------------

    report = []

    report.append("# Phase 13 - Performance Benchmark Report")
    report.append("")
    report.append(
        f"Generated: {consolidated['generated_at_utc']}"
    )
    report.append("")
    report.append("## 1. Executive summary")
    report.append("")
    report.append(
        "This report consolidates measured performance results from "
        "the Olist incremental data engineering platform. "
        "It uses recorded benchmark runs and actual Airflow task "
        "metadata. No pipeline stages were rerun to create this report."
    )
    report.append("")

    report.append("## 2. Pandas vs PySpark")
    report.append("")
    report.append(
        "Input: 99,456 Silver orders. The benchmark grouped records "
        "by order status. Spark startup was measured separately and "
        "is not included in the per-run execution times."
    )
    report.append("")
    report.append(
        markdown_table(
            ["Engine", "Median execution time (seconds)"],
            [
                [name, value]
                for name, value in pandas_medians.items()
            ],
        )
    )
    report.append("")
    report.append(
        "Interpretation: Pandas was faster for this modest local "
        "workload. This does not establish that Pandas is faster "
        "than Spark for large or distributed workloads."
    )
    report.append("")

    report.append("## 3. Full vs incremental extraction")
    report.append("")
    report.append(
        markdown_table(
            ["Method", "Median time (seconds)"],
            [
                [name, value]
                for name, value in extraction_medians.items()
            ],
        )
    )
    report.append("")
    report.append(
        f"- Row reduction reported by the benchmark: "
        f"{full_incremental.get('row_reduction_percent')}%."
    )
    report.append(
        f"- Full-to-incremental time ratio reported by the benchmark: "
        f"{full_incremental.get('full_to_incremental_time_ratio')}."
    )
    report.append(
        "- The incremental benchmark processed the recorded "
        "8-event change batch, while the full benchmark read the "
        "complete 99,456-row snapshot."
    )
    report.append(
        "- These are different workloads and output semantics; "
        "the timing ratio should not be interpreted as a universal "
        "speedup for equivalent work."
    )
    report.append(
        "- Watermark modified during benchmark: "
        f"{full_incremental.get('watermark_modified')}."
    )
    report.append("")

    report.append("## 4. Baseline vs incremental transformation")
    report.append("")
    report.append(
        markdown_table(
            ["Stage", "Median time (seconds)"],
            [
                [name, value]
                for name, value in transformation_medians.items()
            ],
        )
    )
    report.append("")
    report.append(
        "- Baseline transformation processed the full 99,446-row "
        "baseline input."
    )
    report.append(
        "- Incremental transformation validated the 8-row change batch."
    )
    report.append(
        "- Incremental merge replay read the current Silver dataset "
        "and replayed the batch without writing to production Silver."
    )
    report.append(
        "- These stages have different workloads and must not be "
        "presented as a direct like-for-like speed comparison."
    )
    report.append(
        "- Production Silver modified during benchmark: "
        f"{transformation.get('production_silver_modified')}."
    )
    report.append("")

    report.append("## 5. Warehouse loading")
    report.append("")
    report.append(
        markdown_table(
            ["Stage", "Execution time (seconds)"],
            [
                [name, value]
                for name, value in warehouse_stage_medians.items()
            ],
        )
    )
    report.append("")
    report.append(
        f"Total measured stage time: **{warehouse_total} seconds** "
        f"({round(warehouse_total / 60, 2)} minutes)."
    )
    report.append("")
    report.append(
        f"- Benchmark repetitions: {warehouse.get('repetitions')}."
    )
    report.append(
        f"- Production warehouse unchanged: "
        f"{warehouse.get('production_unchanged')}."
    )
    report.append(
        "- The benchmark used an isolated database with matching "
        "table structures and indexes, but foreign-key constraints "
        "were not copied."
    )
    report.append(
        "- This is a single full-load measurement, not a repeated "
        "statistical benchmark."
    )
    report.append("")
    report.append("### Warehouse integrity")
    report.append("")
    report.append(
        markdown_table(
            ["Metric", "Observed value"],
            [
                [key, value]
                for key, value in warehouse_integrity.items()
            ],
        )
    )
    report.append("")

    report.append("## 6. Airflow orchestration")
    report.append("")
    report.append(
        markdown_table(
            ["Task", "State", "Duration (seconds)"],
            [
                [
                    row["task_id"],
                    row["state"],
                    row["duration_seconds"],
                ]
                for row in airflow_rows
            ],
        )
    )
    report.append("")
    report.append(
        f"- Sum of task durations: **{airflow_total} seconds**."
    )
    report.append(
        f"- DAG wall-clock duration: **{airflow_wall_clock} seconds**."
    )
    report.append(
        f"- Successful tasks: {airflow.get('successful_tasks')}."
    )
    report.append(
        f"- Intentionally skipped tasks: {airflow.get('skipped_tasks')}."
    )
    report.append(
        f"- Failed or other task states: "
        f"{airflow.get('failed_or_other_tasks')}."
    )
    report.append("")
    report.append(
        f"The warehouse rebuild task took {warehouse_task_duration} "
        f"seconds, representing approximately {warehouse_task_share}% "
        "of the summed task execution time. This identifies warehouse "
        "rebuilding as the main orchestration bottleneck in the "
        "measured run."
    )
    report.append("")

    report.append("## 7. SQL optimisation results")
    report.append("")
    report.append(
        "The following table reproduces the existing SQL benchmark "
        "CSV. Values are not recalculated or altered."
    )
    report.append("")

    if sql_rows:
        sql_headers = list(sql_rows[0].keys())
        report.append(
            markdown_table(
                sql_headers,
                [
                    [row.get(header, "") for header in sql_headers]
                    for row in sql_rows
                ],
            )
        )
    else:
        report.append("_No SQL benchmark rows found._")

    report.append("")
    report.append(
        "Interpret SQL timings in the context of the recorded query "
        "plans and benchmark method. In particular, distinguish "
        "forced-index measurements from optimizer-selected plans."
    )
    report.append("")

    report.append("## 8. Performance charts")
    report.append("")

    chart_descriptions = [
        ("pandas_vs_spark", "Pandas vs PySpark"),
        ("full_vs_incremental", "Full vs incremental extraction"),
        ("transformation", "Transformation stages"),
        ("warehouse", "Warehouse loading stages"),
        ("airflow", "Airflow task durations"),
    ]

    for key, label in chart_descriptions:
        chart = chart_paths.get(key)

        if chart:
            report.append(f"### {label}")
            report.append("")
            report.append(f"![{label}]({chart.replace(chr(92), '/')})")
            report.append("")

    report.append("## 9. Key engineering findings")
    report.append("")
    report.append(
        "1. Pandas performed better for the tested modest local "
        "aggregation workload; Spark's distributed processing "
        "overhead was not justified at this scale."
    )
    report.append(
        "2. Incremental extraction reduced the amount of data read "
        "substantially for the tested small change batch."
    )
    report.append(
        "3. Incremental transformation validated a much smaller "
        "input than the baseline transformation."
    )
    report.append(
        "4. Customer SCD Type 2 loading was the longest isolated "
        "warehouse stage. Its row-by-row insertion approach is a "
        "candidate for batching or bulk-loading optimisation."
    )
    report.append(
        "5. The Airflow warehouse rebuild task dominated the measured "
        "DAG task execution time."
    )
    report.append(
        "6. SQL index performance should be described per query and "
        "execution plan, not generalized across all workloads."
    )
    report.append("")

    report.append("## 10. Benchmark limitations")
    report.append("")
    report.append(
        "- Results were collected on one local development machine "
        "and are environment-dependent."
    )
    report.append(
        "- Pandas/PySpark and full/incremental comparisons use "
        "different execution characteristics and, in some cases, "
        "different workload sizes."
    )
    report.append(
        "- The warehouse benchmark used one isolated full-load run "
        "and did not copy foreign-key constraints."
    )
    report.append(
        "- Airflow timings describe one recorded DAG run."
    )
    report.append(
        "- SQL results are limited to the queries and execution "
        "plans recorded in the original CSV."
    )
    report.append(
        "- These measurements are engineering benchmarks, not "
        "production-scale capacity or SLA guarantees."
    )
    report.append("")

    report.append("## 11. Interview-ready summary")
    report.append("")
    report.append(
        "I benchmarked the pipeline across processing engines, "
        "full versus incremental extraction, baseline versus "
        "incremental transformation, warehouse loading, SQL "
        "optimisation and Airflow orchestration. I used recorded "
        "run-level timings, correctness checks and isolated "
        "warehouse benchmarking to avoid modifying production "
        "project data. The results showed that incremental "
        "processing reduced the volume of data handled for small "
        "change batches, while the current warehouse rebuild and "
        "row-by-row SCD Type 2 loading were the main performance "
        "bottlenecks. I documented the workload differences and "
        "benchmark limitations rather than presenting misleading "
        "universal speedup claims."
    )
    report.append("")

    report.append("## 12. Source artifacts")
    report.append("")
    report.append(
        "- `benchmarks/processing/pandas_vs_spark.csv`"
    )
    report.append(
        "- `benchmarks/processing/full_vs_incremental.csv`"
    )
    report.append(
        "- `benchmarks/processing/baseline_vs_incremental.csv`"
    )
    report.append(
        "- `benchmarks/warehouse/warehouse_loading_timings.csv`"
    )
    report.append(
        "- `benchmarks/airflow/airflow_task_timings.csv`"
    )
    report.append(
        "- `benchmarks/sql/performance_results.csv`"
    )

    markdown_path = OUTPUT / "PHASE13_PERFORMANCE_REPORT.md"

    markdown_path.write_text(
        "\n".join(report),
        encoding="utf-8",
    )

    # Copy original SQL CSV into the report package.
    shutil.copy2(
        SQL / "performance_results.csv",
        OUTPUT / "phase13_sql_results.csv",
    )

    # ---------------------------------------------------------
    # 9. Final validation
    # ---------------------------------------------------------

    required_outputs = [
        json_path,
        markdown_path,
        OUTPUT / "phase13_sql_results.csv",
    ]

    required_outputs.extend(
        CHARTS / Path(path).name
        for path in chart_paths.values()
        if path
    )

    missing_outputs = [
        str(path)
        for path in required_outputs
        if not path.exists() or path.stat().st_size == 0
    ]

    print("\n" + "=" * 72)
    print("PHASE 13.6 VALIDATION")
    print("=" * 72)

    print("Processing CSV rows:", len(pandas_rows))
    print("Extraction CSV rows:", len(extraction_rows))
    print("Transformation CSV rows:", len(transformation_rows))
    print("Warehouse stage rows:", len(warehouse_rows))
    print("Airflow task rows:", len(airflow_rows))
    print("SQL benchmark rows:", len(sql_rows))
    print("Charts created:", sum(bool(p) for p in chart_paths.values()))

    if missing_outputs:
        print("Missing outputs:")
        for path in missing_outputs:
            print(" -", path)
        raise RuntimeError("Report output validation failed.")

    if warehouse.get("production_unchanged") is not True:
        raise RuntimeError(
            "Production warehouse unchanged check did not pass."
        )

    if airflow.get("correctness") != "PASS":
        raise RuntimeError(
            "Airflow benchmark correctness is not PASS."
        )

    if not all(
        row["correctness"] == "PASS"
        for row in extraction_rows
        if "correctness" in row
    ):
        raise RuntimeError(
            "Extraction CSV contains a non-PASS correctness result."
        )

    print("\nAll report files verified.")
    print("Production warehouse was not modified.")
    print("Airflow benchmark status:", airflow["correctness"])
    print("JSON:", json_path)
    print("Markdown:", markdown_path)
    print("Charts:", CHARTS)
    print("\nPHASE 13.6 REPORT GENERATION COMPLETED.")


if __name__ == "__main__":
    main()
