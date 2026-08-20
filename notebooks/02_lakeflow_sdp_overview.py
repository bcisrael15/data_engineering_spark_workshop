# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Lakeflow SDP Overview
# MAGIC ### From imperative PySpark to *declarative* pipelines
# MAGIC
# MAGIC In Notebook 1 you wrote **imperative** PySpark: *you* decided the order, managed
# MAGIC intermediate DataFrames, and would have to manage writes, checkpoints, retries,
# MAGIC and incremental logic yourself.
# MAGIC
# MAGIC **Lakeflow declarative pipelines** (the engine contributed to Apache Spark as
# MAGIC *Spark Declarative Pipelines*; the older name was *Delta Live Tables / DLT*)
# MAGIC flips this: you **declare the tables you want and how they relate**, and the
# MAGIC pipeline engine handles:
# MAGIC
# MAGIC * dependency resolution & execution order (it builds the DAG),
# MAGIC * incremental processing + checkpoints for streaming sources,
# MAGIC * data-quality **expectations**,
# MAGIC * retries, and a live lineage/monitoring UI.
# MAGIC
# MAGIC > This notebook is a **guided tour**. The pipeline itself lives in
# MAGIC > `src/pipelines/finance_utilization/{01_bronze,02_silver,03_gold}.py`.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Imperative vs. declarative — the same utilization table
# MAGIC
# MAGIC **Imperative (Notebook 1):**
# MAGIC ```python
# MAGIC df = spark.read.csv(...)          # you read
# MAGIC agg = df.groupBy(...).agg(...)    # you transform
# MAGIC agg.write.saveAsTable(...)        # you manage the write + refresh + schedule
# MAGIC ```
# MAGIC
# MAGIC **Declarative (Lakeflow):**
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC
# MAGIC @dp.materialized_view(name="gold_weekly_utilization")
# MAGIC def gold_weekly_utilization():
# MAGIC     entries = spark.read.table("silver_time_entries")   # reference other tables by name
# MAGIC     consultants = spark.read.table("silver_consultants")
# MAGIC     return entries.groupBy(...).join(...)               # just return the DataFrame
# MAGIC ```
# MAGIC The function **returns** the DataFrame that defines the table. The engine figures
# MAGIC out that `gold_weekly_utilization` depends on `silver_*`, and runs them in order.
# MAGIC
# MAGIC > 📎 **You'll still see the older `dlt` API** in existing code — `import dlt`,
# MAGIC > `@dlt.table`, `dlt.read(...)`. It still works on Databricks and maps 1:1:
# MAGIC > `@dlt.table`→`@dp.table` (streaming) or `@dp.materialized_view` (batch);
# MAGIC > `dlt.read`→`spark.read.table`; `dlt.read_stream`→`spark.readStream.table`.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · The medallion architecture in this pipeline
# MAGIC
# MAGIC | Layer | Tables | Kind | Why |
# MAGIC |---|---|---|---|
# MAGIC | **Bronze** | `bronze_time_entries` | **Streaming table** (Auto Loader) | Append-only feed of weekly files |
# MAGIC | **Bronze** | `bronze_consultants/clients/projects/opportunities` | **Materialized view** | Small, slowly-changing dims |
# MAGIC | **Silver** | `silver_time_entries` | **Streaming table** | Cleaned + quality-checked, keeps incremental semantics |
# MAGIC | **Silver** | `silver_consultants/projects/opportunities` | **Materialized view** | Typed & enriched dims |
# MAGIC | **Gold** | `gold_weekly_utilization`, `gold_project_financials`, `gold_practice_demand_vs_capacity` | **Materialized view** | Business metrics, recomputed from silver |

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · Batch vs. Streaming — the key distinction
# MAGIC
# MAGIC **Streaming table** (`@dp.table`, reads via `spark.readStream.table(...)`)
# MAGIC * For **append-only / continuously arriving** data (our weekly timesheet files).
# MAGIC * Processes **only new data** each run — reads each input file **once**, tracked
# MAGIC   by a checkpoint SDP manages for you.
# MAGIC * Backed by **Auto Loader** here: drop a new `time_entries_*.csv` in the Volume
# MAGIC   and the next run ingests just that file.
# MAGIC
# MAGIC **Materialized view** (`@dp.materialized_view`, reads via `spark.read.table(...)`)
# MAGIC * For data that can be **fully recomputed** from its sources (our dims + gold
# MAGIC   aggregates).
# MAGIC * Always reflects the **current** state of inputs; SDP recomputes efficiently.
# MAGIC
# MAGIC 👉 Rule of thumb: **ingest = streaming** (cheap, incremental), **aggregate/serve
# MAGIC = materialized view** (always-correct, recomputed). You can mix both freely, as
# MAGIC this pipeline does.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Data quality with expectations
# MAGIC From `02_silver.py`:
# MAGIC ```python
# MAGIC @dp.expect_or_drop("valid_hours", "hours > 0 AND hours <= 40")   # drop bad rows
# MAGIC @dp.expect("billable_has_project", "charge_code != 'BILLABLE' OR project_id IS NOT NULL")  # warn only
# MAGIC ```
# MAGIC * `expect` → record the violation rate (visible in the pipeline UI), keep the row.
# MAGIC * `expect_or_drop` → drop violating rows (quarantine bad data out of silver).
# MAGIC * `expect_or_fail` → stop the pipeline (use for non-negotiable invariants).
# MAGIC
# MAGIC This is data-contract enforcement **as code**, tracked run-over-run.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5 · Run it, then explore the results
# MAGIC Start the **ConsultCo Finance Utilization** pipeline (Workflows ▸ Pipelines, or
# MAGIC `databricks bundle run`). Once it's populated the tables,
# MAGIC the queries below work. Set the widgets to match your deploy.

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "spark_workshop")
spark.sql(f"USE `{dbutils.widgets.get('catalog')}`.`{dbutils.widgets.get('schema')}`")

# COMMAND ----------
# MAGIC %md ### Utilization by practice (from `gold_weekly_utilization`)

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT practice,
# MAGIC        round(avg(utilization_pct), 1) AS avg_utilization_pct,
# MAGIC        round(avg(target_utilization_pct), 1) AS avg_target_pct
# MAGIC FROM gold_weekly_utilization
# MAGIC GROUP BY practice
# MAGIC ORDER BY avg_utilization_pct DESC;

# COMMAND ----------
# MAGIC %md ### Project margins (from `gold_project_financials`)

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT project_name, client_name, revenue_usd, cost_usd, margin_usd, margin_pct,
# MAGIC        budget_hours_burn_pct
# MAGIC FROM gold_project_financials
# MAGIC WHERE status = 'Active'
# MAGIC ORDER BY margin_pct ASC          -- surface the thin-margin engagements first
# MAGIC LIMIT 15;

# COMMAND ----------
# MAGIC %md ### Demand vs. capacity for labor planning (from `gold_practice_demand_vs_capacity`)

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT practice, headcount, weekly_billable_capacity_hours,
# MAGIC        open_opportunities, weighted_demand_hours, demand_vs_capacity_ratio
# MAGIC FROM gold_practice_demand_vs_capacity
# MAGIC ORDER BY demand_vs_capacity_ratio DESC;      -- highest = most under-capacity

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6 · The expectations already fired — here's how to see it
# MAGIC The dataset **includes an intentionally-bad file**,
# MAGIC `time_entries_2025-07-07_dirty.csv` (17 rows crafted to violate the silver
# MAGIC expectations). It was ingested along with everything else, so the quality rules
# MAGIC **already ran** on your first pipeline update — there's nothing extra to do.
# MAGIC
# MAGIC See it two ways:
# MAGIC * **Pipeline UI ▸ Data Quality tab** on `silver_time_entries` — `valid_hours`,
# MAGIC   `has_consultant`, `valid_week` show **dropped** rows; `billable_has_project`
# MAGIC   shows **warnings** (kept). This is the "aha": quality rules enforced every run.
# MAGIC * **The queries below** — the same story without leaving the notebook.
# MAGIC
# MAGIC > 🎬 **Optional live version:** to *watch* it happen, hold the dirty file back
# MAGIC > during setup (load only the 26 clean weeks), run the pipeline, then land the
# MAGIC > dirty file and re-run — Auto Loader ingests just that file and the Data Quality
# MAGIC > tab lights up live:
# MAGIC > ```bash
# MAGIC > databricks fs cp data/landing/time_entries/time_entries_2025-07-07_dirty.csv \
# MAGIC >   dbfs:/Volumes/<catalog>/<schema>/landing/time_entries/ -p <profile>
# MAGIC > ```

# COMMAND ----------
# MAGIC %md ### Weeks ingested (27 — the 26 clean weeks + the dirty week)
# MAGIC %sql
# MAGIC SELECT count(DISTINCT week_start_date) AS weeks_ingested,
# MAGIC        min(week_start_date) AS first_week,
# MAGIC        max(week_start_date) AS latest_week
# MAGIC FROM bronze_time_entries;

# COMMAND ----------
# MAGIC %md ### The drops: bronze has the bad rows, silver quarantined them
# MAGIC For the dirty week, bronze keeps all 17 raw rows; silver keeps only the 8 that
# MAGIC passed the `expect_or_drop` rules.

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT 'bronze' AS layer, count(*) AS rows_for_dirty_week
# MAGIC FROM bronze_time_entries WHERE week_start_date = DATE'2025-07-07'
# MAGIC UNION ALL
# MAGIC SELECT 'silver', count(*)
# MAGIC FROM silver_time_entries WHERE week_start_date = DATE'2025-07-07';

# COMMAND ----------
# MAGIC %md ### Expectation metrics straight from the pipeline event log
# MAGIC SDP records every expectation's pass/fail counts. `event_log()` is a
# MAGIC table-valued function over a pipeline's event log — it just needs the pipeline
# MAGIC id. The cell below finds it **by name** (via the SDK that ships in the runtime,
# MAGIC so it works offline), then runs the query — no id to paste.

# COMMAND ----------
from databricks.sdk import WorkspaceClient

# Match the pipeline by name (dev deploys prefix it, e.g. "[dev user] ...").
PIPELINE_NAME_SUFFIX = "ConsultCo Finance Utilization"
w = WorkspaceClient()
matches = [p for p in w.pipelines.list_pipelines() if p.name and p.name.endswith(PIPELINE_NAME_SUFFIX)]
assert matches, f"No pipeline whose name ends with '{PIPELINE_NAME_SUFFIX}' was found."
pipeline_id = matches[0].pipeline_id
print(f"Using pipeline: {matches[0].name}  ({pipeline_id})")

expectations = spark.sql(f"""
    SELECT
      timestamp,
      expectation.name           AS expectation,
      expectation.dataset        AS dataset,
      expectation.passed_records,
      expectation.failed_records
    FROM (
      SELECT timestamp,
             explode(from_json(
               details:flow_progress:data_quality:expectations,
               'array<struct<name:string,dataset:string,passed_records:long,failed_records:long>>'
             )) AS expectation
      FROM event_log('{pipeline_id}')
      WHERE event_type = 'flow_progress'
        AND details:flow_progress:data_quality:expectations IS NOT NULL
    )
    WHERE expectation.failed_records > 0
    ORDER BY timestamp DESC
""")
display(expectations)
