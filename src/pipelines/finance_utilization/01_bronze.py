# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — raw ingestion
# MAGIC
# MAGIC **Lakeflow SDP** (Spark Declarative Pipelines — formerly *Delta Live Tables* /
# MAGIC *DLT*; the Python API is still imported as `dlt`). You declare the tables you
# MAGIC *want*; the pipeline engine works out the order, incremental processing,
# MAGIC checkpoints, and retries.
# MAGIC
# MAGIC Two ingestion styles live side by side here:
# MAGIC * **Streaming tables** (`spark.readStream` + Auto Loader) for the append-only
# MAGIC   `time_entries` feed — new weekly files are picked up incrementally.
# MAGIC * **Materialized views** (`spark.read`) for the small reference dimensions.

# COMMAND ----------
import dlt
from pyspark.sql import functions as F

# Pipeline configuration (set in resources/finance_utilization.pipeline.yml).
# landing_root points at a Unity Catalog Volume, e.g.
#   /Volumes/<catalog>/<schema>/landing
LANDING_ROOT = spark.conf.get("workshop.landing_root")
DIMS_PATH = f"{LANDING_ROOT}/dimensions"
TIME_ENTRIES_PATH = f"{LANDING_ROOT}/time_entries"


# COMMAND ----------
# MAGIC %md
# MAGIC ## Streaming ingest: `bronze_time_entries` (Auto Loader)
# MAGIC Auto Loader (`cloudFiles`) tracks which files it has already seen, so each
# MAGIC pipeline run only processes *new* weekly CSVs. In SDP the checkpoint/schema
# MAGIC location is managed for you — no manual `checkpointLocation` needed.

# COMMAND ----------
@dlt.table(
    name="bronze_time_entries",
    comment="Raw weekly timesheet rows, ingested incrementally from the landing volume via Auto Loader.",
    table_properties={"quality": "bronze"},
)
def bronze_time_entries():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        # Schema hints keep types stable across files (Auto Loader would otherwise
        # infer everything as string). We keep it permissive at bronze on purpose.
        .option(
            "cloudFiles.schemaHints",
            "hours double, week_start_date date, billable_flag boolean, "
            "approved_flag boolean, submitted_ts timestamp",
        )
        .load(TIME_ENTRIES_PATH)
        # Lightweight provenance — cheap to add, invaluable when debugging.
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


# COMMAND ----------
# MAGIC %md
# MAGIC ## Batch ingest: reference dimensions (Materialized Views)
# MAGIC These are small and change slowly, so a full refresh each run is fine.

# COMMAND ----------
def _read_dim(filename: str):
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load(f"{DIMS_PATH}/{filename}")
    )


@dlt.table(name="bronze_consultants", comment="Workforce reference data.",
           table_properties={"quality": "bronze"})
def bronze_consultants():
    return _read_dim("consultants.csv")


@dlt.table(name="bronze_clients", comment="Client reference data.",
           table_properties={"quality": "bronze"})
def bronze_clients():
    return _read_dim("clients.csv")


@dlt.table(name="bronze_projects", comment="Engagement / project reference data.",
           table_properties={"quality": "bronze"})
def bronze_projects():
    return _read_dim("projects.csv")


@dlt.table(name="bronze_opportunities", comment="Sales pipeline (future demand).",
           table_properties={"quality": "bronze"})
def bronze_opportunities():
    return _read_dim("opportunities.csv")
