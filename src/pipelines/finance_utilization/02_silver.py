# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — cleaned & validated
# MAGIC
# MAGIC Silver is where we enforce **data quality** and shape data into trustworthy,
# MAGIC analytics-ready tables. SDP **expectations** (`@dlt.expect*`) declare the rules;
# MAGIC the pipeline tracks pass/fail rates and (optionally) drops or fails on bad rows.

# COMMAND ----------
import dlt
from pyspark.sql import functions as F


# COMMAND ----------
# MAGIC %md
# MAGIC ## `silver_time_entries` — streaming, with quality expectations
# MAGIC * `expect_or_drop` — drop rows that violate the rule (bad data quarantined out).
# MAGIC * `expect` — record a warning but keep the row.
# MAGIC
# MAGIC We read the bronze streaming table with `dlt.read_stream(...)`, which keeps the
# MAGIC incremental (append) semantics flowing through the pipeline.

# COMMAND ----------
@dlt.table(
    name="silver_time_entries",
    comment="Validated timesheet entries: known hours range, valid charge codes.",
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("valid_hours", "hours > 0 AND hours <= 40")
@dlt.expect_or_drop("has_consultant", "consultant_id IS NOT NULL")
@dlt.expect_or_drop("valid_week", "week_start_date IS NOT NULL")
@dlt.expect("billable_has_project", "charge_code != 'BILLABLE' OR project_id IS NOT NULL")
def silver_time_entries():
    return (
        dlt.read_stream("bronze_time_entries")
        # empty project_id string -> proper NULL
        .withColumn(
            "project_id",
            F.when(F.trim(F.col("project_id")) == "", None).otherwise(F.col("project_id")),
        )
        .withColumn("charge_code", F.upper(F.trim(F.col("charge_code"))))
        .select(
            "entry_id", "consultant_id", "project_id", "charge_code",
            "week_start_date", "hours", "billable_flag", "approved_flag",
            "submitted_ts", "_ingested_at", "_source_file",
        )
    )


# COMMAND ----------
# MAGIC %md
# MAGIC ## `silver_consultants` — typed & enriched dimension
# MAGIC A materialized view; we add a couple of derived attributes used downstream.

# COMMAND ----------
@dlt.table(
    name="silver_consultants",
    comment="Consultants with standard weekly cost and a tenure bucket.",
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("valid_capacity", "weekly_capacity_hours > 0")
def silver_consultants():
    return (
        dlt.read("bronze_consultants")
        .withColumn("weekly_cost_usd", F.col("cost_rate_usd_hr") * F.col("weekly_capacity_hours"))
        .withColumn(
            "tenure_years",
            F.round(F.datediff(F.current_date(), F.col("hire_date")) / 365.25, 1),
        )
    )


@dlt.table(name="silver_projects", comment="Projects joined to client attributes.",
           table_properties={"quality": "silver"})
def silver_projects():
    projects = dlt.read("bronze_projects")
    clients = dlt.read("bronze_clients")
    # Small dimension -> broadcast join (a best practice we cover in Notebook 1).
    return projects.join(F.broadcast(clients), on="client_id", how="left")


@dlt.table(name="silver_opportunities", comment="Pipeline with probability-weighted demand hours.",
           table_properties={"quality": "silver"})
@dlt.expect("valid_probability", "probability_pct BETWEEN 0 AND 100")
def silver_opportunities():
    return (
        dlt.read("bronze_opportunities")
        .withColumn(
            "weighted_forecast_hours",
            F.col("forecast_hours") * F.col("probability_pct") / 100.0,
        )
    )
