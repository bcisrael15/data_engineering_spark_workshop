# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — business-level metrics
# MAGIC
# MAGIC Gold tables answer the finance team's actual questions. They are
# MAGIC **materialized views**: each refresh recomputes the aggregate from silver, so
# MAGIC the numbers always reflect the latest timesheets that have streamed in.

# COMMAND ----------
from pyspark import pipelines as dp
from pyspark.sql import functions as F


# COMMAND ----------
# MAGIC %md
# MAGIC ## `gold_weekly_utilization`
# MAGIC Utilization = billable hours ÷ capacity, per consultant per week, enriched with
# MAGIC level / practice / region so it can be sliced any way the finance team wants.

# COMMAND ----------
@dp.materialized_view(
    name="gold_weekly_utilization",
    comment="Per-consultant weekly utilization vs. target.",
    table_properties={"quality": "gold"},
)
def gold_weekly_utilization():
    entries = spark.read.table("silver_time_entries")
    consultants = spark.read.table("silver_consultants")

    weekly = (
        entries.groupBy("consultant_id", "week_start_date")
        .agg(
            F.sum(F.when(F.col("billable_flag"), F.col("hours")).otherwise(0)).alias("billable_hours"),
            F.sum("hours").alias("logged_hours"),
        )
    )

    return (
        weekly.join(F.broadcast(consultants), on="consultant_id", how="left")
        .withColumn(
            "utilization_pct",
            F.round(F.col("billable_hours") / F.col("weekly_capacity_hours") * 100, 1),
        )
        .withColumn("target_utilization_pct", F.col("target_utilization_pct"))
        .withColumn(
            "vs_target_pct",
            F.round(
                F.col("billable_hours") / F.col("weekly_capacity_hours") * 100
                - F.col("target_utilization_pct"),
                1,
            ),
        )
        .select(
            "week_start_date", "consultant_id", "full_name", "level", "practice",
            "region", "billable_hours", "logged_hours", "weekly_capacity_hours",
            "utilization_pct", "target_utilization_pct", "vs_target_pct",
        )
    )


# COMMAND ----------
# MAGIC %md
# MAGIC ## `gold_project_financials`
# MAGIC Revenue (billable hours × bill rate), cost (all hours × cost rate), margin, and
# MAGIC budget burn per project. Each timesheet row is costed at the consultant's rate.

# COMMAND ----------
@dp.materialized_view(
    name="gold_project_financials",
    comment="Revenue, cost, margin, and budget burn per project.",
    table_properties={"quality": "gold"},
)
def gold_project_financials():
    entries = spark.read.table("silver_time_entries").filter(F.col("project_id").isNotNull())
    consultants = spark.read.table("silver_consultants").select(
        "consultant_id", "bill_rate_usd_hr", "cost_rate_usd_hr"
    )
    projects = spark.read.table("silver_projects")

    costed = (
        entries.join(F.broadcast(consultants), on="consultant_id", how="left")
        .withColumn(
            "revenue_usd",
            F.when(F.col("billable_flag"), F.col("hours") * F.col("bill_rate_usd_hr")).otherwise(0),
        )
        .withColumn("cost_usd", F.col("hours") * F.col("cost_rate_usd_hr"))
    )

    by_project = costed.groupBy("project_id").agg(
        F.round(F.sum("revenue_usd"), 2).alias("revenue_usd"),
        F.round(F.sum("cost_usd"), 2).alias("cost_usd"),
        F.sum("hours").alias("hours_logged"),
        F.sum(F.when(F.col("billable_flag"), F.col("hours")).otherwise(0)).alias("billable_hours"),
    )

    return (
        by_project.join(F.broadcast(projects), on="project_id", how="left")
        .withColumn("margin_usd", F.round(F.col("revenue_usd") - F.col("cost_usd"), 2))
        .withColumn(
            "margin_pct",
            F.round(
                F.when(F.col("revenue_usd") > 0,
                       (F.col("revenue_usd") - F.col("cost_usd")) / F.col("revenue_usd") * 100)
                .otherwise(0),
                1,
            ),
        )
        .withColumn(
            "budget_hours_burn_pct",
            F.round(F.col("hours_logged") / F.col("budget_hours") * 100, 1),
        )
        .select(
            "project_id", "project_name", "client_name", "practice", "project_type",
            "status", "revenue_usd", "cost_usd", "margin_usd", "margin_pct",
            "hours_logged", "billable_hours", "budget_hours", "budget_hours_burn_pct",
        )
    )


# COMMAND ----------
# MAGIC %md
# MAGIC ## `gold_practice_demand_vs_capacity`
# MAGIC The labor-planning view: probability-weighted **pipeline demand** vs. current
# MAGIC **billable capacity** per practice. Positive gap = need to hire / redeploy.

# COMMAND ----------
@dp.materialized_view(
    name="gold_practice_demand_vs_capacity",
    comment="Probability-weighted pipeline demand vs. weekly billable capacity, by practice.",
    table_properties={"quality": "gold"},
)
def gold_practice_demand_vs_capacity():
    consultants = spark.read.table("silver_consultants")
    opportunities = spark.read.table("silver_opportunities").filter(
        ~F.col("stage").isin("Closed Won", "Closed Lost")
    )

    # Weekly billable capacity = sum(capacity * target utilization) per practice.
    capacity = consultants.groupBy("practice").agg(
        F.count("*").alias("headcount"),
        F.round(
            F.sum(F.col("weekly_capacity_hours") * F.col("target_utilization_pct") / 100.0), 0
        ).alias("weekly_billable_capacity_hours"),
    )

    # Open pipeline demand (probability-weighted) per practice.
    demand = opportunities.groupBy("practice").agg(
        F.count("*").alias("open_opportunities"),
        F.round(F.sum("weighted_forecast_hours"), 0).alias("weighted_demand_hours"),
        F.round(F.sum("expected_revenue_usd"), 2).alias("weighted_pipeline_usd"),
    )

    return (
        capacity.join(demand, on="practice", how="outer")
        .fillna(0)
        .withColumn(
            "demand_vs_capacity_ratio",
            F.round(
                F.when(F.col("weekly_billable_capacity_hours") > 0,
                       F.col("weighted_demand_hours") / F.col("weekly_billable_capacity_hours"))
                .otherwise(None),
                2,
            ),
        )
    )
