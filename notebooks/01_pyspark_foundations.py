# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · PySpark Foundations
# MAGIC ### ConsultCo — a financial-services consulting firm
# MAGIC
# MAGIC **Goal:** go from "what is Spark?" to answering a real finance question —
# MAGIC *"What's our weekly utilization by practice?"* — using the DataFrame API, and
# MAGIC pick up the habits that keep Spark code **fast, readable, and maintainable**.
# MAGIC
# MAGIC No installs required. We read the CSVs the setup step landed in a Volume.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 0 · The mental model (2 minutes)
# MAGIC
# MAGIC * A Spark **cluster** = one **driver** (the coordinator) + many **executors**
# MAGIC   (the workers). Your code runs on the driver; the *data work* happens on
# MAGIC   executors, in parallel, over **partitions** (chunks) of the data.
# MAGIC * A **DataFrame** is a distributed table. You describe *what* you want; Spark's
# MAGIC   optimizer (Catalyst) plans *how* to do it.
# MAGIC * **Lazy evaluation:** *transformations* (`select`, `filter`, `join`, `groupBy`)
# MAGIC   build up a recipe and run nothing. An **action** (`show`, `count`, `collect`,
# MAGIC   `write`) triggers the whole recipe to execute.
# MAGIC
# MAGIC > 🧠 Rule of thumb: think in **columns and sets of rows**, never row-by-row loops.

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "spark_workshop")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

VOLUME = f"/Volumes/{catalog}/{schema}/landing"
print("Reading from:", VOLUME)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Read data & inspect it
# MAGIC `spark.read` builds a DataFrame. Note nothing is *loaded* yet — `printSchema`
# MAGIC and `display` are what actually kick off work.

# COMMAND ----------
consultants = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")   # convenient for exploration; we'll discuss the tradeoff
    .load(f"{VOLUME}/dimensions/consultants.csv")
)

consultants.printSchema()
display(consultants.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Explicit schemas > inference (a best practice)
# MAGIC `inferSchema` reads the file twice and can guess wrong. In production code,
# MAGIC **declare** the schema: it's faster, deterministic, and self-documenting.

# COMMAND ----------
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType, DateType, TimestampType,
)

time_entries_schema = StructType([
    StructField("entry_id", StringType()),
    StructField("consultant_id", StringType()),
    StructField("project_id", StringType()),
    StructField("charge_code", StringType()),
    StructField("week_start_date", DateType()),
    StructField("hours", DoubleType()),
    StructField("billable_flag", BooleanType()),
    StructField("approved_flag", BooleanType()),
    StructField("submitted_ts", TimestampType()),
])

time_entries = (
    spark.read.format("csv")
    .option("header", "true")
    .schema(time_entries_schema)
    .load(f"{VOLUME}/time_entries/")   # reads ALL weekly files in the folder
)

print("Row count:", time_entries.count())
display(time_entries.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · Core transformations
# MAGIC `select`, `filter`/`where`, `withColumn`, `orderBy`. Use `pyspark.sql.functions`
# MAGIC (imported as `F`) — these are *built-in, compiled* functions that run natively
# MAGIC on executors.

# COMMAND ----------
from pyspark.sql import functions as F

billable = (
    time_entries
    .where(F.col("charge_code") == "BILLABLE")
    .select("consultant_id", "project_id", "week_start_date", "hours")
    .withColumn("hours", F.round("hours", 1))
)
display(billable.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · Aggregations — `groupBy().agg()`
# MAGIC Total billable hours per week (a "shuffle": Spark redistributes rows so all
# MAGIC rows for a week land together).

# COMMAND ----------
weekly_billable = (
    time_entries
    .where(F.col("billable_flag"))
    .groupBy("week_start_date")
    .agg(
        F.round(F.sum("hours"), 0).alias("billable_hours"),
        F.countDistinct("consultant_id").alias("active_consultants"),
    )
    .orderBy("week_start_date")
)
display(weekly_billable)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Joins — and a first performance best practice
# MAGIC To get utilization by **practice**, join the big fact table to the small
# MAGIC consultants dimension. When one side is small, **broadcast** it: Spark ships a
# MAGIC copy to every executor and skips the expensive shuffle.

# COMMAND ----------
weekly_util_by_practice = (
    time_entries
    .join(F.broadcast(consultants.select("consultant_id", "practice", "weekly_capacity_hours")),
          on="consultant_id", how="left")
    .groupBy("week_start_date", "practice")
    .agg(
        F.sum(F.when(F.col("billable_flag"), F.col("hours")).otherwise(0)).alias("billable_hours"),
        F.sum("weekly_capacity_hours").alias("capacity_hours"),
    )
    .withColumn("utilization_pct",
                F.round(F.col("billable_hours") / F.col("capacity_hours") * 100, 1))
    .orderBy("week_start_date", "practice")
)
display(weekly_util_by_practice)

# COMMAND ----------
# MAGIC %md
# MAGIC 🎉 That's a genuine finance answer: **weekly utilization by practice**. Now the
# MAGIC habits that make code like this hold up in production.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5 · Best practices
# MAGIC
# MAGIC ### 5a · Performance
# MAGIC * **Prefer built-in `F.*` functions over Python UDFs.** UDFs serialize each row
# MAGIC   to Python and back — often 10–100× slower and opaque to the optimizer.
# MAGIC * **Broadcast small dimensions** in joins (shown above).
# MAGIC * **Filter early** so less data is shuffled/scanned (predicate pushdown).
# MAGIC * **`cache()` only when you reuse** a DataFrame several times — caching costs
# MAGIC   memory, so don't cache things you touch once.
# MAGIC * **Adaptive Query Execution (AQE)** is on by default in modern Spark — it
# MAGIC   re-optimizes shuffles at runtime. Let it help you; avoid fighting it.

# COMMAND ----------
# ❌ Anti-pattern: a Python UDF for something built-ins already do.
from pyspark.sql.types import StringType

@F.udf(StringType())
def bucket_hours_udf(h):
    return "full" if h and h >= 35 else "partial"

# ✅ Do this instead — vectorized, optimizer-visible, much faster:
bucketed = time_entries.withColumn(
    "week_load",
    F.when(F.col("hours") >= 35, "full").otherwise("partial"),
)
display(bucketed.select("entry_id", "hours", "week_load").limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 5b · Readability
# MAGIC * **Chain** transformations top-to-bottom so the pipeline reads like a recipe.
# MAGIC * **Name intermediate DataFrames** at meaningful boundaries (bronze → clean →
# MAGIC   aggregated). One 40-line chain is worse than three named 12-line steps.
# MAGIC * Use `.alias()` on aggregates so columns are named, not `sum(hours)`.
# MAGIC
# MAGIC ### 5c · Maintainability
# MAGIC * **No hard-coded paths / catalogs.** Parameterize (widgets, config) — exactly
# MAGIC   what we do with `catalog`/`schema` and what the DAB does in Section 3.
# MAGIC * **Factor repeated logic into functions** (e.g. a `read_dim(name)` helper).
# MAGIC * Keep transformations **pure**: input DataFrame → output DataFrame, no hidden
# MAGIC   global state. Easy to test, easy to reuse in a pipeline.

# COMMAND ----------
# Example of the maintainable style: a small, reusable, testable function.
def add_utilization(df, capacity_col="weekly_capacity_hours"):
    """Add utilization_pct = billable_hours / capacity * 100."""
    return df.withColumn(
        "utilization_pct",
        F.round(F.col("billable_hours") / F.col(capacity_col) * 100, 1),
    )

# COMMAND ----------
# MAGIC %md
# MAGIC ### 5d · `collect()` responsibly
# MAGIC `collect()` pulls **all** rows to the driver — great way to OOM the driver on a
# MAGIC billion-row table. For a peek, use `display(df.limit(n))` or `df.show(n)`.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6 · Your turn — exercises
# MAGIC Try these; solutions in the appendix cell below.
# MAGIC
# MAGIC 1. **Bench report:** for the latest week, list consultants whose billable hours
# MAGIC    were below 20. (Hint: `max(week_start_date)`, filter, join names.)
# MAGIC 2. **Charge-code mix:** total hours by `charge_code`, as a % of all hours.
# MAGIC 3. **Top clients by billable hours:** join `time_entries → projects → clients`.
# MAGIC    Which small table(s) would you broadcast?

# COMMAND ----------
# MAGIC %md ### Appendix — one worked solution (exercise 2)

# COMMAND ----------
total_hours = time_entries.agg(F.sum("hours").alias("t")).first()["t"]
charge_mix = (
    time_entries.groupBy("charge_code")
    .agg(F.round(F.sum("hours"), 0).alias("hours"))
    .withColumn("pct_of_total", F.round(F.col("hours") / F.lit(total_hours) * 100, 1))
    .orderBy(F.desc("hours"))
)
display(charge_mix)
