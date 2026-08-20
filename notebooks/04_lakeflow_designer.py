# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Bonus — Rebuild the pipeline in **Lakeflow Designer** (no-code + natural language)
# MAGIC
# MAGIC You've now built the ConsultCo pipeline three ways: imperative PySpark
# MAGIC (Notebook 1), a declarative pipeline in code (Notebook 2), and shipped it with a
# MAGIC bundle (Notebook 3). This capstone shows the **fourth** way — **without writing
# MAGIC code at all** — using **Lakeflow Designer**.
# MAGIC
# MAGIC **What it is:** a visual, drag-and-drop canvas with a built-in **AI assistant**.
# MAGIC You *describe* the data flow in plain English; it generates a **Lakeflow
# MAGIC declarative pipeline** underneath — the *same engine* as Notebook 2. So the
# MAGIC output still gets lineage, expectations, incremental/Auto Loader ingestion, and
# MAGIC can be exported and deployed with a bundle (Notebook 3).
# MAGIC
# MAGIC **Why it matters:** an analyst who doesn't write PySpark can build the exact
# MAGIC same governed pipeline — the code becomes the *artifact*, not the *barrier*.
# MAGIC
# MAGIC > ⚠️ **Preview feature.** Lakeflow Designer is in preview; availability and exact
# MAGIC > UI labels vary by workspace (and it may not be enabled in restricted / gov
# MAGIC > tenants). The prompts below are the important part — treat the UI notes as
# MAGIC > *general logic*, and always **review the generated code**, since NL generation
# MAGIC > won't match your intent 100% of the time.

# COMMAND ----------
# MAGIC %md
# MAGIC ## The general logic (what happens in the UI)
# MAGIC You don't click through forms so much as **describe nodes and let the assistant
# MAGIC wire them**. The flow is the same medallion shape as our coded pipeline:
# MAGIC
# MAGIC 1. **Start a pipeline** in the Designer and set the **destination** (catalog +
# MAGIC    schema) — the equivalent of the bundle's `catalog`/`schema`.
# MAGIC 2. **Add sources.** Point at the landing Volume. You *tell* it whether each
# MAGIC    source is a continuously-arriving feed (→ it wires **Auto Loader** into a
# MAGIC    **streaming table**) or reference data (→ a **materialized view**). The canvas
# MAGIC    draws a node per dataset.
# MAGIC 3. **Add transformations by describing them.** Each prompt to the assistant
# MAGIC    becomes a **node** with generated SQL/DataFrame logic. You review, accept, and
# MAGIC    it links the node to its inputs — building the **DAG / lineage** visually as
# MAGIC    you go.
# MAGIC 4. **Attach data-quality rules** by describing them in words; they become
# MAGIC    **expectations** on the node (the same drop/warn/fail behaviour as Notebook 2).
# MAGIC 5. **Preview / run** to validate against real data, watch the graph populate.
# MAGIC 6. **Publish** → it's now a real Lakeflow pipeline you can schedule, and you can
# MAGIC    **export it to source / a bundle** — which drops you right back into the
# MAGIC    Notebook 3 CI/CD story.
# MAGIC
# MAGIC The mental model: **describe intent → the assistant writes the declarative code →
# MAGIC the canvas shows the resulting graph.** Same destination as Notebook 2, different
# MAGIC on-ramp.

# COMMAND ----------
# MAGIC %md
# MAGIC ## The prompts (paste these into the assistant)
# MAGIC These mirror our coded pipeline exactly, so the generated pipeline should match
# MAGIC the tables you built in Notebook 2. Replace `<catalog>` / `<schema>`.
# MAGIC
# MAGIC ### Bronze — ingest
# MAGIC > *"Incrementally ingest all CSV files from the volume path
# MAGIC > `/Volumes/<catalog>/<schema>/landing/time_entries` using Auto Loader into a
# MAGIC > **streaming table** named `bronze_time_entries`. The files have a header row.
# MAGIC > Treat `hours` as double, `week_start_date` as date, and `billable_flag` /
# MAGIC > `approved_flag` as boolean. Add a column for the ingestion timestamp and the
# MAGIC > source file name."*
# MAGIC
# MAGIC > *"Create four **materialized views** — `bronze_consultants`, `bronze_clients`,
# MAGIC > `bronze_projects`, `bronze_opportunities` — by reading the header CSVs
# MAGIC > `consultants.csv`, `clients.csv`, `projects.csv`, `opportunities.csv` from
# MAGIC > `/Volumes/<catalog>/<schema>/landing/dimensions`, inferring their schemas."*
# MAGIC
# MAGIC ### Silver — clean + data quality
# MAGIC > *"Create a **streaming table** `silver_time_entries` from `bronze_time_entries`.
# MAGIC > Uppercase and trim `charge_code`, and convert empty-string `project_id` values
# MAGIC > to NULL. Add expectations: **drop** rows where `hours` is not greater than 0 and
# MAGIC > at most 40; **drop** rows where `consultant_id` is null; **drop** rows where
# MAGIC > `week_start_date` is null; and **warn but keep** rows where `charge_code` =
# MAGIC > 'BILLABLE' but `project_id` is null."*
# MAGIC
# MAGIC > *"Create a materialized view `silver_consultants` from `bronze_consultants`,
# MAGIC > adding `weekly_cost_usd` = `cost_rate_usd_hr` × `weekly_capacity_hours` and
# MAGIC > `tenure_years` computed from `hire_date` to today. Drop rows where
# MAGIC > `weekly_capacity_hours` is not greater than 0."*
# MAGIC
# MAGIC > *"Create a materialized view `silver_projects` that left-joins
# MAGIC > `bronze_projects` to `bronze_clients` on `client_id`."*
# MAGIC
# MAGIC > *"Create a materialized view `silver_opportunities` from
# MAGIC > `bronze_opportunities`, adding `weighted_forecast_hours` = `forecast_hours` ×
# MAGIC > `probability_pct` / 100."*
# MAGIC
# MAGIC ### Gold — the finance metrics
# MAGIC > *"Create a materialized view `gold_weekly_utilization`. From
# MAGIC > `silver_time_entries`, sum billable hours (where `billable_flag` is true) and
# MAGIC > total logged hours per `consultant_id` per `week_start_date`. Join
# MAGIC > `silver_consultants` to get name/level/practice/region and capacity. Compute
# MAGIC > `utilization_pct` = billable hours ÷ `weekly_capacity_hours` × 100, and
# MAGIC > `vs_target_pct` versus `target_utilization_pct`."*
# MAGIC
# MAGIC > *"Create a materialized view `gold_project_financials`. Cost each billable
# MAGIC > timesheet row at the consultant's `bill_rate_usd_hr` for revenue and every row
# MAGIC > at `cost_rate_usd_hr` for cost. Aggregate revenue, cost, hours, and billable
# MAGIC > hours per `project_id`; join project and client attributes; and compute
# MAGIC > `margin_usd`, `margin_pct`, and `budget_hours_burn_pct` (hours ÷ budget_hours)."*
# MAGIC
# MAGIC > *"Create a materialized view `gold_practice_demand_vs_capacity`. Per `practice`:
# MAGIC > from `silver_consultants`, compute headcount and weekly billable capacity =
# MAGIC > sum(`weekly_capacity_hours` × `target_utilization_pct` / 100). From
# MAGIC > `silver_opportunities` (excluding Closed Won / Closed Lost), sum
# MAGIC > `weighted_forecast_hours` and `expected_revenue_usd`. Compute the ratio of
# MAGIC > weighted demand to weekly capacity."*

# COMMAND ----------
# MAGIC %md
# MAGIC ## Prompting tips (so the generated code is good)
# MAGIC * **Name things explicitly** (`bronze_time_entries`, not "the timesheet table") —
# MAGIC   the assistant uses your names, and downstream prompts can reference them.
# MAGIC * **Say streaming vs. materialized view** outright; don't make it guess.
# MAGIC * **State expectations as drop / warn / fail** — that maps to
# MAGIC   `expect_or_drop` / `expect` / `expect_or_fail`.
# MAGIC * **Build in order** (bronze → silver → gold) so each node can reference the ones
# MAGIC   before it, and the lineage graph grows the way you'd draw it.
# MAGIC * **Always read the generated code** and compare to
# MAGIC   `src/pipelines/finance_utilization/` — this is the best moment in the whole
# MAGIC   workshop to connect "what I described" to "the declarative code it produced."

# COMMAND ----------
# MAGIC %md
# MAGIC ## Bringing it full circle
# MAGIC When the Designer pipeline runs, you should get the **same tables and the same
# MAGIC numbers** as Notebook 2 (utilization ~69–72% by practice; expectations firing on
# MAGIC the dirty file). Then **export it to source and into the bundle** — and you're
# MAGIC back in Notebook 3, shipping it dev → prod like software.
# MAGIC
# MAGIC That's the arc: **PySpark → declarative pipeline → CI/CD → describe-it-in-English**
# MAGIC — four on-ramps, one governed pipeline.
