# PySpark Foundations in Databricks

A hands-on, self-paced tutorial that takes you from **PySpark basics** to a
**governed, CI/CD-deployed data pipeline** — all in one small codebase you can run
end-to-end in your own Databricks workspace.

It follows one thread across three parts:

1. **Write** transformations with **PySpark** — the DataFrame API and the habits that
   keep Spark code fast, readable, and maintainable.
2. **Turn them into a pipeline** with **Lakeflow declarative pipelines (SDP / DLT)** —
   streaming ingestion, materialized views, and data-quality expectations.
3. **Ship it like software** with **Databricks Asset Bundles (DABs)** — deploy the
   whole thing to dev/prod from version control.

Everything is built around a synthetic **financial-services consulting firm
("ConsultCo")** whose finance team tracks **utilization, project financials, and
demand vs. capacity for labor planning** — so the exercises answer real questions,
not `foo`/`bar` toys.

> **Runs in restricted workspaces.** Nothing here needs `pip install` or outbound
> internet: all code uses only what ships in the Databricks Runtime (PySpark +
> stdlib), and the dataset is committed as CSVs, so there's nothing to download.

---

## What you'll learn

| Notebook | You'll be able to… |
|---|---|
| `01_pyspark_foundations` | Read data, transform it (select/filter/join/aggregate), and reason about lazy evaluation, shuffles, and broadcast joins — plus performance/readability/maintainability best practices. |
| `02_lakeflow_sdp_overview` | Understand declarative pipelines: streaming tables vs. materialized views (batch vs. streaming), medallion bronze/silver/gold, and enforcing data quality with expectations. |
| `03_cicd_with_dabs` | Package a pipeline as a bundle and deploy it across environments from git — the basics of CI/CD for data pipelines. |
| `04_lakeflow_designer` | *(bonus)* Rebuild the same pipeline with no code, by describing it to Lakeflow Designer's AI assistant — see how natural-language authoring compiles to the same declarative pipeline. |

---

## Prerequisites

- A **Databricks workspace on Unity Catalog**, and a catalog where you can
  `CREATE SCHEMA` and `CREATE VOLUME` (the bundle defaults to catalog `main`,
  schema `spark_workshop` — change them to anything you own).
- The **Databricks CLI** (with bundle support) on your machine, authenticated:
  ```bash
  databricks auth login --host https://<your-workspace-host>
  ```
- **Compute**: serverless, or any recent Databricks Runtime cluster with Unity
  Catalog enabled.

---

## Get started

```bash
# 1) point the bundle at your workspace: edit databricks.yml and set the target
#    host (replace CHANGE-ME), and the catalog/schema variables if you like.

# 2) validate, deploy, and load the data + run the pipeline
databricks bundle validate
databricks bundle deploy                     # deploys to the dev target by default
databricks bundle run setup_workshop_data    # lands the CSVs in a Volume, runs the pipeline
```

Prefer to override the target catalog/schema without editing files?
```bash
databricks bundle deploy --var="catalog=sandbox,schema=my_workshop"
```

When you're done, tear it all down:
```bash
databricks bundle destroy
```

## Work through the tutorial

Open the notebooks in order and run them top-to-bottom. Set the `catalog` / `schema`
widgets at the top of each to match what you deployed.

1. **`notebooks/01_pyspark_foundations.py`** — start here; it reads the CSVs directly,
   so it stands alone even before the pipeline exists.
2. **`notebooks/02_lakeflow_sdp_overview.py`** — a guided tour of the pipeline in
   `src/pipelines/finance_utilization/`, plus queries against the gold tables it
   builds. (Run the pipeline first — `setup_workshop_data` does that for you.)
3. **`notebooks/03_cicd_with_dabs.py`** — how the bundle in this repo ships the
   pipeline across environments.
4. **`notebooks/04_lakeflow_designer.py`** *(bonus)* — rebuild the same pipeline with
   no code by describing it to Lakeflow Designer's AI assistant.

Verify things worked: the queries in Notebook 2 §5 should return rows from
`gold_weekly_utilization`, `gold_project_financials`, and
`gold_practice_demand_vs_capacity`.

---

## Repository layout

```
.
├── README.md
├── databricks.yml                # DAB: bundle config, variables, dev/prod targets
├── resources/
│   ├── finance_utilization.pipeline.yml   # the SDP pipeline, as code
│   └── setup.job.yml                       # job: load data -> run pipeline
├── src/
│   ├── data_generation/
│   │   └── generate_data_local.py          # regenerates the CSVs locally (optional)
│   └── pipelines/finance_utilization/
│       ├── 01_bronze.py                    # ingest (Auto Loader + dims)
│       ├── 02_silver.py                    # clean + data-quality expectations
│       └── 03_gold.py                      # utilization / financials / demand
├── notebooks/
│   ├── 00_setup_load_data.py               # lands committed CSVs into a Volume
│   ├── 01_pyspark_foundations.py           # Part 1 (hands-on)
│   ├── 02_lakeflow_sdp_overview.py         # Part 2 (guided tour + queries)
│   ├── 03_cicd_with_dabs.py                # Part 3 (walkthrough)
│   └── 04_lakeflow_designer.py             # Part 4, bonus (no-code / NL authoring)
└── data/                                   # committed synthetic CSVs (see data/README.md)
```

---

## Regenerating the data (optional)

The CSVs are already committed, so you don't need this. But if you want to change the
scenario, regenerate them on a machine with internet access:

```bash
python3 -m venv .venv
./.venv/bin/pip install faker numpy pandas
./.venv/bin/python src/data_generation/generate_data_local.py
```

This rewrites `data/dimensions/*.csv` and `data/landing/time_entries/*.csv` (seeded,
so it's reproducible). The `.venv/` is git-ignored.

---

## Troubleshooting

**Serverless not enabled in your workspace.**
- *Pipeline:* in `resources/finance_utilization.pipeline.yml`, remove
  `serverless: true` and add a `clusters:` block with a `node_type_id` valid for your
  cloud/region (check your workspace's Compute UI), e.g.:
  ```yaml
      clusters:
        - label: default
          node_type_id: <a-valid-node-type>
          autoscale: { min_workers: 1, max_workers: 3 }
  ```
- *Setup job:* in `resources/setup.job.yml`, add a `job_cluster` and reference it from
  the tasks, or just run `notebooks/00_setup_load_data.py` interactively.

**Deploy rejects `schema:` on the pipeline.** Older runtimes use `target:` for the
schema name — rename `schema:` to `target:` in the pipeline resource.

**`00_setup_load_data` can't find `data/`.** Set the notebook's `source_data_path`
widget to the deployed `.../files/data` path (the notebook prints what it tried).

**Auto Loader / streaming table errors on re-run.** Do a full reset with
`databricks bundle run finance_utilization --full-refresh-all` (or the pipeline UI's
*Full refresh*).

---

## The dataset in one line

Synthetic ConsultCo: **140 consultants**, **25 clients**, **60 projects**,
**50 pipeline opportunities**, and **26 weeks** of timesheets (~8.5k rows). Full data
dictionary in [`data/README.md`](data/README.md).
