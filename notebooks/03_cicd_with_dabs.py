# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · CI/CD for Pipelines with Databricks Asset Bundles (DABs)
# MAGIC
# MAGIC We built a pipeline. Now: how do we **ship it repeatably** across dev → prod,
# MAGIC from **version control**, without clicking around the UI?
# MAGIC
# MAGIC A **Databricks Asset Bundle** describes your project — pipelines, jobs, and the
# MAGIC code they run — as **YAML + source in a git repo**. One command deploys the
# MAGIC whole thing to a target environment.
# MAGIC
# MAGIC > Most DAB commands run in a **terminal** (your laptop or a CI runner), not in a
# MAGIC > notebook — because CI/CD lives in git, not in the workspace. This notebook is
# MAGIC > the narrated walkthrough; run the `bash` blocks in your terminal.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Anatomy of this bundle
# MAGIC ```
# MAGIC data_engineering_spark_workshop/
# MAGIC ├── databricks.yml                     # bundle name, variables, targets (dev/prod)
# MAGIC ├── resources/
# MAGIC │   ├── finance_utilization.pipeline.yml   # the SDP pipeline, as code
# MAGIC │   └── setup.job.yml                       # job: load data + run pipeline
# MAGIC ├── src/pipelines/finance_utilization/  # pipeline source (bronze/silver/gold)
# MAGIC ├── notebooks/                          # setup + teaching notebooks
# MAGIC └── data/                               # committed synthetic CSVs
# MAGIC ```
# MAGIC
# MAGIC **`databricks.yml`** ties it together:
# MAGIC * **`variables`** — everything environment-specific (`catalog`, `schema`, alert
# MAGIC   email). Code reads these, so the *same* code runs in every environment.
# MAGIC * **`targets`** — named environments. `dev` (default) and `prod`.
# MAGIC * **`include`** — pulls in the `resources/*.yml` definitions.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · dev vs. prod targets — why `mode` matters
# MAGIC
# MAGIC | | `mode: development` (dev) | `mode: production` (prod) |
# MAGIC |---|---|---|
# MAGIC | Resource names | prefixed `[dev your.name]` | clean, no prefix |
# MAGIC | Pipelines | run in **development** mode (fast, no forced full-refresh) | production mode |
# MAGIC | Jobs/schedules | **paused** | active |
# MAGIC | Runs as | you | you, or a **service principal** in CI |
# MAGIC | Isolation | per-developer (safe sandbox) | shared, governed |
# MAGIC
# MAGIC So every engineer can `deploy` their own dev copy without colliding, and prod is
# MAGIC deployed only from CI. Same YAML, different `--target`.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · The local dev loop (run in a terminal)
# MAGIC ```bash
# MAGIC # one-time: authenticate to the workspace
# MAGIC databricks auth login --host https://<your-workspace>.cloud.databricks.com
# MAGIC
# MAGIC # 1) validate — catches YAML/reference errors before touching the workspace
# MAGIC databricks bundle validate
# MAGIC
# MAGIC # 2) deploy to your personal dev target (default target = dev)
# MAGIC databricks bundle deploy
# MAGIC
# MAGIC # 3) run the setup job (lands CSVs, then triggers the pipeline)
# MAGIC databricks bundle run setup_workshop_data
# MAGIC
# MAGIC # override a variable at deploy time (no code change):
# MAGIC databricks bundle deploy --var="catalog=sandbox,schema=ben_workshop"
# MAGIC
# MAGIC # tear down your dev copy when done
# MAGIC databricks bundle destroy
# MAGIC ```

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4 · Git integration & dev best practices
# MAGIC
# MAGIC * **Everything in git.** The bundle *is* the source of truth — no
# MAGIC   click-ops in prod. Changes go through pull requests and review.
# MAGIC * **Branch → PR → CI → merge → CD:**
# MAGIC   1. `feature/*` branch → engineer deploys to their **dev** target to test.
# MAGIC   2. Open a PR. CI runs `databricks bundle validate` (+ unit tests on the pure
# MAGIC      transformation functions).
# MAGIC   3. Merge to `main` → CD deploys to **prod** as a **service principal**.
# MAGIC * **Never hard-code** hosts, catalogs, tokens. Use variables + targets +
# MAGIC   workspace auth. Secrets go in the CI secret store, never the repo.
# MAGIC * **Pin the environment**: `channel`, runtime, and library versions live in the
# MAGIC   YAML so prod is reproducible.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5 · Minimal CI/CD (GitHub Actions sketch)
# MAGIC ```yaml
# MAGIC # .github/workflows/deploy.yml
# MAGIC name: bundle
# MAGIC on:
# MAGIC   pull_request: { branches: [main] }
# MAGIC   push:         { branches: [main] }
# MAGIC jobs:
# MAGIC   validate-and-deploy:
# MAGIC     runs-on: ubuntu-latest
# MAGIC     env:
# MAGIC       DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
# MAGIC       DATABRICKS_CLIENT_ID: ${{ secrets.SP_CLIENT_ID }}
# MAGIC       DATABRICKS_CLIENT_SECRET: ${{ secrets.SP_CLIENT_SECRET }}
# MAGIC     steps:
# MAGIC       - uses: actions/checkout@v4
# MAGIC       - uses: databricks/setup-cli@main
# MAGIC       - run: databricks bundle validate
# MAGIC       # On PRs: validate only. On merge to main: deploy prod.
# MAGIC       - if: github.ref == 'refs/heads/main'
# MAGIC         run: databricks bundle deploy --target prod
# MAGIC ```
# MAGIC > Restricted-network note: if your workspace isn't reachable from cloud-hosted
# MAGIC > runners, use an internal/self-hosted runner that can reach it — the bundle
# MAGIC > commands are identical.

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6 · What "good" looks like here
# MAGIC * The pipeline, the job, and their code are **one deployable unit**.
# MAGIC * A new environment = a new `target` block. Nothing in the code changes.
# MAGIC * A reviewer can see the *entire* change (logic + infra) in one PR diff.
# MAGIC * Rollback = redeploy a previous git commit.
# MAGIC
# MAGIC 🧭 That's the whole arc: **PySpark** to write transformations → **SDP** to turn
# MAGIC them into a governed, incremental pipeline → **DABs** to ship it like software.
