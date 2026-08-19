# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup — land the workshop CSVs into a Unity Catalog Volume
# MAGIC
# MAGIC Run this **once** before the pipeline. It:
# MAGIC 1. creates the target **schema** and a **Volume** called `landing`,
# MAGIC 2. copies the committed CSVs (synced with the bundle) into that Volume.
# MAGIC
# MAGIC No `pip install` — pure Spark + Python stdlib, so it runs fine even in a
# MAGIC restricted workspace with no outbound internet.
# MAGIC
# MAGIC Run it two ways:
# MAGIC * `databricks bundle run setup_workshop_data` (as a job), or
# MAGIC * interactively — attach to any cluster/serverless and Run All.

# COMMAND ----------
import os
import shutil

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "spark_workshop")
# Optional override; leave blank to auto-detect the bundle's data/ folder.
dbutils.widgets.text("source_data_path", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_override = dbutils.widgets.get("source_data_path").strip()

print(f"Target: {catalog}.{schema}")

# COMMAND ----------
# MAGIC %md ## 1. Create schema + landing Volume
# MAGIC (Catalog is assumed to already exist — you may not have rights to create one.)

# COMMAND ----------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`landing`")

volume_root = f"/Volumes/{catalog}/{schema}/landing"
os.makedirs(f"{volume_root}/dimensions", exist_ok=True)
os.makedirs(f"{volume_root}/time_entries", exist_ok=True)
print(f"Volume ready: {volume_root}")

# COMMAND ----------
# MAGIC %md ## 2. Locate the source CSVs
# MAGIC When deployed via the bundle, `data/` sits next to `notebooks/` in the synced
# MAGIC workspace files. We derive that path from this notebook's location.

# COMMAND ----------
def _detect_source_data_path() -> str:
    if source_override:
        return source_override
    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    nb_path = ctx.notebookPath().get()          # e.g. /Workspace/.../files/notebooks/00_setup_load_data
    files_root = os.path.dirname(os.path.dirname(nb_path))   # -> /Workspace/.../files
    candidate = f"/Workspace{files_root}/data" if not files_root.startswith("/Workspace") else f"{files_root}/data"
    return candidate

source_data = _detect_source_data_path()
print(f"Reading CSVs from: {source_data}")
assert os.path.isdir(source_data), (
    f"Could not find data at {source_data}. "
    "Set the 'source_data_path' widget to the deployed data/ folder."
)

# COMMAND ----------
# MAGIC %md ## 3. Copy CSVs into the Volume

# COMMAND ----------
def _copy_tree(src_subdir: str, dst_subdir: str) -> int:
    src = os.path.join(source_data, src_subdir)
    dst = os.path.join(volume_root, dst_subdir)
    n = 0
    for fname in sorted(os.listdir(src)):
        if fname.endswith(".csv"):
            shutil.copyfile(os.path.join(src, fname), os.path.join(dst, fname))
            n += 1
    print(f"  copied {n:>3} file(s): {src_subdir} -> {dst}")
    return n

print("Copying dimensions ...")
_copy_tree("dimensions", "dimensions")
print("Copying time_entries ...")
_copy_tree("landing/time_entries", "time_entries")

# COMMAND ----------
# MAGIC %md ## 4. Verify

# COMMAND ----------
print("dimensions/:")
display(dbutils.fs.ls(f"{volume_root}/dimensions"))
print("time_entries/ (first weeks):")
display(dbutils.fs.ls(f"{volume_root}/time_entries"))

# COMMAND ----------
# MAGIC %md
# MAGIC ✅ Data landed. Now run the **ConsultCo Finance Utilization** pipeline
# MAGIC (the setup job does this automatically as its second task).
