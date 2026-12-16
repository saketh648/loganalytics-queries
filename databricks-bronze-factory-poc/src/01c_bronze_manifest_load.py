# Databricks notebook source
# MAGIC %md
# MAGIC # 01c - Manifest-driven bronze load (SP job only)
# MAGIC The trigger/job looks for a manifest first. No manifest = batch is not
# MAGIC complete, load nothing. Manifest present = validate it against the
# MAGIC registered tenant/source/bronze_table, load ONLY the listed files,
# MAGIC reconcile row count, record batch_id in a control table.
# MAGIC Idempotent: a batch already in the control table, or already present
# MAGIC in bronze by _batch_id, is skipped on re-run.
# MAGIC ADF cannot trigger Databricks: run this on a schedule, a file-arrival
# MAGIC trigger on the manifest folder if allowed, or manually for the POC.

# COMMAND ----------

import json

dbutils.widgets.text("tenant", "<team>", "Tenant / team name")
dbutils.widgets.text("source_name", "sample_flights", "Registered source name")
dbutils.widgets.text("source_path", "", "abfss://<container>@<account>.dfs.core.windows.net/<team>/incoming/sample_flights/")
dbutils.widgets.text("landing_root", "", "abfss://<container>@<account>.dfs.core.windows.net/")
dbutils.widgets.text("source_format", "csv", "csv, parquet, or json")
dbutils.widgets.text("bronze_table", "", "<catalog>.bronze.sample_flights")
dbutils.widgets.text("control_table", "", "<catalog>.bronze._ingestion_control")

tenant = dbutils.widgets.get("tenant").strip()
source_name = dbutils.widgets.get("source_name").strip()
source_path = dbutils.widgets.get("source_path").strip().rstrip("/") + "/"
landing_root = dbutils.widgets.get("landing_root").strip().rstrip("/") + "/"
source_format = dbutils.widgets.get("source_format").strip().lower()
bronze_table = dbutils.widgets.get("bronze_table").strip()
control_table = dbutils.widgets.get("control_table").strip()

assert tenant and source_name and source_path and landing_root and bronze_table and control_table
assert tenant in source_path and f"/incoming/{source_name}/" in source_path, \
    "source_path must be landing/<tenant>/incoming/<source_name>/"
assert "bronze" in bronze_table and "bronze" in control_table
print(f"tenant={tenant} source={source_name} -> {bronze_table}")

# COMMAND ----------

from pyspark.sql import functions as F

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {control_table} (
  tenant STRING, source_name STRING, batch_id STRING, bronze_table STRING,
  manifest_path STRING, total_files BIGINT, total_rows BIGINT,
  processed_at TIMESTAMP, status STRING
) USING DELTA
""")

_use_dbutils_fs = True
def list_recursive(path):
    """List files recursively. Prefer dbutils.fs; fall back to Unity Catalog
    SQL LIST, which works with READ FILES on the external location when
    direct URI access via dbutils.fs is denied (e.g. standard/serverless
    compute without legacy ANY FILE)."""
    global _use_dbutils_fs
    if _use_dbutils_fs:
        try:
            out = []
            for e in dbutils.fs.ls(path):
                out.extend(list_recursive(e.path) if e.isDir() else [e.path])
            return out
        except Exception as e:
            print(f"dbutils.fs.ls failed ({e}); falling back to SQL LIST")
            _use_dbutils_fs = False
    out = []
    safe_path = path.replace("'", "''")
    for row in spark.sql(f"LIST '{safe_path}'").collect():
        if row["size"] == 0:  # directory (LIST reports size 0 for directories)
            try:
                out.extend(list_recursive(row["path"].rstrip("/") + "/"))
            except Exception:
                out.append(row["path"])  # empty file, not a directory
        else:
            out.append(row["path"])
    return out

def read_manifest(path):
    try:
        return json.loads(dbutils.fs.head(path, 10_000_000))
    except Exception:
        text = "\n".join(r[0] for r in spark.read.text(path).collect())
        return json.loads(text)

def table_exists(name):
    # spark.table() is lazy and does not fail for a missing table until an
    # action/columns access, so use catalog API which checks existence now.
    return spark.catalog.tableExists(name)

def ensure_bronze_table(df, bronze_table):
    """Create bronze table on first load for a source; no-op afterwards.
    Schema comes from first batch files + metadata columns. Later batches
    append with mergeSchema, so new source columns are added automatically."""
    if not spark.catalog.tableExists(bronze_table):
        print(f"Creating bronze table {bronze_table} (first load)")
        df.limit(0).write.format("delta").mode("overwrite").saveAsTable(bronze_table)

all_files = list_recursive(source_path)
manifest_paths = sorted(
    p for p in all_files
    if p.rstrip("/").endswith("_manifest.json") or p.rstrip("/").endswith(".manifest.json")
)
print(f"Found {len(manifest_paths)} manifest(s) under {source_path}")
if not manifest_paths:
    print("NO_MANIFEST: batch not complete, loading nothing.")
    dbutils.notebook.exit("NO_MANIFEST")

# COMMAND ----------

for manifest_path in manifest_paths:
    manifest = read_manifest(manifest_path)

    # Validate manifest against the registry parameters. Never trust a
    # manifest to write any table it names.
    assert manifest.get("tenant") == tenant, f"Manifest tenant mismatch: {manifest_path}"
    assert manifest.get("source_name") == source_name, f"Manifest source mismatch: {manifest_path}"
    assert manifest.get("bronze_table") == bronze_table, f"Manifest bronze_table mismatch: {manifest_path}"
    assert manifest.get("source_format", source_format) == source_format
    batch_id = str(manifest["batch_id"])
    files = manifest.get("files") or []
    assert files, f"Manifest has no files: {manifest_path}"
    if manifest.get("total_files") is not None:
        assert int(manifest["total_files"]) == len(files), "Manifest total_files mismatch"

    file_paths = []
    for item in files:
        rel = item["path"] if isinstance(item, dict) else str(item)
        assert f"{tenant}/incoming/{source_name}/" in rel, \
            f"Manifest file outside tenant source folder: {rel}"
        file_paths.append(rel if "://" in rel else landing_root + rel.lstrip("/"))

    already = spark.table(control_table).filter(
        (F.col("tenant") == tenant) & (F.col("source_name") == source_name)
        & (F.col("batch_id") == batch_id) & (F.col("status") == "SUCCESS")
    ).count()
    if already:
        print(f"SKIP batch {batch_id}: already in control table")
        continue
    if table_exists(bronze_table) and "_batch_id" in spark.table(bronze_table).columns:
        if spark.table(bronze_table).filter(F.col("_batch_id") == batch_id).count():
            print(f"SKIP batch {batch_id}: already in bronze by _batch_id")
            continue

    reader = spark.read.format(source_format)
    if source_format == "csv":
        reader = reader.option("header", "true").option("inferSchema", "false")
    df = reader.load(file_paths)

    expected_rows = manifest.get("total_rows")
    actual_rows = df.count()
    if expected_rows is not None:
        assert actual_rows == int(expected_rows), \
            f"Row count mismatch batch {batch_id}: manifest={expected_rows} actual={actual_rows}"

    bronze_df = (
        df.withColumn("_tenant", F.lit(tenant))
          .withColumn("_source_name", F.lit(source_name))
          .withColumn("_batch_id", F.lit(batch_id))
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_manifest_path", F.lit(manifest_path))
          .withColumn("_ingested_at", F.current_timestamp())
    )
    ensure_bronze_table(bronze_df, bronze_table)
    (bronze_df.write.format("delta").mode("append")
        .option("mergeSchema", "true").saveAsTable(bronze_table))

    spark.sql(f"""
    INSERT INTO {control_table} VALUES (
      '{tenant}', '{source_name}', '{batch_id}', '{bronze_table}',
      '{manifest_path}', {len(files)}, {actual_rows}, current_timestamp(), 'SUCCESS'
    )
    """)
    print(f"LOADED batch {batch_id}: {len(files)} file(s), {actual_rows} row(s) -> {bronze_table}")

print("Manifest bronze load complete.")
