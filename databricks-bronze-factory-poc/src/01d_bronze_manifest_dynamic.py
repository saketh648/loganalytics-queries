# Databricks notebook source
# MAGIC %md
# MAGIC # 01d - Manifest-only bronze load (SP job only, UI POC)
# MAGIC Only 3 job parameters: landing_root, team_incoming_path, control_table.
# MAGIC Everything else (tenant, source, bronze_table, format, files, batch)
# MAGIC comes from each _manifest.json found under the team's incoming folder.
# MAGIC Safety checks still apply: manifest tenant must match the team folder,
# MAGIC bronze_table must be in a bronze schema, file paths must be inside
# MAGIC <tenant>/incoming/<source>/. No manifest = load nothing. Idempotent
# MAGIC by batch_id in the control table / bronze _batch_id.

# COMMAND ----------

import json
from pyspark.sql import functions as F

dbutils.widgets.text("landing_root", "", "abfss://<container>@<account>.dfs.core.windows.net/")
dbutils.widgets.text("team_incoming_path", "", "abfss://<container>@<account>.dfs.core.windows.net/<team>/incoming/")
dbutils.widgets.text("control_table", "", "<catalog>.bronze._ingestion_control")
dbutils.widgets.text("allowed_bronze_tables", "", "Optional comma list; empty = allow any bronze table")

landing_root = dbutils.widgets.get("landing_root").strip().rstrip("/") + "/"
team_incoming_path = dbutils.widgets.get("team_incoming_path").strip().rstrip("/") + "/"
control_table = dbutils.widgets.get("control_table").strip()
allowed = {t.strip() for t in dbutils.widgets.get("allowed_bronze_tables").split(",") if t.strip()}

def require_3part(name, label):
    """Fail early with a clear message on 2-part names. A schema.table name
    makes Databricks fill in current_catalog() -- often named after the
    workspace -- so the SCHEMA_NOT_FOUND error names the workspace and
    looks like a schema problem when it is really a missing catalog."""
    parts = [p.strip("` ") for p in name.split(".") if p.strip("` ")]
    assert len(parts) == 3, (
        f"{label} must be 3-part <catalog>.<schema>.<table>, got: {name!r}. "
        f"Run FIND_CATALOG_SCHEMA.py to get the real catalog + bronze schema.")
    return parts

assert landing_root and team_incoming_path
require_3part(control_table, "control_table")
assert "bronze" in control_table, f"control_table not in bronze schema: {control_table}"
for t in allowed:
    require_3part(t, "allowed_bronze_tables entry")
team_folder = team_incoming_path.rstrip("/").split("/")[-2]  # .../<team>/incoming/
print(f"Scanning manifests under {team_incoming_path} (team={team_folder})")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {control_table} (
  tenant STRING, source_name STRING, batch_id STRING, bronze_table STRING,
  manifest_path STRING, total_files BIGINT, total_rows BIGINT,
  processed_at TIMESTAMP, status STRING) USING DELTA""")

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

manifests = sorted(p for p in list_recursive(team_incoming_path)
                   if p.endswith("_manifest.json") or p.endswith(".manifest.json"))
print("Manifests found:", manifests)
if not manifests:
    print("NO_MANIFEST: nothing complete to load.")
    dbutils.notebook.exit("NO_MANIFEST")

# COMMAND ----------

failures = []
for manifest_path in manifests:
  try:
    m = read_manifest(manifest_path)
    tenant = m["tenant"]; source_name = m["source_name"]
    bronze_table = m["bronze_table"]; source_format = m.get("source_format", "csv").lower()
    batch_id = str(m["batch_id"]); files = m["files"]

    assert tenant == team_folder, f"Manifest tenant {tenant} != team folder {team_folder}"
    require_3part(bronze_table, "manifest bronze_table")
    assert "bronze" in bronze_table, f"bronze_table not in bronze schema: {bronze_table}"
    assert not allowed or bronze_table in allowed, f"bronze_table not in approved list: {bronze_table}"
    assert source_format in ("csv", "parquet", "json")
    assert files and int(m.get("total_files", len(files))) == len(files)

    paths = []
    for item in files:
        rel = item["path"] if isinstance(item, dict) else str(item)
        assert f"{tenant}/incoming/{source_name}/" in rel, rel
        paths.append(rel if "://" in rel else landing_root + rel.lstrip("/"))

    done = spark.table(control_table).filter(
        (F.col("tenant") == tenant) & (F.col("source_name") == source_name)
        & (F.col("batch_id") == batch_id) & (F.col("status") == "SUCCESS")).count()
    if done:
        print(f"SKIP {source_name} {batch_id}: already processed"); continue
    if table_exists(bronze_table) and "_batch_id" in spark.table(bronze_table).columns:
        if spark.table(bronze_table).filter(F.col("_batch_id") == batch_id).count():
            print(f"SKIP {source_name} {batch_id}: already in bronze"); continue

    reader = spark.read.format(source_format)
    if source_format == "csv":
        reader = reader.option("header", "true").option("inferSchema", "false")
    df = reader.load(paths)
    rows = df.count()
    if m.get("total_rows") is not None:
        assert rows == int(m["total_rows"]), f"rows manifest={m['total_rows']} actual={rows}"

    bronze_df = (df.withColumn("_tenant", F.lit(tenant))
       .withColumn("_source_name", F.lit(source_name))
       .withColumn("_batch_id", F.lit(batch_id))
       .withColumn("_source_file", F.col("_metadata.file_path"))
       .withColumn("_manifest_path", F.lit(manifest_path))
       .withColumn("_ingested_at", F.current_timestamp()))
    ensure_bronze_table(bronze_df, bronze_table)
    (bronze_df.write.format("delta").mode("append")
       .option("mergeSchema", "true").saveAsTable(bronze_table))

    spark.sql(f"""INSERT INTO {control_table} VALUES (
      '{tenant}','{source_name}','{batch_id}','{bronze_table}',
      '{manifest_path}',{len(files)},{rows},current_timestamp(),'SUCCESS')""")
    print(f"LOADED {source_name} {batch_id}: {len(files)} file(s), {rows} row(s) -> {bronze_table}")

  except Exception as e:
    failures.append((manifest_path, str(e)))
    print(f"FAILED {manifest_path}: {e}")
print(f"Done. Failures: {len(failures)}")
assert not failures, f"Failed manifests: {failures}"
