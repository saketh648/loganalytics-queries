# Databricks notebook source
# MAGIC %md
# MAGIC # 01e - No-manifest bronze load (SP job only, UI POC)
# MAGIC Folder path is the contract. No _manifest.json needed.
# MAGIC
# MAGIC Standard layout (auto-discovered):
# MAGIC   <team>/incoming/<source>/batch_<batch_id>/<data files>
# MAGIC   <team>/incoming/<source>/batch_<batch_id>/_SUCCESS   <- landed LAST by ADF
# MAGIC
# MAGIC Example: special_projects/incoming/airports/batch_20261218_001/
# MAGIC   -> bronze table <catalog>.<bronze_schema>.airports, batch 20261218_001
# MAGIC
# MAGIC Different location for a source? Add it to registry_json parameter:
# MAGIC   [{"source":"airports",
# MAGIC     "path":"abfss://<container>@<account>.dfs.core.windows.net/other/airports/",
# MAGIC     "bronze_table":"<catalog>.bronze.airports"}]
# MAGIC Registry path is the SOURCE folder; batch_<id>/_SUCCESS folders sit inside it.
# MAGIC Unknown/unregistered folders are never loaded.
# MAGIC
# MAGIC Safety: only batches with _SUCCESS load; one format per batch;
# MAGIC idempotent by tenant+source+batch in control table and _batch_id in
# MAGIC bronze; identical file content under a new batch_id is skipped
# MAGIC (content hash); schema type change fails that batch only.

# COMMAND ----------

import json
import re
from pyspark.sql import functions as F

dbutils.widgets.text("team_incoming_path", "", "abfss://<container>@<account>.dfs.core.windows.net/<team>/incoming/")
dbutils.widgets.text("bronze_schema", "", "<catalog>.bronze  (2-part: catalog.schema)")
dbutils.widgets.text("control_table", "", "<catalog>.bronze._ingestion_control")
dbutils.widgets.text("allowed_sources", "", "Optional comma list e.g. airports,sample_flights; empty = allow all")
dbutils.widgets.text("registry_json", "[]", "Optional JSON list for non-standard locations")

team_incoming_path = dbutils.widgets.get("team_incoming_path").strip().rstrip("/") + "/"
bronze_schema = dbutils.widgets.get("bronze_schema").strip().strip(".")
control_table = dbutils.widgets.get("control_table").strip()
allowed_sources = {s.strip() for s in dbutils.widgets.get("allowed_sources").split(",") if s.strip()}
registry = json.loads(dbutils.widgets.get("registry_json") or "[]")

def require_parts(name, n, label):
    parts = [p.strip("` ") for p in name.split(".") if p.strip("` ")]
    assert len(parts) == n, f"{label} must be {n}-part, got: {name!r}"
    return parts

assert team_incoming_path != "/"
require_parts(bronze_schema, 2, "bronze_schema (<catalog>.<schema>)")
require_parts(control_table, 3, "control_table")
assert "bronze" in control_table, f"control_table not in bronze schema: {control_table}"
team_folder = team_incoming_path.rstrip("/").split("/")[-2]  # .../<team>/incoming/
print(f"Team={team_folder} incoming={team_incoming_path} bronze_schema={bronze_schema}")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {control_table} (
  tenant STRING, source_name STRING, batch_id STRING, bronze_table STRING,
  manifest_path STRING, total_files BIGINT, total_rows BIGINT,
  processed_at TIMESTAMP, status STRING, content_hash STRING) USING DELTA""")
# Migrate control table created by manifest version (01d) if needed.
if "content_hash" not in spark.table(control_table).columns:
    spark.sql(f"ALTER TABLE {control_table} ADD COLUMNS (content_hash STRING)")

_use_dbutils_fs = True
def list_recursive(path):
    """Recursive file list. dbutils.fs first; Unity Catalog SQL LIST fallback
    for standard/serverless compute where direct URI access is denied."""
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
        if row["size"] == 0:  # directory, or empty file like _SUCCESS
            try:
                out.extend(list_recursive(row["path"].rstrip("/") + "/"))
            except Exception:
                out.append(row["path"])
        else:
            out.append(row["path"])
    return out

# --- Discover batches: standard layout + registry locations ---
# batch key -> dict(source, batch_id, bronze_table, batch_path, files)
batches = {}

def discover(source_root, source_name, bronze_table):
    """source_root = .../<source>/ ; batches are batch_<id>/_SUCCESS inside."""
    for p in list_recursive(source_root):
        m = re.search(r"/batch_([^/]+)/_SUCCESS$", p)
        if not m:
            continue
        batch_id = m.group(1)
        batch_path = p[: -len("_SUCCESS")]
        batches[(source_name, batch_id)] = dict(
            source=source_name, batch_id=batch_id,
            bronze_table=bronze_table, batch_path=batch_path)

# Standard: every <source> folder under team incoming.
# List one level: reuse recursive list and collect source names from paths.
all_files = list_recursive(team_incoming_path)
sources_found = sorted({p[len(team_incoming_path):].split("/")[0]
                        for p in all_files if "/" in p[len(team_incoming_path):]})
print("Sources found under incoming:", sources_found)
for src in sources_found:
    if allowed_sources and src not in allowed_sources:
        print(f"IGNORE {src}: not in allowed_sources")
        continue
    discover(team_incoming_path + src + "/", src, f"{bronze_schema}.{src}")

# Registry: non-standard locations, explicit bronze table.
for entry in registry:
    src = entry["source"]
    require_parts(entry["bronze_table"], 3, "registry bronze_table")
    assert "bronze" in entry["bronze_table"]
    discover(entry["path"].rstrip("/") + "/", src, entry["bronze_table"])

print(f"Batches with _SUCCESS: {sorted(batches.keys())}")
if not batches:
    print("NO_BATCH: no batch_<id>/_SUCCESS found. Nothing to load.")
    dbutils.notebook.exit("NO_BATCH")

# COMMAND ----------

EXT_FORMAT = {".csv": "csv", ".parquet": "parquet", ".json": "json"}

failures = []
for (source_name, batch_id), b in sorted(batches.items()):
  try:
    bronze_table, batch_path = b["bronze_table"], b["batch_path"]
    files = [p for p in list_recursive(batch_path)
             if not p.endswith("/_SUCCESS") and "/_" not in p[len(batch_path):]]
    assert files, f"Empty batch folder (only _SUCCESS): {batch_path}"

    formats = {EXT_FORMAT[p[p.rfind("."):].lower()] for p in files
               if p[p.rfind("."):].lower() in EXT_FORMAT}
    unknown = [p for p in files if p[p.rfind("."):].lower() not in EXT_FORMAT]
    assert not unknown, f"Unknown file types in batch: {unknown}"
    assert len(formats) == 1, f"One format per batch required, got {formats}: {files}"
    source_format = formats.pop()

    done = spark.table(control_table).filter(
        (F.col("tenant") == team_folder) & (F.col("source_name") == source_name)
        & (F.col("batch_id") == batch_id) & (F.col("status") == "SUCCESS")).count()
    if done:
        print(f"SKIP {source_name} {batch_id}: already processed"); continue
    if spark.catalog.tableExists(bronze_table) and "_batch_id" in spark.table(bronze_table).columns:
        if spark.table(bronze_table).filter(F.col("_batch_id") == batch_id).count():
            print(f"SKIP {source_name} {batch_id}: already in bronze"); continue

    # Content-hash guard: same bytes under a new batch_id = duplicate.
    content_hash = (spark.read.format("binaryFile").load(sorted(files))
                    .select(F.sha2(F.concat_ws("|", F.collect_list(
                        F.sha2(F.col("content"), 256))), 256).alias("h"))
                    .collect()[0]["h"])
    dup = spark.table(control_table).filter(
        (F.col("tenant") == team_folder) & (F.col("source_name") == source_name)
        & (F.col("content_hash") == content_hash)
        & (F.col("status") == "SUCCESS")).select("batch_id").collect()
    if dup:
        print(f"SKIP {source_name} {batch_id}: identical content already loaded as batch {dup[0][0]}")
        continue

    reader = spark.read.format(source_format)
    if source_format == "csv":
        reader = reader.option("header", "true").option("inferSchema", "false")
    df = reader.load(files)
    assert len(df.columns) == len(set(df.columns)), f"Duplicate columns: {df.columns}"

    # Schema guard: new/missing columns OK (mergeSchema), type change fails.
    if spark.catalog.tableExists(bronze_table):
        existing = {f.name: f.dataType.simpleString()
                    for f in spark.table(bronze_table).schema.fields
                    if not f.name.startswith("_")}
        changed = [(f.name, existing[f.name], f.dataType.simpleString())
                   for f in df.schema.fields
                   if f.name in existing and existing[f.name] != f.dataType.simpleString()]
        assert not changed, f"Schema type change {changed}; fix source or bronze first"

    rows = df.count()
    bronze_df = (df.withColumn("_tenant", F.lit(team_folder))
       .withColumn("_source_name", F.lit(source_name))
       .withColumn("_batch_id", F.lit(batch_id))
       .withColumn("_source_file", F.col("_metadata.file_path"))
       .withColumn("_content_hash", F.lit(content_hash))
       .withColumn("_ingested_at", F.current_timestamp()))
    if not spark.catalog.tableExists(bronze_table):
        print(f"Creating bronze table {bronze_table} (first load)")
        bronze_df.limit(0).write.format("delta").mode("overwrite").saveAsTable(bronze_table)
    (bronze_df.write.format("delta").mode("append")
       .option("mergeSchema", "true").saveAsTable(bronze_table))

    spark.sql(f"""INSERT INTO {control_table} VALUES (
      '{team_folder}','{source_name}','{batch_id}','{bronze_table}',
      '{batch_path}',{len(files)},{rows},current_timestamp(),'SUCCESS',
      '{content_hash}')""")
    print(f"LOADED {source_name} {batch_id}: {len(files)} file(s), {rows} row(s) -> {bronze_table}")

  except Exception as e:
    failures.append((source_name, batch_id, str(e)))
    print(f"FAILED {source_name} {batch_id}: {e}")
print(f"Done. Failures: {len(failures)}")
assert not failures, f"Failed batches: {failures}"
