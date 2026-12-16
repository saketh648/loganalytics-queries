# UI POC version: paste this ONE notebook in Databricks UI.
# Change only the CONFIG block. Run it as a JOB with Run-as = tenant SP.
# Running interactively with personal ID will fail: no landing read,
# no bronze write. UI code is POC only (download/Git disabled, stranded).
import json
from pyspark.sql import functions as F

# ---------------- CONFIG: change these ----------------
tenant = "team_a"
source_name = "sample_flights"
landing_root = "abfss://<container>@<account>.dfs.core.windows.net/"
source_path = landing_root + f"{tenant}/incoming/{source_name}/"
source_format = "csv"
bronze_table = "main.bronze.sample_flights"
control_table = "main.bronze._ingestion_control"
# ------------------------------------------------------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {control_table} (
  tenant STRING, source_name STRING, batch_id STRING, bronze_table STRING,
  manifest_path STRING, total_files BIGINT, total_rows BIGINT,
  processed_at TIMESTAMP, status STRING) USING DELTA""")

def list_recursive(path):
    out = []
    for e in dbutils.fs.ls(path):
        out.extend(list_recursive(e.path) if e.isDir() else [e.path])
    return out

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

manifests = sorted(p for p in list_recursive(source_path)
                   if p.endswith("_manifest.json") or p.endswith(".manifest.json"))
print("Manifests found:", manifests)
if not manifests:
    print("NO_MANIFEST: batch incomplete, loading nothing.")
    dbutils.notebook.exit("NO_MANIFEST")

for manifest_path in manifests:
    m = json.loads(dbutils.fs.head(manifest_path, 10_000_000))
    assert m["tenant"] == tenant and m["source_name"] == source_name
    assert m["bronze_table"] == bronze_table
    assert m.get("source_format", source_format) == source_format
    batch_id = str(m["batch_id"]); files = m["files"]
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
        print(f"SKIP {batch_id}: already processed"); continue
    if table_exists(bronze_table) and "_batch_id" in spark.table(bronze_table).columns:
        if spark.table(bronze_table).filter(F.col("_batch_id") == batch_id).count():
            print(f"SKIP {batch_id}: already in bronze"); continue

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
    print(f"LOADED {batch_id}: {len(files)} file(s), {rows} row(s) -> {bronze_table}")

print("Done.")
