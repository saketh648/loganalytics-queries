# Databricks notebook source
# MAGIC %md
# MAGIC # 01b - Automated bronze ingestion with Auto Loader (SP job only)
# MAGIC Watches one tenant/source landing folder and appends ONLY new files to
# MAGIC bronze, as-is, with ingestion metadata. Idempotent: the checkpoint
# MAGIC remembers processed files, so re-running the job does not duplicate rows.
# MAGIC ADF cannot trigger this job - run it on a schedule (trigger availableNow)
# MAGIC or a file-arrival trigger if the platform allows it.
# MAGIC
# MAGIC Prerequisites (platform must provide):
# MAGIC - SP can read source_path (external location) and write bronze_table.
# MAGIC - SP can write checkpoint_path. Landing is read-only, so the checkpoint
# MAGIC   must live in a Unity Catalog volume, e.g.
# MAGIC   /Volumes/<catalog>/bronze/checkpoints/<tenant>/<source>/
# MAGIC - Filenames are immutable and unique per batch. Never overwrite a landed
# MAGIC   file with corrected data under the same name; land a new batch file.
# MAGIC - source_path is ONE source folder, e.g. <team>/incoming/poc_orders/.
# MAGIC   Auto Loader reads recursively under it: nested subfolders such as
# MAGIC   poc_orders/2026/12/16/*.csv are all read into the SAME bronze_table.
# MAGIC   It does NOT create one table per subfolder. Pointing it at incoming/
# MAGIC   would merge every source under incoming into one table - never do that.
# MAGIC - Table creation: first successful write creates bronze_table with the
# MAGIC   schema inferred from the first files + metadata columns. No files =
# MAGIC   no table. For regulated sources, pre-create the table with approved DDL
# MAGIC   instead of relying on inference.

# COMMAND ----------

dbutils.widgets.text("tenant", "<team>", "Tenant / team name")
dbutils.widgets.text("source_name", "poc_orders", "Logical source name")
dbutils.widgets.text("source_path", "", "abfss://<container>@<account>.dfs.core.windows.net/<team>/incoming/poc_orders/")
dbutils.widgets.text("source_format", "csv", "csv, parquet, or json")
dbutils.widgets.text("bronze_table", "", "<catalog>.bronze.poc_orders")
dbutils.widgets.text("checkpoint_path", "", "/Volumes/<catalog>/bronze/checkpoints/<team>/poc_orders/")
dbutils.widgets.text("schema_evolution_mode", "addNewColumns", "addNewColumns or failOnNewColumns")
dbutils.widgets.text("max_files_per_trigger", "1000", "Throttle: max files per micro-batch")
dbutils.widgets.text("path_glob_filter", "*.csv", "Only files matching this, e.g. *.csv / *.parquet. Keeps marker/manifest files out")
dbutils.widgets.text("include_existing_files", "true", "true = first run loads files already in nested folders; false = only files landing after first run")

tenant = dbutils.widgets.get("tenant").strip()
source_name = dbutils.widgets.get("source_name").strip()
source_path = dbutils.widgets.get("source_path").strip()
source_format = dbutils.widgets.get("source_format").strip().lower()
bronze_table = dbutils.widgets.get("bronze_table").strip()
checkpoint_path = dbutils.widgets.get("checkpoint_path").strip()
schema_evolution_mode = dbutils.widgets.get("schema_evolution_mode").strip()
max_files_per_trigger = dbutils.widgets.get("max_files_per_trigger").strip()
path_glob_filter = dbutils.widgets.get("path_glob_filter").strip()
include_existing_files = dbutils.widgets.get("include_existing_files").strip().lower()

assert tenant and source_name and source_path and bronze_table and checkpoint_path
assert tenant in source_path, "source_path must be inside your own team's landing folder"
assert "bronze" in bronze_table, "Automated ingestion may only write to a bronze table"
assert not checkpoint_path.startswith(source_path), "Checkpoint cannot live in read-only landing"
print(f"tenant={tenant} source={source_name} -> {bronze_table}")

# COMMAND ----------

from pyspark.sql import functions as F

reader = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", source_format)
    .option("cloudFiles.schemaLocation", f"{checkpoint_path}/schema")
    .option("cloudFiles.schemaEvolutionMode", schema_evolution_mode)
    # 100 files landing at once is one batch, not 100 jobs. Throttle how many
    # files one micro-batch takes so a burst cannot overload a small cluster;
    # the rest are picked up by the next micro-batch / next job run.
    .option("cloudFiles.maxFilesPerTrigger", max_files_per_trigger)
    # Bronze as-is: for CSV keep every column a string; cast in silver.
    # Parquet/JSON keep their native types.
    .option("cloudFiles.inferColumnTypes", "false")
    .option("cloudFiles.includeExistingFiles", include_existing_files)
)
if path_glob_filter:
    reader = reader.option("pathGlobFilter", path_glob_filter)
if source_format == "csv":
    reader = reader.option("header", "true")

# _rescued_data is added by Auto Loader for columns that do not fit the schema.
# Never drop it silently: monitor it, alert if it is non-null.
raw_df = reader.load(source_path)

bronze_df = (
    raw_df
    .withColumn("_tenant", F.lit(tenant))
    .withColumn("_source_name", F.lit(source_name))
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
    .withColumn("_ingested_at", F.current_timestamp())
)

# availableNow: process everything that has landed, then stop. The job
# schedule / file-arrival trigger decides how often this runs. One run at a
# time (job max_concurrent_runs=1) + checkpoint = no duplicates on re-run.
query = (
    bronze_df.writeStream.format("delta")
    .option("checkpointLocation", f"{checkpoint_path}/checkpoint")
    .option("mergeSchema", "true")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(bronze_table)
)
query.awaitTermination()
# Scheduled/file-arrival runs will often find nothing new. That is a clean
# no-op, not a failure - and if no file has ever landed, the table does
# not exist yet, so do not try to count it.
if spark.catalog.tableExists(bronze_table):
    print(f"Bronze table {bronze_table} now has {spark.table(bronze_table).count()} rows")
else:
    print(f"No files processed yet - {bronze_table} not created. Clean no-op.")
