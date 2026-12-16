# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze ingest (real mode: SP job only)
# MAGIC Reads ONLY this tenant's landing folder via the external location and
# MAGIC writes Delta to bronze. Only the SP can read landing / write bronze.
# MAGIC POC mode: set source_type=table to read the scratch sample instead.

# COMMAND ----------

dbutils.widgets.text("tenant", "<team>", "Tenant / team name")
dbutils.widgets.text("source_type", "path", "path (real, SP) or table (POC scratch)")
dbutils.widgets.text("source_path", "", "Landing folder, e.g. abfss://<container>@<account>.dfs.core.windows.net/<team>/poc_orders/")
dbutils.widgets.text("source_table", "", "POC only: scratch.<user>__raw__poc_orders")
dbutils.widgets.text("source_format", "csv", "csv, parquet, or json")
dbutils.widgets.text("bronze_table", "", "e.g. <catalog>.bronze.poc_orders or scratch.<user>__bronze__poc_orders")

tenant = dbutils.widgets.get("tenant").strip()
source_type = dbutils.widgets.get("source_type").strip().lower()
source_path = dbutils.widgets.get("source_path").strip()
source_table = dbutils.widgets.get("source_table").strip()
source_format = dbutils.widgets.get("source_format").strip().lower()
bronze_table = dbutils.widgets.get("bronze_table").strip()
assert bronze_table, "bronze_table parameter is required"
print(f"tenant={tenant} source_type={source_type} bronze_table={bronze_table}")

# COMMAND ----------

from pyspark.sql import functions as F

if source_type == "table":
    assert source_table, "source_table is required when source_type=table"
    df = spark.table(source_table)
    source_ref = source_table
elif source_type == "path":
    assert source_path, "source_path is required when source_type=path (your team's landing folder only)"
    assert tenant in source_path, "source_path must be inside your own team's landing folder"
    reader = spark.read.format(source_format)
    if source_format == "csv":
        reader = reader.option("header", "true").option("inferSchema", "false")
    df = reader.load(source_path)
    source_ref = source_path
else:
    raise ValueError("source_type must be 'path' or 'table'")

# Bronze = raw + ingestion metadata. No business cleaning here.
bronze_df = (
    df.withColumn("_tenant", F.lit(tenant))
      .withColumn("_ingested_at", F.current_timestamp())
      .withColumn("_source_ref", F.lit(source_ref))
)

# POC: overwrite keeps re-runs idempotent. Decide overwrite/append/MERGE per table before prod.
(bronze_df.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(bronze_table))
print(f"Bronze rows written: {spark.table(bronze_table).count()}")
display(spark.table(bronze_table))
