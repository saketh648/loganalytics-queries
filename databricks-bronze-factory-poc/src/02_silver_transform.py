# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver transform (bronze -> silver)
# MAGIC Clean, cast, drop unusable rows, de-duplicate by order_id keeping latest.
# MAGIC Real mode runs as SP (only SP writes silver). POC mode writes to scratch.

# COMMAND ----------

dbutils.widgets.text("bronze_table", "", "e.g. <catalog>.bronze.poc_orders")
dbutils.widgets.text("silver_table", "", "e.g. <catalog>.silver.poc_orders")
bronze_table = dbutils.widgets.get("bronze_table").strip()
silver_table = dbutils.widgets.get("silver_table").strip()
assert bronze_table and silver_table, "bronze_table and silver_table are required"

# COMMAND ----------

from pyspark.sql import functions as F, Window

bronze_df = spark.table(bronze_table)

clean_df = (
    bronze_df
    .filter(F.col("order_id").isNotNull() & (F.trim(F.col("order_id")) != ""))
    .withColumn("customer_name", F.trim(F.col("customer_name")))
    .withColumn("email", F.lower(F.trim(F.col("email"))))
    .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
    .withColumn("order_date", F.to_date(F.col("order_date")))
    .withColumn("updated_at", F.to_timestamp(F.col("updated_at")))
)

# Keep the latest version of each order_id.
window = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc_nulls_last())
silver_df = (
    clean_df.withColumn("_rn", F.row_number().over(window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

(silver_df.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(silver_table))
print(f"Silver rows written: {spark.table(silver_table).count()}")
display(spark.table(silver_table))
