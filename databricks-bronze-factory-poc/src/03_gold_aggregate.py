# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold aggregate (silver -> gold)
# MAGIC One row per customer for reporting. Real mode runs as SP.

# COMMAND ----------

dbutils.widgets.text("silver_table", "", "e.g. <catalog>.silver.poc_orders")
dbutils.widgets.text("gold_table", "", "e.g. <catalog>.gold.poc_customer_summary")
silver_table = dbutils.widgets.get("silver_table").strip()
gold_table = dbutils.widgets.get("gold_table").strip()
assert silver_table and gold_table, "silver_table and gold_table are required"

# COMMAND ----------

from pyspark.sql import functions as F

gold_df = (
    spark.table(silver_table)
    .groupBy("customer_id", "customer_name", "email")
    .agg(
        F.countDistinct("order_id").alias("order_count"),
        F.sum("amount").alias("total_amount"),
        F.max("order_date").alias("last_order_date"),
    )
    .withColumn("_gold_built_at", F.current_timestamp())
)

(gold_df.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(gold_table))
print(f"Gold rows written: {spark.table(gold_table).count()}")
display(spark.table(gold_table))
