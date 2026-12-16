# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Validate (last job task, fail loudly)
# MAGIC Counts per layer, no duplicate order_id in silver, silver total = gold total.

# COMMAND ----------

dbutils.widgets.text("bronze_table", "", "")
dbutils.widgets.text("silver_table", "", "")
dbutils.widgets.text("gold_table", "", "")
bronze_table = dbutils.widgets.get("bronze_table").strip()
silver_table = dbutils.widgets.get("silver_table").strip()
gold_table = dbutils.widgets.get("gold_table").strip()
assert bronze_table and silver_table and gold_table

# COMMAND ----------

from pyspark.sql import functions as F

bronze_count = spark.table(bronze_table).count()
silver_df = spark.table(silver_table)
gold_df = spark.table(gold_table)
silver_count = silver_df.count()
gold_count = gold_df.count()
duplicate_orders = silver_count - silver_df.select("order_id").distinct().count()
silver_total = silver_df.agg(F.coalesce(F.sum("amount"), F.lit(0))).first()[0]
gold_total = gold_df.agg(F.coalesce(F.sum("total_amount"), F.lit(0))).first()[0]

print(f"bronze={bronze_count} silver={silver_count} gold_customers={gold_count}")
print(f"duplicate order_id in silver={duplicate_orders}")
print(f"silver_total={silver_total} gold_total={gold_total}")

assert silver_count > 0, "Silver is empty - check bronze source and filters"
assert duplicate_orders == 0, "Duplicate order_id remains in silver"
assert silver_total == gold_total, "Silver total does not reconcile to gold total"
print("VALIDATION PASSED")
