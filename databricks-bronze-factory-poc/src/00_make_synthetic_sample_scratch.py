# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Synthetic sample in scratch (personal ID, UI only)
# MAGIC Creates a small dirty sample so bronze -> silver -> gold logic can be
# MAGIC tested interactively. Personal IDs cannot read the external location,
# MAGIC so this replaces the landing file for POC/UI testing. Skip in real mode.

# COMMAND ----------

dbutils.widgets.text("scratch_table", "scratch.<user>__raw__poc_orders", "Scratch raw table")
scratch_table = dbutils.widgets.get("scratch_table").strip()
assert "<user>" not in scratch_table, "Replace <user> with your user id, e.g. scratch.alice__raw__poc_orders"
assert scratch_table.startswith("scratch.") or ".scratch." in scratch_table, "POC sample must go to scratch only"
print(f"Writing synthetic sample to {scratch_table}")

# COMMAND ----------

from pyspark.sql import Row

rows = [
    Row(order_id="1001", customer_id="C01", customer_name="  Alice ", email="alice@example.com", amount="120.50", order_date="2026-12-01", updated_at="2026-12-01 10:00:00"),
    Row(order_id="1001", customer_id="C01", customer_name="Alice", email="alice@example.com", amount="120.50", order_date="2026-12-01", updated_at="2026-12-02 10:00:00"),  # duplicate, newer wins in silver
    Row(order_id="1002", customer_id="C01", customer_name="Alice", email="alice@example.com", amount="80.00", order_date="2026-12-03", updated_at="2026-12-03 10:00:00"),
    Row(order_id="1003", customer_id="C02", customer_name="Bob", email="bob@example.com", amount="200.00", order_date="2026-12-04", updated_at="2026-12-04 10:00:00"),
    Row(order_id=None, customer_id="C03", customer_name="No Order Id", email="bad@example.com", amount="999.00", order_date="2026-12-04", updated_at="2026-12-04 10:00:00"),  # dropped in silver
]
df = spark.createDataFrame(rows)
df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(scratch_table)
display(spark.table(scratch_table))
