# Databricks notebook source
# MAGIC %md
# MAGIC # Find your real catalog + bronze schema (read-only, run in UI)
# MAGIC Paste this whole file into one notebook cell and run it with your
# MAGIC personal ID. It changes nothing. It prints:
# MAGIC 1. current_catalog() / current_schema() -- the defaults Databricks
# MAGIC    silently uses when a table name has only 2 parts (schema.table).
# MAGIC    That default catalog is often named after the workspace, which is
# MAGIC    why a workspace name showed up in the SCHEMA_NOT_FOUND error.
# MAGIC 2. Every catalog you can see, and every schema in it whose name
# MAGIC    contains "marketing" or "bronze".
# MAGIC 3. Ready-to-copy 3-part names for the job parameters + manifest.
# MAGIC
# MAGIC If no marketing/bronze schema prints, your personal ID cannot see it
# MAGIC (no BROWSE / USE CATALOG / USE SCHEMA) or it does not exist yet.
# MAGIC That is a platform ask -- ask for the exact catalog.schema name and
# MAGIC for the tenant SP to get USE CATALOG, USE SCHEMA, CREATE TABLE and
# MAGIC MODIFY on the bronze schema. Do not guess the name.

# COMMAND ----------

row = spark.sql(
    "SELECT current_catalog() AS catalog, current_schema() AS schema, "
    "current_user() AS user"
).collect()[0]
print(f"current_user   = {row['user']}")
print(f"current_catalog= {row['catalog']}   <- filled in when name is schema.table only")
print(f"current_schema = {row['schema']}")
print()

KEYWORDS = ("marketing", "bronze")
candidates = []

catalogs = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
print(f"Catalogs visible to you ({len(catalogs)}): {catalogs}")
print()

for catalog in catalogs:
    try:
        schemas = [r[0] for r in spark.sql(f"SHOW SCHEMAS IN `{catalog}`").collect()]
    except Exception as e:
        print(f"{catalog}: cannot list schemas ({str(e)[:120]})")
        continue
    hits = [s for s in schemas if any(k in s.lower() for k in KEYWORDS)]
    print(f"{catalog}: {len(schemas)} schemas, marketing/bronze hits: {hits}")
    candidates.extend((catalog, s) for s in hits)

print()
if not candidates:
    print("NO marketing/bronze schema visible. Send this output / ask platform")
    print("for the exact <catalog>.<bronze_schema> name. Do not guess.")
else:
    print("Candidate bronze schemas -- copy the right one into all 3 places:")
    for catalog, schema in candidates:
        print(f"  control_table        = {catalog}.{schema}._ingestion_control")
        print(f"  allowed_bronze_tables= {catalog}.{schema}.sample_flights")
        print(f'  manifest bronze_table= "{catalog}.{schema}.sample_flights"')
        print()
    print("All three must match character-for-character, always 3 parts:")
    print("<catalog>.<schema>.<table>. Never schema.table -- Databricks then")
    print("uses current_catalog() above and the error names the wrong place.")
