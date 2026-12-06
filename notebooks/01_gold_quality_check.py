# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer Quality Check
# MAGIC Runs as the final Databricks Asset Bundle job task after Bronze -> Silver -> Gold.

# COMMAND ----------
dbutils.widgets.text("env", "dev", "Environment")
dbutils.widgets.text("catalog", "dev_catalog", "Catalog")
dbutils.widgets.text("schema", "medallion_demo", "Schema")

env = dbutils.widgets.get("env")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

gold_table = f"{catalog}.{schema}.daily_revenue_gold"
gold_df = spark.table(gold_table)

row_count = gold_df.count()
assert row_count > 0, f"[{env}] Expected rows in {gold_table}, found 0."

negative_revenue = gold_df.filter("total_revenue <= 0").count()
assert negative_revenue == 0, f"[{env}] Found {negative_revenue} non-positive revenue rows."

print(f"[{env}] Quality check passed for {gold_table} ({row_count} rows).")
display(gold_df)
