# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer Quality Gate
# MAGIC Runs downstream of the Python wheel tasks inside the Databricks Asset Bundle job.

# COMMAND ----------
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("catalog", "dev_catalog")
dbutils.widgets.text("schema", "medallion_demo")

env = dbutils.widgets.get("env")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

gold_table = f"{catalog}.{schema}.gold_daily_revenue"
gold_df = spark.table(gold_table)

row_count = gold_df.count()
assert row_count > 0, f"Expected Gold rows in {gold_table}, found 0"

negative_revenue = gold_df.filter("total_revenue <= 0").count()
assert negative_revenue == 0, f"Found {negative_revenue} non-positive Gold revenue rows"

print(f"[{env}] Gold quality check passed for {gold_table}: {row_count} rows")
display(gold_df)
