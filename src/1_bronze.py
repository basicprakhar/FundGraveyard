# Databricks notebook source
# Loads every SEC zip that is not loaded yet. All values stay text, exactly as filed.
from fundgraveyard.bronze import load

dbutils.widgets.text("schema", "workspace.fundgraveyard")
schema = dbutils.widgets.get("schema")
volume = "/Volumes/" + schema.replace(".", "/") + "/raw"

load(spark, volume, schema)

# COMMAND ----------

display(spark.table(f"{schema}.bronze_files").orderBy("table_name", "source_file"))
