# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Regions
# MAGIC Small, static reference table. It is reloaded in full on each run, which is fine at this size.
# MAGIC Source: `databricks_catalog.bronze.regions`, loaded once from `data/source/regions/regions.parquet`.

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
SILVER_TABLE = "databricks_catalog.silver.regions_silver"
silver_path = f"abfss://02-silver@{STORAGE_ACCOUNT}.dfs.core.windows.net/regions"

# COMMAND ----------

df = spark.read.table("databricks_catalog.bronze.regions").drop("_rescued_data")

# COMMAND ----------

df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_path)
spark.sql(f"CREATE TABLE IF NOT EXISTS {SILVER_TABLE} USING DELTA LOCATION '{silver_path}'")

# COMMAND ----------

spark.table(SILVER_TABLE).display()
