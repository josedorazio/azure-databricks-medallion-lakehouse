# Databricks notebook source
df = spark.read.table("databricks_catalog.bronze.regions")

# COMMAND ----------

df = df.drop("_rescued_data")

# COMMAND ----------

df.display()

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '02-silver'
p_file_name = 'regions'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"

df.write.format("delta").mode("overwrite").save(raw_path)