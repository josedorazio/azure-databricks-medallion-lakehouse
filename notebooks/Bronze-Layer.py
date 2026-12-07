# Databricks notebook source
# MAGIC %md
# MAGIC ### Dynamic Capabilities

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
CATALOG_NAME = "databricks_catalog"
TARGET_SCHEMA = "bronze"
VALID_CONTAINERS = ["00-source", "01-bronze", "02-silver", "03-gold"]

def get_required_widget(name: str, default: str = "", allowed_values: list[str] | None = None) -> str:
    """Creates a widget, retrieves its trimmed value, and raises ValueError if missing or invalid."""
    dbutils.widgets.text(name, default)
    value = dbutils.widgets.get(name).strip()
    if not value:
        raise ValueError(f"Please set the '{name}' parameter.")
    if allowed_values and value not in allowed_values:
        raise ValueError(f"Invalid '{name}': '{value}'. Allowed: {allowed_values}")
    return value

# COMMAND ----------

p_file_name = get_required_widget("file_name", "orders")
p_storage_account = get_required_widget("storage_account", STORAGE_ACCOUNT)
p_container_source = get_required_widget("container_source", "00-source", VALID_CONTAINERS)
p_container_dest = get_required_widget("container_dest", "01-bronze", VALID_CONTAINERS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Reading
# MAGIC

# COMMAND ----------

raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"
schema_path = f"abfss://{p_container_dest}@{STORAGE_ACCOUNT}.dfs.core.windows.net/checkpoints_{p_file_name}"

df_bronze = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", schema_path)
    .load(raw_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Writing

# COMMAND ----------

df_bronze.writeStream.format("parquet")\
    .outputMode("append")\
    .option("checkpointLocation", f"abfss://{p_container_dest}@{STORAGE_ACCOUNT}.dfs.core.windows.net/checkpoints_{p_file_name}")\
    .option("path", f"abfss://{p_container_dest}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}")\
    .trigger(once=True)\
    .start()

# COMMAND ----------

df = spark.read.format("parquet").load("abfss://01-bronze@databrickse2e2026eastus.dfs.core.windows.net/products")
df.display()