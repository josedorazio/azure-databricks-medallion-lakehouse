# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer — Incremental ingestion with Auto Loader
# MAGIC
# MAGIC Generic, parameterized notebook. The Databricks Job runs it once per dataset (For-Each task).
# MAGIC Only **new** files in the source container are picked up thanks to Auto Loader checkpoints,
# MAGIC and the raw data is stored as an append-only **Delta** table.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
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

def abfss(container: str, path: str) -> str:
    return f"abfss://{container}@{p_storage_account}.dfs.core.windows.net/{path}"

source_path = abfss(p_container_source, p_file_name)
target_path = abfss(p_container_dest, p_file_name)
checkpoint_path = abfss(p_container_dest, f"checkpoints/{p_file_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Reading

# COMMAND ----------

df_bronze = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", checkpoint_path)
    .load(source_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Writing
# MAGIC `availableNow` processes every new file and then stops, so streaming runs as a cheap batch job.

# COMMAND ----------

query = (
    df_bronze.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .start(target_path)
)
query.awaitTermination()
