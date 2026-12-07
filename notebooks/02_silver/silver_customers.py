# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Customers
# MAGIC Incrementally reads new Bronze records, cleans and enriches them, and appends them to the Silver Delta table.
# MAGIC Every record gets a `processed_at` timestamp so downstream layers can pick the latest version of a customer.

# COMMAND ----------

from pyspark.sql.functions import col, concat_ws, count, current_timestamp, split

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
ENTITY = "customers"
SILVER_TABLE = "databricks_catalog.silver.customers_silver"

def abfss(container: str, path: str) -> str:
    return f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{path}"

bronze_path = abfss("01-bronze", ENTITY)
silver_path = abfss("02-silver", ENTITY)
checkpoint_path = abfss("02-silver", f"checkpoints/{ENTITY}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Reading (only new Bronze records)

# COMMAND ----------

df = spark.readStream.format("delta").load(bronze_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transformations

# COMMAND ----------

df_silver = (
    df.drop("_rescued_data")
    .withColumn("domains", split(col("email"), "@")[1])
    .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name")))
    .drop("first_name", "last_name")
    .withColumn("processed_at", current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Writing

# COMMAND ----------

query = (
    df_silver.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start(silver_path)
)
query.awaitTermination()

# COMMAND ----------

spark.sql(f"CREATE TABLE IF NOT EXISTS {SILVER_TABLE} USING DELTA LOCATION '{silver_path}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Quick profiling: customers per email domain

# COMMAND ----------

(
    spark.table(SILVER_TABLE)
    .groupBy("domains")
    .agg(count("customer_id").alias("total_customers"))
    .orderBy(col("total_customers").desc())
    .display()
)
