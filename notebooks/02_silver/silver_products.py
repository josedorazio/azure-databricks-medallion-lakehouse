# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Products
# MAGIC Incrementally reads new Bronze products, applies Unity Catalog functions, and appends them to the Silver Delta table.
# MAGIC The table is **append-only**, so the DLT pipeline in Gold can read it as a stream. `processed_at` orders the
# MAGIC product versions for SCD Type 2.

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, expr

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
ENTITY = "products"
SILVER_TABLE = "databricks_catalog.silver.products_silver"

def abfss(container: str, path: str) -> str:
    return f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{path}"

bronze_path = abfss("01-bronze", ENTITY)
silver_path = abfss("02-silver", ENTITY)
checkpoint_path = abfss("02-silver", f"checkpoints/{ENTITY}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Unity Catalog functions (SQL and Python)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION databricks_catalog.silver.discount_func(p_price DOUBLE)
# MAGIC RETURNS DOUBLE
# MAGIC LANGUAGE SQL
# MAGIC RETURN p_price * 0.90

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION databricks_catalog.silver.upper_func(p_brand STRING)
# MAGIC RETURNS STRING
# MAGIC LANGUAGE PYTHON
# MAGIC AS
# MAGIC $$
# MAGIC     return p_brand.upper() if p_brand is not None else None
# MAGIC $$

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
    .withColumn("discounted_price", expr("databricks_catalog.silver.discount_func(price)"))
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
# MAGIC ### Python UDF demo

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT product_id, brand, databricks_catalog.silver.upper_func(brand) AS brand_upper, price, discounted_price
# MAGIC FROM databricks_catalog.silver.products_silver
# MAGIC LIMIT 5
