# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import * 
import time

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Reading 

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '01-bronze'
p_file_name = 'products'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"
df = spark.read.format("parquet")\
    .load(raw_path)

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.drop("_rescued_data")

# COMMAND ----------

df.createOrReplaceTempView("products")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Functions

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION databricks_catalog.bronze.discount_func(p_price DOUBLE)
# MAGIC RETURNS DOUBLE
# MAGIC LANGUAGE SQL
# MAGIC RETURN p_price * 0.90

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT product_id, price, databricks_catalog.bronze.discount_func(price) as discounted_price
# MAGIC FROM products

# COMMAND ----------

df = df.withColumn("discounted_price", expr("databricks_catalog.bronze.discount_func(price)"))
df.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION databricks_catalog.bronze.upper_func(p_brand STRING)
# MAGIC RETURNS STRING
# MAGIC LANGUAGE PYTHON
# MAGIC AS 
# MAGIC $$
# MAGIC     return p_brand.upper()
# MAGIC $$

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *, databricks_catalog.bronze.upper_func(brand) FROM products

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '02-silver'
p_file_name = 'products'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"

df.write.format("delta").mode("overwrite").save(raw_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS databricks_catalog.silver.products_silver
# MAGIC USING DELTA 
# MAGIC LOCATION 'abfss://02-silver@databrickse2e2026eastus.dfs.core.windows.net/products'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_catalog.silver.products_silver LIMIT 5