# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import * 
import time

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Reading 

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '01-bronze'
p_file_name = 'customers'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"
df = spark.read.format("parquet")\
    .load(raw_path)

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.drop("_rescued_data")

# COMMAND ----------

df1 = df.withColumn("domains", split(col("email"), "@")[1])
df1.display()

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

df1.groupby("domains").agg(count("customer_id").alias("total_customer")).sort("total_customer", ascending = False).display()

# COMMAND ----------

df_gmail = df1.filter(col("domains") == 'gmail.com')
df_yahoo = df1.filter(col("domains") == 'yahoo.com')
df_hotmail = df1.filter(col("domains") == 'hotmail.com')


df_gmail.display()
df_yahoo.display()
df_hotmail.display()

# COMMAND ----------

df1 = df1.withColumn("full_name", concat(col("first_name"), lit(' '), col("last_name")))
df1 = df1.drop("first_name", "last_name")
df1.display()

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '02-silver'
p_file_name = 'customers'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"

df1.write.format("delta").mode("overwrite").save(raw_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS databricks_catalog.silver.customers_silver
# MAGIC USING DELTA 
# MAGIC LOCATION 'abfss://02-silver@databrickse2e2026eastus.dfs.core.windows.net/customers'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_catalog.silver.customers_silver