# Databricks notebook source
# MAGIC %md
# MAGIC # DLT Pipeline  

# COMMAND ----------

from pyspark.sql.functions import *
import dlt

# COMMAND ----------

# MAGIC %md
# MAGIC **Streaming table**

# COMMAND ----------

# Expectations
my_rules = {
    "rule1" : "product_id IS NOT NULL",
    "rule2" : "product_name IS NOT NULL"
}

# COMMAND ----------

@dlt.table()

@dlt.expect_all_or_drop(my_rules)
def DimProducts_stage():
    df = spark.readStream.table("databricks_catalog.silver.products_silver")
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC **Streaming view**

# COMMAND ----------

@dlt.view

def DimProducts_view():
    df = spark.readStream.table("Live.DimProducts_stage")
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC **DimProducts**

# COMMAND ----------

dlt.create_streaming_table("DimProducts")

# COMMAND ----------

dlt.apply_changes(
    target="DimProducts",
    source="DimProducts_view",
    keys=["product_id"],
    sequence_by="product_id",
    stored_as_scd_type="2"
)