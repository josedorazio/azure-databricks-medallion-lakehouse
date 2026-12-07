# Databricks notebook source
# MAGIC %md
# MAGIC ### Data Reading   

# COMMAND ----------

from pyspark.sql.functions import * 
from pyspark.sql.types import * 
from pyspark.sql.window import *

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '01-bronze'
p_file_name = 'orders'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"
## schema_path = f"abfss://{p_container_dest}@{STORAGE_ACCOUNT}.dfs.core.windows.net/checkpoints_{p_file_name}"
df = spark.read.format("parquet")\
    .load(raw_path)

# COMMAND ----------

display(df)

# COMMAND ----------

df.printSchema()    

# COMMAND ----------

df = df.withColumnRenamed("_rescued_data", "rescued_data")
df = df.drop("rescued_data")
df.display()

# COMMAND ----------

df = df.withColumn("order_date", to_timestamp(col('order_date')))

df.display()

# COMMAND ----------

df = df.withColumn("year", year(col('order_date')))
df.display()

# COMMAND ----------

df1 = df.withColumn("dense_flag", dense_rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
df1.display()

# COMMAND ----------

df2 = df1.withColumn("rank_flag", rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
df2.display()

# COMMAND ----------

df3 = df2.withColumn("row_flag", row_number().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
df3.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Classes - OOP

# COMMAND ----------

class windows:

    def dense_rank(self, df):
        df_dense_rank = df.withColumn("dense_flag", dense_rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
        return df_dense_rank
    
    def rank(self, df):
        df_rank = df.withColumn("rank_flag", rank().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
        return df_rank
    
    def row_number(self, df):
        df_row_number = df.withColumn("row_flag", row_number().over(Window.partitionBy("year").orderBy(desc("total_amount"))))
        return df_row_number


# COMMAND ----------

df_new = df

obj = windows()
df_result =  obj.dense_rank(df_new)
display(df_result )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Writing
# MAGIC

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '02-silver'
p_file_name = 'orders'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"

df.write.format("delta").mode("overwrite").save(raw_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS databricks_catalog.silver.orders_silver
# MAGIC USING DELTA 
# MAGIC LOCATION 'abfss://02-silver@databrickse2e2026eastus.dfs.core.windows.net/orders'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_catalog.silver.orders_silver