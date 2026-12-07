# Databricks notebook source
from pyspark.sql.functions import * 
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Reading FROM SILVER

# COMMAND ----------


df = spark.sql("SELECT * FROM databricks_catalog.silver.customers_silver")

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.dropDuplicates(subset=['customer_id'])
df.limit(5).display()

# COMMAND ----------

df = df.withColumn("DimCustomersKey", monotonically_increasing_id() + lit(1))

# COMMAND ----------

# MAGIC %md
# MAGIC **Dividing New vs Old Records** 

# COMMAND ----------

init_load_flag = int(dbutils.widgets.get("init_load_flag"))

# COMMAND ----------

if init_load_flag == 0:
    df_old = spark.sql('''
                       SELECT DimCustomersKey, customer_id, create_date, update_date 
                       FROM databricks_catalog.gold.DimCustomers
                       ''')
else:
    df_old = spark.sql('''
                       SELECT 0 AS DimCustomersKey, 0 customer_id, 0 as create_date, 0 AS update_date
                       FROM databricks_catalog.silver.customers_silver
                       WHERE 1 = 0
                       ''')

# COMMAND ----------

# MAGIC %md
# MAGIC **Renaming Columns**

# COMMAND ----------

df_old = df_old.withColumnRenamed("DimCustomersKey", "DimCustomersKey_old")\
    .withColumnRenamed("customer_id", "customer_id_old")\
    .withColumnRenamed("create_date", "create_date_old")\
    .withColumnRenamed("update_date", "update_date_old")

# COMMAND ----------

df_old.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Apply join with old records**

# COMMAND ----------

df_join = df.join(
    df_old, 
    df.customer_id == df_old.customer_id_old, 
    "left"
)

# COMMAND ----------

df_join.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Separating New vs Old**

# COMMAND ----------

df_new = df_join.filter(df_join["DimCustomersKey_old"].isNull())

# COMMAND ----------

df_old = df_join.filter(df_join["DimCustomersKey_old"].isNotNull())


# COMMAND ----------

# MAGIC %md
# MAGIC **Preparing df_old**

# COMMAND ----------

## Dropping all the columns which are not required
df_old = df_old.drop("DimCustomersKey_old", "customer_id_old", "update_date_old")

## Renaming "create_date_old" to "create_date"
df_old = df_old.withColumnRenamed("create_date_old", "create_date")
df_old = df_old.withColumn("create_date", to_timestamp(col("create_date")))

## Recreating "update_date" column with current timestamp
df_old = df_old.withColumn("update_date", current_timestamp())


# COMMAND ----------

df_old.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Preparing df__new**

# COMMAND ----------

## Dropping all the columns which are not required
df_new = df_new.drop("DimCustomersKey_old", "customer_id_old", "update_date_old", "create_date_old")

## Recreating "update_date" column with current timestamp
df_new = df_new.withColumn("update_date", current_timestamp())
df_new = df_new.withColumn("create_date", current_timestamp())

# COMMAND ----------

df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Surrogate key - From 1

# COMMAND ----------

df_new = df_new.withColumn("DimCustomerskey", monotonically_increasing_id() + lit(1))
df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Adding MAX surrogate key**

# COMMAND ----------

if init_load_flag == 1:
    max_surrogate_key = 0
else:
    df_max_surrogate_key = spark.sql("SELECT MAX(DimCustomersKey) as max_surrogate_key FROM databricks_catalog.gold.DimCustomers")
    max_surrogate_key = df_max_surrogate_key.collect()[0]['max_surrogate_key']

# COMMAND ----------

df_new = df_new.withColumn("DimCustomersKey", monotonically_increasing_id() + lit(max_surrogate_key))


# COMMAND ----------

# MAGIC %md
# MAGIC **Union of df_old and df_new**

# COMMAND ----------

df_final = df_new.unionByName(df_old)


# COMMAND ----------

df_final.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD TYPE -1 

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '03-gold'
p_file_name = 'DimCustomers'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"

if  spark.catalog.tableExists("databricks_catalog.gold.DimCustomers"):
    delta_obj = DeltaTable.forPath(spark, raw_path)
    delta_obj.alias("target")\
        .merge(df_final.alias("source"), "target.DimCustomersKey = source.DimCustomersKey")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()
else:
    df_final.write.mode("overwrite")\
        .format("delta")\
        .option("path", raw_path)\
        .saveAsTable("databricks_catalog.gold.DimCustomers")

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_catalog.gold.dimcustomers order by customer_id desc

# COMMAND ----------

