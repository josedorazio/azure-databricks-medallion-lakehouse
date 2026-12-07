# Databricks notebook source
# MAGIC %md
# MAGIC # Fact orders   

# COMMAND ----------

df = spark.sql("SELECT * FROM databricks_catalog.silver.orders_silver")

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC select *  FROM databricks_catalog.gold.dimproducts

# COMMAND ----------

df_dim_customer = spark.sql("SELECT DimCustomersKey, customer_id AS dim_customer_id FROM databricks_catalog.gold.dimcustomers")
df_dim_product = spark.sql("SELECT product_id AS DimProductKey, product_id AS dim_product_id FROM databricks_catalog.gold.dimproducts")

# COMMAND ----------

# MAGIC %md
# MAGIC **Fact dataframe**

# COMMAND ----------

# DBTITLE 1,Build fact dataframe
df_fact = df.join(df_dim_customer,  df["customer_id"] == df_dim_customer["dim_customer_id"])\
    .join(df_dim_product ,df["product_id"] == df_dim_product["dim_product_id"], how='left')
df_fact.display()

# COMMAND ----------

df_fact_final = df_fact.drop("dim_customer_id", "dim_product_id", "customer_id", "product_id")

# COMMAND ----------

df_fact_final.display()

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
p_container_source = '03-gold'
p_file_name = 'FactOrders'
raw_path = f"abfss://{p_container_source}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{p_file_name}"

if spark.catalog.tableExists("databricks_catalog.gold.FactOrders"):
    delta_obj = DeltaTable.forName(spark, "databricks_catalog.gold.FactOrders")
    delta_obj.alias("target").merge(df_fact_final.alias("source"), "target.order_id = source.order_id AND target.DimCustomerKey = source.DimCustomerKey AND target.DimProductKey = source.DimProductKey")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()
else:
    df_fact_final.write.mode("overwrite")\
        .format("delta")\
        .option("path", raw_path)\
        .saveAsTable("databricks_catalog.gold.FactOrders")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_catalog.gold.FactOrders