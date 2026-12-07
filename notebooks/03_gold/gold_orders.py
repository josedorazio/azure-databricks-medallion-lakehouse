# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — FactOrders
# MAGIC
# MAGIC * Takes the latest version of each order from Silver.
# MAGIC * Replaces natural keys with dimension keys:
# MAGIC   * `DimCustomersKey` — surrogate key from `DimCustomers` (SCD Type 1).
# MAGIC   * `DimProductKey` — `product_id` of the **current** version in `DimProducts` (SCD Type 2,
# MAGIC     `__END_AT IS NULL`). Filtering on the current version stops facts from being duplicated
# MAGIC     when a product has several historical versions.
# MAGIC * Upserts on `order_id` with a Delta MERGE, so reruns never create duplicate facts.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
SILVER_TABLE = "databricks_catalog.silver.orders_silver"
GOLD_TABLE = "databricks_catalog.gold.FactOrders"
GOLD_PATH = f"abfss://03-gold@{STORAGE_ACCOUNT}.dfs.core.windows.net/FactOrders"

MEASURES = ["order_date", "year", "quantity", "total_amount"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Latest version of each order

# COMMAND ----------

latest_first = Window.partitionBy("order_id").orderBy(col("processed_at").desc())

df_orders = (
    spark.table(SILVER_TABLE)
    .withColumn("_rn", row_number().over(latest_first))
    .filter(col("_rn") == 1)
    .drop("_rn", "processed_at")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dimension lookups

# COMMAND ----------

df_dim_customers = spark.table("databricks_catalog.gold.DimCustomers").select(
    "DimCustomersKey", col("customer_id").alias("dim_customer_id")
)

df_dim_products = (
    spark.table("databricks_catalog.gold.DimProducts")
    .filter(col("__END_AT").isNull())
    .select(col("product_id").alias("DimProductKey"), col("product_id").alias("dim_product_id"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Build the fact table
# MAGIC Left joins keep every order (and its revenue) even if a dimension member is missing; the key is then NULL.

# COMMAND ----------

df_fact = (
    df_orders
    .join(df_dim_customers, df_orders["customer_id"] == df_dim_customers["dim_customer_id"], "left")
    .join(df_dim_products, df_orders["product_id"] == df_dim_products["dim_product_id"], "left")
    .select("order_id", "DimCustomersKey", "DimProductKey", *MEASURES)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### MERGE into FactOrders

# COMMAND ----------

if spark.catalog.tableExists(GOLD_TABLE):
    changed = " OR ".join(
        f"NOT (target.{c} <=> source.{c})" for c in ["DimCustomersKey", "DimProductKey", *MEASURES]
    )
    (
        DeltaTable.forName(spark, GOLD_TABLE).alias("target")
        .merge(df_fact.alias("source"), "target.order_id = source.order_id")
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    df_fact.write.mode("overwrite").format("delta").option("path", GOLD_PATH).saveAsTable(GOLD_TABLE)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_catalog.gold.FactOrders ORDER BY order_id DESC LIMIT 20
