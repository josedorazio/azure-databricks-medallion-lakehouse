# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — DimCustomers (SCD Type 1)
# MAGIC
# MAGIC * Changed attributes **overwrite** the old values (no history).
# MAGIC * Each customer keeps the **same surrogate key** and original `create_date` forever.
# MAGIC * New customers get keys that continue after the current maximum key.
# MAGIC * The MERGE matches on the business key `customer_id` and only touches rows whose attributes changed,
# MAGIC   so rerunning the notebook is safe (idempotent).

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.functions import coalesce, col, current_timestamp, lit, row_number
from pyspark.sql.window import Window

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
SILVER_TABLE = "databricks_catalog.silver.customers_silver"
GOLD_TABLE = "databricks_catalog.gold.DimCustomers"
GOLD_PATH = f"abfss://03-gold@{STORAGE_ACCOUNT}.dfs.core.windows.net/DimCustomers"

BUSINESS_KEY = "customer_id"
ATTRIBUTES = ["email", "domains", "full_name", "city", "state"]

# COMMAND ----------

# MAGIC %md
# MAGIC **Parameters**: `init_load_flag = 1` rebuilds the dimension from scratch; `0` runs an incremental load.

# COMMAND ----------

dbutils.widgets.text("init_load_flag", "0")
init_load_flag = int(dbutils.widgets.get("init_load_flag"))
is_initial_load = init_load_flag == 1 or not spark.catalog.tableExists(GOLD_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Latest version of each customer from Silver

# COMMAND ----------

latest_first = Window.partitionBy(BUSINESS_KEY).orderBy(col("processed_at").desc())

df_source = (
    spark.table(SILVER_TABLE)
    .withColumn("_rn", row_number().over(latest_first))
    .filter(col("_rn") == 1)
    .select(BUSINESS_KEY, *ATTRIBUTES)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Split into existing vs. new customers

# COMMAND ----------

if is_initial_load:
    df_existing = spark.createDataFrame([], f"{BUSINESS_KEY} STRING, DimCustomersKey BIGINT, create_date TIMESTAMP")
    max_surrogate_key = 0
else:
    df_existing = spark.table(GOLD_TABLE).select(BUSINESS_KEY, "DimCustomersKey", "create_date")
    max_surrogate_key = spark.table(GOLD_TABLE).agg({"DimCustomersKey": "max"}).collect()[0][0] or 0

df_joined = df_source.join(df_existing, on=BUSINESS_KEY, how="left")

# Existing customers keep their key and create_date.
df_old = df_joined.filter(col("DimCustomersKey").isNotNull())

# New customers get consecutive keys after the current maximum.
df_new = (
    df_joined.filter(col("DimCustomersKey").isNull())
    .withColumn(
        "DimCustomersKey",
        row_number().over(Window.orderBy(BUSINESS_KEY)) + lit(max_surrogate_key),
    )
    .withColumn("create_date", current_timestamp())
)

df_final = (
    df_old.unionByName(df_new)
    .withColumn("DimCustomersKey", col("DimCustomersKey").cast("bigint"))
    .withColumn("create_date", coalesce(col("create_date"), current_timestamp()))
    .withColumn("update_date", current_timestamp())
    .select("DimCustomersKey", BUSINESS_KEY, *ATTRIBUTES, "create_date", "update_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 1 MERGE

# COMMAND ----------

if is_initial_load:
    (
        df_final.write.mode("overwrite")
        .format("delta")
        .option("overwriteSchema", "true")
        .option("path", GOLD_PATH)
        .saveAsTable(GOLD_TABLE)
    )
else:
    attribute_changed = " OR ".join(f"NOT (target.{c} <=> source.{c})" for c in ATTRIBUTES)
    (
        DeltaTable.forName(spark, GOLD_TABLE).alias("target")
        .merge(df_final.alias("source"), f"target.{BUSINESS_KEY} = source.{BUSINESS_KEY}")
        .whenMatchedUpdate(
            condition=attribute_changed,
            set={**{c: f"source.{c}" for c in ATTRIBUTES}, "update_date": "source.update_date"},
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_catalog.gold.DimCustomers ORDER BY update_date DESC, DimCustomersKey DESC LIMIT 20
