# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Orders
# MAGIC Incrementally reads new Bronze orders, fixes data types, derives `year`, and appends them to the Silver Delta table.

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, dense_rank, desc, rank, row_number, to_timestamp, year
from pyspark.sql.window import Window

# COMMAND ----------

STORAGE_ACCOUNT = "databrickse2e2026eastus"
ENTITY = "orders"
SILVER_TABLE = "databricks_catalog.silver.orders_silver"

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
    .withColumn("order_date", to_timestamp(col("order_date")))
    .withColumn("year", year(col("order_date")))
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
# MAGIC ### Analysis: top orders per year (window functions, reusable class)
# MAGIC Window functions run on the full Silver table in batch mode, because they are not supported on streams.

# COMMAND ----------

class OrderRankings:
    """Ranks orders by total_amount within each year."""

    def __init__(self, partition_col: str = "year", order_col: str = "total_amount"):
        self.window = Window.partitionBy(partition_col).orderBy(desc(order_col))

    def dense_rank(self, df: DataFrame) -> DataFrame:
        return df.withColumn("dense_flag", dense_rank().over(self.window))

    def rank(self, df: DataFrame) -> DataFrame:
        return df.withColumn("rank_flag", rank().over(self.window))

    def row_number(self, df: DataFrame) -> DataFrame:
        return df.withColumn("row_flag", row_number().over(self.window))

# COMMAND ----------

rankings = OrderRankings()
df_ranked = rankings.row_number(rankings.rank(rankings.dense_rank(spark.table(SILVER_TABLE))))
df_ranked.filter(col("row_flag") <= 5).orderBy("year", "row_flag").display()
