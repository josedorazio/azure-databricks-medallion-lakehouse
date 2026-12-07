# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — DimProducts (SCD Type 2) with Delta Live Tables
# MAGIC
# MAGIC Declarative pipeline: Silver stream → staging table with data quality rules → view → SCD Type 2 dimension.
# MAGIC Versions are ordered by `processed_at` (when the record reached Silver), so each change to a product
# MAGIC creates a new row with its own `__START_AT` / `__END_AT` validity window.
# MAGIC
# MAGIC *Run this notebook as a DLT / Lakeflow pipeline, not interactively.*

# COMMAND ----------

import dlt
from pyspark.sql.functions import col

# COMMAND ----------

# MAGIC %md
# MAGIC **Staging streaming table with data quality expectations**

# COMMAND ----------

quality_rules = {
    "valid_product_id": "product_id IS NOT NULL",
    "valid_product_name": "product_name IS NOT NULL",
}

@dlt.table(name="DimProducts_stage", comment="Products from Silver that passed the quality rules.")
@dlt.expect_all_or_drop(quality_rules)
def dim_products_stage():
    return spark.readStream.table("databricks_catalog.silver.products_silver")

# COMMAND ----------

# MAGIC %md
# MAGIC **Streaming view**

# COMMAND ----------

@dlt.view(name="DimProducts_view")
def dim_products_view():
    return dlt.read_stream("DimProducts_stage")

# COMMAND ----------

# MAGIC %md
# MAGIC **DimProducts — SCD Type 2**

# COMMAND ----------

dlt.create_streaming_table(name="DimProducts", comment="Product dimension with full change history (SCD Type 2).")

dlt.apply_changes(
    target="DimProducts",
    source="DimProducts_view",
    keys=["product_id"],
    sequence_by=col("processed_at"),
    stored_as_scd_type=2,
    # A product re-ingested with identical attributes should not create a new version.
    track_history_except_column_list=["processed_at"],
)
