# Databricks notebook source
# MAGIC %md
# MAGIC Task 17.1: Notebook Setup

# COMMAND ----------

import time
from pyspark.sql.functions import *

# Notebook Setup
SOURCE_TABLE = "wwi.silver.date_staging"
TARGET_TABLE = "wwi.gold.dim_date"

# Read Silver Source
df_silver = spark.table(SOURCE_TABLE)

# Determine Load Type: Date dim is usually a one-time setup or full refresh
target_exists = spark.catalog.tableExists(TARGET_TABLE)
is_initial_load = True if not target_exists or spark.table(TARGET_TABLE).count() == 0 else False

# COMMAND ----------

# MAGIC %md
# MAGIC Task 17.2: Gold Date Dimension Transformation

# COMMAND ----------

if is_initial_load:
    # Logic for Date Dimension
    dim_date_final = (df_silver
        .select(
            col("id").cast("int"), 
            col("date_key").cast("int"), 
            col("date_value").cast("date"),
            col("day_number").cast("int"),
            col("day").cast("string"),
            col("month_name").cast("string"),
            col("month").cast("int"),
            col("short_month").cast("string"),
            col("calendar_month_number").cast("int"),
            col("calendar_month_label").cast("string"),
            col("calendar_year").cast("int"),
            col("calendar_year_label").cast("string"),
            col("fiscal_month_number").cast("int"),
            col("fiscal_month_label").cast("string"),
            col("fiscal_year").cast("int"),
            col("fiscal_year_label").cast("string"),
            col("is_weekend").cast("string"),
            col("business_month").cast("string"),
            col("iso_week_number").cast("int"),
            
            # SCD Metadata for Consistency across Gold
            col("created_timestamp").alias("valid_from"), 
            to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
            lit(1).cast("int").alias("is_current"),
            
            # Audit Metadata
            current_timestamp().alias("created_timestamp"),
            current_timestamp().alias("updated_timestamp"),
            col("last_updated_timestamp")
        )
    )
    
    # Write to Gold
    dim_date_final.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
    print("SUCCESS: Gold Dim Date initialized for the entire pipeline.")
else:
    print("Date Dimension already exists. Skipping re-load to preserve static integrity.")

     # Task 1.8: Validate Gold Load
final_df = spark.table(TARGET_TABLE)
total_count = final_df.count()
active_count = final_df.filter("is_current = 1").count()
expired_count = final_df.filter("is_current = 0").count()

print(f"Validation Summary for {TARGET_TABLE}:")
print(f"   - Total Records: {total_count}")
print(f"   - Active Records: {active_count}")
print(f"   - Expired (Historical) Records: {expired_count}")