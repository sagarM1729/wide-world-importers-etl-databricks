# Databricks notebook source
# MAGIC %md
# MAGIC Task 18.1: Notebook Setup & Load Detection

# COMMAND ----------

import time
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Notebook Setup
SOURCE_TABLE = "wwi.silver.employee_staging"
TARGET_TABLE = "wwi.gold.dim_employee"

# Read Silver Source
df_silver = spark.table(SOURCE_TABLE)

# Determine Load Type (Initial vs Incremental) 
target_exists = spark.catalog.tableExists(TARGET_TABLE)
is_initial_load = True if not target_exists or spark.table(TARGET_TABLE).count() == 0 else False

print(f"Mode: {'INITIAL' if is_initial_load else 'INCREMENTAL'}")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 18.2: Initial Load (Processing June Data)

# COMMAND ----------

if is_initial_load:
    # Task 1.4: Corrected Initial Load selection for Employee
    dim_employee_initial = (df_silver
        .withColumn("employee_key", monotonically_increasing_id() + 1)
        .select(
            col("employee_key").cast("bigint"),
            col("wwi_employee_id").cast("int"),
            col("employee").alias("employee"), 
            col("preferred_name"),
            col("is_salesperson").cast("boolean"),
            col("photo"),
            col("last_updated_timestamp").alias("valid_from"),
            to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
            lit(1).cast("int").alias("is_current"),
            
            # Audit Metadata
            col("created_timestamp"), 
            current_timestamp().alias("updated_timestamp"),
            col("last_updated_timestamp")
        )
    )
    
    dim_employee_initial.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
    print("SUCCESS: June Initial Load for dim_employee completed.")

    # Task 1.8: Validate Gold Load
    final_df = spark.table(TARGET_TABLE)
    total_count = final_df.count()
    active_count = final_df.filter("is_current = 1").count()
    expired_count = final_df.filter("is_current = 0").count()

    print(f"Validation Summary for {TARGET_TABLE}:")
    print(f"   - Total Records: {total_count}")
    print(f"   - Active Records: {active_count}")
    print(f"   - Expired (Historical) Records: {expired_count}")


# COMMAND ----------

# MAGIC %md
# MAGIC Task 18.3: Incremental Load - SCD Type 2 with NEW vs CHANGED Detection

# COMMAND ----------

if not is_initial_load:
    # Task 1.5: Capture Watermark
    df_gold = spark.table(TARGET_TABLE)
    watermark = df_gold.select(max("last_updated_timestamp")).collect()[0][0]
    
    if watermark is None:
        watermark = "1900-01-01 00:00:00"

    print(f"Gold watermark: {watermark}")
    
    # Filter for incremental data
    df_incremental = df_silver.filter(col("last_updated_timestamp") > watermark)
    
    inc_count = df_incremental.count()
    print(f"Incremental records from Silver: {inc_count}")
    
    if inc_count > 0:
        # Get current active Gold records
        df_gold_current = df_gold.filter("is_current = 1")

        # Task 1.6: Detect NEW vs CHANGED (join + attribute comparison)
        new_or_changed_df = (df_incremental.alias("src")
            .join(df_gold_current.alias("tgt"),
                  col("src.wwi_employee_id") == col("tgt.wwi_employee_id"),
                  "left")
            .filter(
                # NEW: record not in Gold
                col("tgt.wwi_employee_id").isNull() |
                
                # CHANGED: record in Gold but attributes differ
                (col("src.employee") != col("tgt.employee")) |
                (col("src.preferred_name") != col("tgt.preferred_name")) |
                (col("src.is_salesperson") != col("tgt.is_salesperson")) |
                (col("src.photo") != col("tgt.photo"))
            )
        )

        new_or_changed_count = new_or_changed_df.count()
        print(f"New or changed records: {new_or_changed_count}")

        if new_or_changed_count > 0:
            # Task 1.6 continued: Expire Old Gold Records (only for CHANGED)
            expired_df = (new_or_changed_df
                .filter(col("tgt.wwi_employee_id").isNotNull())
                .select(
                    col("tgt.employee_key").alias("employee_key"),
                    current_timestamp().alias("valid_to"),
                    lit(0).cast("int").alias("is_current"),
                    current_timestamp().alias("updated_timestamp")
                )
            )

            if expired_df.count() > 0:
                goldTable = DeltaTable.forName(spark, TARGET_TABLE)
                goldTable.alias("tgt").merge(
                    expired_df.alias("src"),
                    "tgt.employee_key = src.employee_key"
                ).whenMatchedUpdate(set={
                    "valid_to": "src.valid_to",
                    "is_current": "src.is_current",
                    "updated_timestamp": "src.updated_timestamp"
                }).execute()
                print(f"✓ Expired {expired_df.count()} changed records")
            
            # Task 1.7: Insert New Versions (NEW + CHANGED)
            max_key = df_gold.select(max("employee_key")).collect()[0][0]
            max_key = max_key if max_key is not None else 0

            new_versions = (new_or_changed_df
                .withColumn("employee_key", monotonically_increasing_id() + lit(max_key) + 1)
                .select(
                    col("employee_key").cast("bigint"), 
                    col("src.wwi_employee_id").cast("int"), 
                    col("src.employee"), 
                    col("src.preferred_name"), 
                    col("src.is_salesperson").cast("boolean"), 
                    col("src.photo"),
                    col("src.last_updated_timestamp").alias("valid_from"),
                    to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
                    lit(1).cast("int").alias("is_current"),
                    
                    # Metadata
                    current_timestamp().alias("created_timestamp"), 
                    current_timestamp().alias("updated_timestamp"),
                    col("src.last_updated_timestamp")
                )
            )
            
            # Append new active versions
            new_versions.write.format("delta").mode("append").saveAsTable(TARGET_TABLE)
            print(f"✓ Inserted {new_versions.count()} new/changed records")
        else:
             print("No actual changes detected (records passed watermark but attributes unchanged)")

    else:
        print("No new data found since last run.")

    # Task 1.8: Validate Gold Load
    final_df = spark.table(TARGET_TABLE)
    total_count = final_df.count()
    active_count = final_df.filter("is_current = 1").count()
    expired_count = final_df.filter("is_current = 0").count()

    print("=" * 60)
    print("VALIDATION SUMMARY")
    print("=" * 60)
    print(f"Total Records: {total_count}")
    print(f"Active Records (is_current=1): {active_count}")
    print(f"Expired Records (is_current=0): {expired_count}")
    print("=" * 60)