# Databricks notebook source
# MAGIC %md
# MAGIC Task 19.1: Notebook Setup & Load Detection

# COMMAND ----------

import time
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Notebook Setup
SOURCE_TABLE = "wwi.silver.payment_method_staging"
TARGET_TABLE = "wwi.gold.dim_payment_method"

# Read Silver Source
df_silver = spark.table(SOURCE_TABLE)

# Determine Load Type: Initial (June) vs Incremental (July)
target_exists = spark.catalog.tableExists(TARGET_TABLE)
is_initial_load = True if not target_exists or spark.table(TARGET_TABLE).count() == 0 else False

print(f"Workflow Mode: {'INITIAL LOAD' if is_initial_load else 'INCREMENTAL LOAD'}")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 19.2: Initial Load (For June 2016)

# COMMAND ----------

if is_initial_load:
    # Task 1.4: Initial Load Logic
    dim_payment_initial = (df_silver
        .withColumn("payment_method_key", monotonically_increasing_id() + 1)
        .select(
            col("payment_method_key").cast("bigint"),
            col("wwi_payment_method_id").cast("bigint"),
            col("payment_method").cast("string"),
            
            # SCD Type 2 Attributes
            col("last_updated_timestamp").alias("valid_from"),
            to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
            lit(1).cast("int").alias("is_current"),
            
            # Metadata
            col("created_timestamp"),
            current_timestamp().alias("updated_timestamp"),
            col("last_updated_timestamp") 
        )
    )
    
    # Write the Delta Table
    dim_payment_initial.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
    print("SUCCESS: June Initial Load for dim_payment_method completed.")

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
# MAGIC Task 19.3: Incremental Load - SCD Type 2 with NEW vs CHANGED Detection

# COMMAND ----------

if not is_initial_load:
    # Task 1.5: Capture Watermark
    df_gold = spark.table(TARGET_TABLE)
    watermark = df_gold.select(max("last_updated_timestamp")).collect()[0][0]
    
    if watermark is None:
        watermark = "1900-01-01 00:00:00"

    print(f"Gold watermark: {watermark}")
    
    # Filter for July data
    df_incremental = df_silver.filter(col("last_updated_timestamp") > watermark)
    
    inc_count = df_incremental.count()
    print(f"Incremental records from Silver: {inc_count}")
    
    if inc_count > 0:
        # Get current active Gold records
        df_gold_current = df_gold.filter("is_current = 1")
        
        # Detect NEW vs CHANGED
        new_or_changed_df = (df_incremental.alias("src")
            .join(df_gold_current.alias("tgt"),
                  col("src.wwi_payment_method_id") == col("tgt.wwi_payment_method_id"),
                  "left")
            .filter(
                # NEW
                col("tgt.wwi_payment_method_id").isNull() |
                
                # CHANGED
                (col("src.payment_method") != col("tgt.payment_method"))
            )
        )
        
        new_or_changed_count = new_or_changed_df.count()
        print(f"New or changed records: {new_or_changed_count}")
        
        if new_or_changed_count > 0:
            # Task 1.6: Detect Changes & Expire Old Gold Records (for Changed only)
            expired_df = (new_or_changed_df
                .filter(col("tgt.wwi_payment_method_id").isNotNull())
                .select(
                    col("tgt.payment_method_key").alias("payment_method_key"),
                    current_timestamp().alias("valid_to"),
                    lit(0).cast("int").alias("is_current"),
                    current_timestamp().alias("updated_timestamp")
                )
            )

            if expired_df.count() > 0:
                goldTable = DeltaTable.forName(spark, TARGET_TABLE)
                goldTable.alias("tgt").merge(
                    expired_df.alias("src"),
                    "tgt.payment_method_key = src.payment_method_key"
                ).whenMatchedUpdate(set={
                    "valid_to": "src.valid_to",
                    "is_current": "src.is_current",
                    "updated_timestamp": "src.updated_timestamp"
                }).execute()
                print(f"✓ Expired {expired_df.count()} changed records")
            
            # Task 1.7: Insert New versions
            max_key = df_gold.select(max("payment_method_key")).collect()[0][0]
            max_key = max_key if max_key is not None else 0

            new_versions = (new_or_changed_df
                .withColumn("payment_method_key", monotonically_increasing_id() + lit(max_key) + 1)
                .select(
                    col("payment_method_key").cast("bigint"),
                    col("src.wwi_payment_method_id").cast("bigint"),
                    col("src.payment_method").cast("string"),
                    col("src.last_updated_timestamp").alias("valid_from"),
                    to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
                    lit(1).alias("is_current"),
                    current_timestamp().alias("created_timestamp"),
                    current_timestamp().alias("updated_timestamp"),
                    col("src.last_updated_timestamp")
                )
            )
            new_versions.write.format("delta").mode("append").saveAsTable(TARGET_TABLE)
            print(f"✓ Inserted {new_versions.count()} new/changed records")
        else:
            print("No actual changes detected (records passed watermark but attributes unchanged)")

    else:
        print("No new data found since last run. ")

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