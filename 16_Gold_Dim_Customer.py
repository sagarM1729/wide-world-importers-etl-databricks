# Databricks notebook source
# MAGIC %md
# MAGIC Task 16.1: Notebook Setup & Load Detection

# COMMAND ----------

import time
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Task 1.1: Notebook Setup
SOURCE_TABLE = "wwi.silver.customer_staging"
TARGET_TABLE = "wwi.gold.dim_customer"

# Task 1.2: Read Silver Source
df_silver = spark.table(SOURCE_TABLE)

# Task 1.3: Determine Load Type (Initial vs Incremental)
target_exists = spark.catalog.tableExists(TARGET_TABLE)
is_initial_load = True if not target_exists or spark.table(TARGET_TABLE).count() == 0 else False

print(f"Load Type Detected: {'INITIAL' if is_initial_load else 'INCREMENTAL'}")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 16.2: Initial Load (Processing June Data)

# COMMAND ----------

if is_initial_load:
    # Task 1.4: Initial Load Logic
    dim_customer_initial = (df_silver
    .withColumn("customer_key", monotonically_increasing_id() + 1)
    .select(
        col("customer_key").cast("bigint"),
        col("wwi_customer_id").cast("int"),
        col("customer"), 
        col("bill_to_customer").cast("int"),
        col("category"),
        col("buying_group"),
        col("primary_contact").cast("int"),
        col("postal_code").cast("int"),
        
        # SCD Type 2 Attributes
        col("last_updated_timestamp").alias("valid_from"),
        to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
        lit(1).cast("int").alias("is_current"),
        
        # Audit Metadata
        current_timestamp().alias("created_timestamp"),
        current_timestamp().alias("updated_timestamp"),
        col("last_updated_timestamp") 
        )
    )
    
    # Write the Delta Table
    dim_customer_initial.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
    print("SUCCESS: June Initial Load completed.")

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
# MAGIC Task 16.3: Incremental Load - SCD Type 2 with NEW vs CHANGED Detection

# COMMAND ----------

if not is_initial_load:
    # 1. Capture the Watermark from the current Gold table
    df_gold = spark.table(TARGET_TABLE)
    watermark = df_gold.select(max("last_updated_timestamp")).collect()[0][0]
    
    if watermark is None:
        watermark = "1900-01-01 00:00:00"
        
    print(f"Gold watermark: {watermark}")
    
    # 2. Identify new or changed records from Silver - Filter for incremental
    df_incremental = df_silver.filter(col("last_updated_timestamp") > watermark)
    
    inc_count = df_incremental.count()
    print(f"Incremental records from Silver: {inc_count}")
    
    if inc_count > 0:
        # 3. Get current active Gold records
        df_gold_current = df_gold.filter("is_current = 1")
        
        # 4. Detect NEW vs CHANGED (join + attribute comparison)
        new_or_changed_df = (df_incremental.alias("src")
            .join(df_gold_current.alias("tgt"),
                  col("src.wwi_customer_id") == col("tgt.wwi_customer_id"),
                  "left")
            .filter(
                # NEW: Customer not in Gold
                col("tgt.wwi_customer_id").isNull() |
                
                # CHANGED: Customer in Gold but attributes differ
                (col("src.customer") != col("tgt.customer")) |
                (col("src.bill_to_customer") != col("tgt.bill_to_customer")) |
                (col("src.category") != col("tgt.category")) |
                (col("src.buying_group") != col("tgt.buying_group")) |
                (col("src.primary_contact") != col("tgt.primary_contact")) |
                (col("src.postal_code") != col("tgt.postal_code"))
            )
        )
        
        new_or_changed_count = new_or_changed_df.count()
        print(f"New or changed records: {new_or_changed_count}")
        
        if new_or_changed_count > 0:
             # 5. Expire only CHANGED records (those that exist in Gold)
            expired_df = (new_or_changed_df
                .filter(col("tgt.wwi_customer_id").isNotNull())  # Only existing records
                .select(
                    col("tgt.customer_key").alias("customer_key"),
                    current_timestamp().alias("valid_to"),
                    lit(0).cast("int").alias("is_current"),
                    current_timestamp().alias("updated_timestamp")
                )
            )
            
            if expired_df.count() > 0:
                goldTable = DeltaTable.forName(spark, TARGET_TABLE)
                goldTable.alias("tgt").merge(
                    expired_df.alias("src"),
                    "tgt.customer_key = src.customer_key"
                ).whenMatchedUpdate(set={
                    "valid_to": "src.valid_to",
                    "is_current": "src.is_current",
                    "updated_timestamp": "src.updated_timestamp"
                }).execute()
                
                print(f"✓ Expired {expired_df.count()} changed records")
        
            # 6. INSERT new active versions
            max_key = df_gold.select(max("customer_key")).collect()[0][0]
            max_key = max_key if max_key is not None else 0
            
            new_versions = (new_or_changed_df
                .withColumn("customer_key", monotonically_increasing_id() + lit(max_key) + 1)
                .select(
                    col("customer_key").cast("bigint"),
                    col("src.wwi_customer_id").cast("int"),
                    col("src.customer"), 
                    col("src.bill_to_customer").cast("int"),
                    col("src.category"),
                    col("src.buying_group"),
                    col("src.primary_contact").cast("int"),
                    col("src.postal_code").cast("int"),
                    
                    # SCD Type 2 Metadata
                    col("src.last_updated_timestamp").alias("valid_from"), 
                    to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"), 
                    lit(1).cast("int").alias("is_current"), 
                    
                    current_timestamp().alias("created_timestamp"),
                    current_timestamp().alias("updated_timestamp"),
                    col("src.last_updated_timestamp") 
                )
            )
            
            # Append the new records to the Gold table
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