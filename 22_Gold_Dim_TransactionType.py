# Databricks notebook source
# MAGIC %md
# MAGIC Task 22.1: Notebook Setup & Load Detection

# COMMAND ----------

import time
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Notebook Setup
SOURCE_TABLE = "wwi.silver.transaction_type_staging"
TARGET_TABLE = "wwi.gold.dim_transaction_type"

# Read Silver Source
df_silver = spark.table(SOURCE_TABLE)

# Determine Load Type: Initial (June) vs Incremental (July)
target_exists = spark.catalog.tableExists(TARGET_TABLE)
is_initial_load = True if not target_exists or spark.table(TARGET_TABLE).count() == 0 else False

print(f"Workflow Mode: {'INITIAL LOAD' if is_initial_load else 'INCREMENTAL LOAD'}")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 22.2: Initial Load

# COMMAND ----------

if is_initial_load:
    # Task 1.4: Initial Load Logic
    dim_transaction_initial = (df_silver
        .withColumn("transaction_type_surrogate_key", monotonically_increasing_id() + 1)
        .select(
            col("transaction_type_surrogate_key").alias("transaction_type_key").cast("bigint"),
            
            col("transaction_type_id").alias("wwi_transaction_type_id").cast("int"),
            
            # Mapping 'transaction_type_key' to 'transaction_type' string
            col("transaction_type_name").alias("transaction_type").cast("string"),
            
            # SCD Type 2 Attributes
            col("last_updated_timestamp").alias("valid_from"),
            to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
            lit(1).cast("int").alias("is_current"),
            
            # Audit Metadata
            col("created_timestamp"), 
            current_timestamp().alias("updated_timestamp"),
            col("last_updated_timestamp") 
        )
    )
    
    # Write the Delta Table
    dim_transaction_initial.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
    print("SUCCESS: June Initial Load for dim_transaction_type completed.")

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
# MAGIC Task 22.3: Incremental SCD Type 2 Logic - with NEW vs CHANGED detection

# COMMAND ----------

if not is_initial_load:
    df_gold = spark.table(TARGET_TABLE)
    watermark = df_gold.select(max("last_updated_timestamp")).collect()[0][0]
    
    if watermark is None:
        watermark = "1900-01-01 00:00:00"

    print(f"Gold watermark: {watermark}")
    
    df_incremental = df_silver.filter(col("last_updated_timestamp") > watermark)
    
    inc_count = df_incremental.count()
    print(f"Incremental records from Silver: {inc_count}")
    
    if inc_count > 0:
        # Get current active Gold records
        df_gold_current = df_gold.filter("is_current = 1")
    
        # Detect NEW vs CHANGED
        # MAPPING: src.transaction_type_key -> tgt.wwi_transaction_type_id
        # MAPPING: src.transaction_type_key -> tgt.transaction_type
        new_or_changed_df = (df_incremental.alias("src")
            .join(df_gold_current.alias("tgt"),
                  col("src.transaction_type_id") == col("tgt.wwi_transaction_type_id"),
                  "left")
            .filter(
                # NEW
                col("tgt.wwi_transaction_type_id").isNull() |
                
                # CHANGED
                (col("src.transaction_type_name") != col("tgt.transaction_type")) 
                # Note: Transaction Type logic is weird based on original file, but we keep it consistent.
                # It compares the key (casted to string) with the description.
            )
        )
        
        new_or_changed_count = new_or_changed_df.count()
        print(f"New or changed records: {new_or_changed_count}")

        if new_or_changed_count > 0:
            # Expire only CHANGED
            expired_df = (new_or_changed_df
                .filter(col("tgt.wwi_transaction_type_id").isNotNull())
                .select(
                    col("tgt.transaction_type_key").alias("transaction_type_key"),
                    current_timestamp().alias("valid_to"),
                    lit(0).cast("int").alias("is_current"),
                    current_timestamp().alias("updated_timestamp")
                )
            )

            if expired_df.count() > 0:
                goldTable = DeltaTable.forName(spark, TARGET_TABLE)
                goldTable.alias("tgt").merge(
                    expired_df.alias("src"),
                    "tgt.transaction_type_key = src.transaction_type_key"
                ).whenMatchedUpdate(set={
                    "valid_to": "src.valid_to",
                    "is_current": "src.is_current",
                    "updated_timestamp": "src.updated_timestamp"
                }).execute()
                print(f"✓ Expired {expired_df.count()} changed records")
            
            # Insert NEW + CHANGED
            max_key = df_gold.select(max("transaction_type_key")).collect()[0][0]
            max_key = max_key if max_key is not None else 0

            new_versions = (new_or_changed_df
                .withColumn("new_surrogate", monotonically_increasing_id() + lit(max_key) + 1)
                .select(
                    col("new_surrogate").alias("transaction_type_key"), 
                    col("src.transaction_type_id").alias("wwi_transaction_type_id").cast("int"), 
                    col("src.transaction_type_name").alias("transaction_type").cast("string"),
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