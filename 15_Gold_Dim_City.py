# Databricks notebook source
# MAGIC %md
# MAGIC Task 15.1: Notebook Setup & Watermarking

# COMMAND ----------

import time
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Environment Setup
SOURCE_TABLE = "wwi.silver.city_staging"
TARGET_TABLE = "wwi.gold.dim_city"

# Read Silver Source
df_silver = spark.table(SOURCE_TABLE)

# Check if Target exists to decide Load Type
target_exists = spark.catalog.tableExists(TARGET_TABLE)
is_initial_load = True if not target_exists or spark.table(TARGET_TABLE).count() == 0 else False

print(f"Load Type: {'INITIAL LOAD' if is_initial_load else 'INCREMENTAL LOAD'}")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 15.2: The Initial Load (Processing June Data)

# COMMAND ----------

if is_initial_load:
    dim_city_initial = (df_silver
        .withColumn("city_key", monotonically_increasing_id() + 1)
        .select(
            col("city_key").cast("bigint"),
            col("wwi_city_id").cast("int"),
            col("city").cast("string"),
            col("state_province").cast("string"),
            col("country").cast("string"),
            col("continent").cast("string"),
            col("sales_territory").cast("string"),
            col("region").cast("string"),
            col("subregion").cast("string"),
            col("location").cast("string"),
            col("latest_recorded_population").cast("bigint"),
            
            # SCD Type 2 Attributes
            col("last_updated_timestamp").alias("valid_from"),
            to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
            lit(1).cast("int").alias("is_current"),
            
            # Metadata
            current_timestamp().alias("created_timestamp"),
            current_timestamp().alias("updated_timestamp"),
            col("last_updated_timestamp")
        )
    )
    
    dim_city_initial.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
    print("✓ Initial load completed")
    
    # Validation
    final_df = spark.table(TARGET_TABLE)
    total_count = final_df.count()
    active_count = final_df.filter("is_current = 1").count()
    
    print(f"Validation Summary:")
    print(f"   - Total Records: {total_count}")
    print(f"   - Active Records: {active_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 15.3: Incremental Load (July Data) - SCD Type 2 with NEW vs CHANGED Detection

# COMMAND ----------

if not is_initial_load:
    # 1. Get watermark
    df_gold = spark.table(TARGET_TABLE)
    watermark = df_gold.select(max("last_updated_timestamp")).collect()[0][0]
    
    if watermark is None:
        watermark = "1900-01-01 00:00:00"
    
    print(f"Gold watermark: {watermark}")
    
    # 2. Filter Silver for incremental records
    df_incremental = df_silver.filter(col("last_updated_timestamp") > watermark)
    
    inc_count = df_incremental.count()
    print(f"Incremental records from Silver: {inc_count}")
    
    if inc_count > 0:
        # 3. Get current active Gold records
        df_gold_current = df_gold.filter("is_current = 1")
        
        # 4. Detect NEW vs CHANGED (join + attribute comparison)
        new_or_changed_df = (df_incremental.alias("src")
            .join(df_gold_current.alias("tgt"),
                  col("src.wwi_city_id") == col("tgt.wwi_city_id"),
                  "left")
            .filter(
                # NEW: City not in Gold
                col("tgt.wwi_city_id").isNull() |
                
                # CHANGED: City in Gold but attributes differ
                (col("src.city") != col("tgt.city")) |
                (col("src.state_province") != col("tgt.state_province")) |
                (col("src.country") != col("tgt.country")) |
                (col("src.continent") != col("tgt.continent")) |
                (col("src.sales_territory") != col("tgt.sales_territory")) |
                (col("src.region") != col("tgt.region")) |
                (col("src.subregion") != col("tgt.subregion")) |
                (col("src.location") != col("tgt.location")) |
                (col("src.latest_recorded_population") != col("tgt.latest_recorded_population"))
            )
        )
        
        new_or_changed_count = new_or_changed_df.count()
        print(f"New or changed records: {new_or_changed_count}")
        
        if new_or_changed_count > 0:
            # 5. Expire only CHANGED records (those that exist in Gold)
            expired_df = (new_or_changed_df
                .filter(col("tgt.wwi_city_id").isNotNull())  # Only existing records
                .select(
                    col("tgt.city_key").alias("city_key"),
                    current_timestamp().alias("valid_to"),
                    lit(0).cast("int").alias("is_current"),
                    current_timestamp().alias("updated_timestamp")
                )
            )
            
            if expired_df.count() > 0:
                goldTable = DeltaTable.forName(spark, TARGET_TABLE)
                goldTable.alias("tgt").merge(
                    expired_df.alias("src"),
                    "tgt.city_key = src.city_key"
                ).whenMatchedUpdate(set={
                    "valid_to": "src.valid_to",
                    "is_current": "src.is_current",
                    "updated_timestamp": "src.updated_timestamp"
                }).execute()
                
                print(f"✓ Expired {expired_df.count()} changed records")
            
            # 6. Insert NEW + CHANGED versions
            max_key = df_gold.select(max("city_key")).collect()[0][0]
            max_key = max_key if max_key is not None else 0
            
            new_versions = (new_or_changed_df
                .withColumn("city_key", monotonically_increasing_id() + lit(max_key) + 1)
                .select(
                    col("city_key").cast("bigint"),
                    col("src.wwi_city_id").cast("int"),
                    col("src.city").cast("string"),
                    col("src.state_province").cast("string"),
                    col("src.country").cast("string"),
                    col("src.continent").cast("string"),
                    col("src.sales_territory").cast("string"),
                    col("src.region").cast("string"),
                    col("src.subregion").cast("string"),
                    col("src.location").cast("string"),
                    col("src.latest_recorded_population").cast("bigint"),
                    col("src.last_updated_timestamp").alias("valid_from"),
                    to_timestamp(lit("9999-12-31 23:59:59")).alias("valid_to"),
                    lit(1).cast("int").alias("is_current"),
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
        print("No new data since last run")
    
    # Validation
    final_df = spark.table(TARGET_TABLE)
    total_count = final_df.count()
    # active_count = final_df.filter("is_current = 1").count() # Redundant
    active_count = final_df.filter("is_current = 1").count()
    expired_count = final_df.filter("is_current = 0").count()
    
    print("=" * 60)
    print("VALIDATION SUMMARY")
    print("=" * 60)
    print(f"Total Records: {total_count}")
    print(f"Active Records (is_current=1): {active_count}")
    print(f"Expired Records (is_current=0): {expired_count}")
    print("=" * 60)