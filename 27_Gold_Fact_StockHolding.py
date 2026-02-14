# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Widget Setup
dbutils.widgets.text("business_month", "July 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

if not BUSINESS_MONTH:
    dbutils.notebook.exit("ERROR: business_month is mandatory")

print(f"Processing Gold Fact StockHolding for: {BUSINESS_MONTH}")

# Configurations
SOURCE_STAGING = "wwi.silver.stock_holding_staging"
TARGET_FACT = "wwi.gold.fact_stock_holding"

# Task 1.2: Load Silver Source (Filter by business_month)
df_stock_holding_staging = spark.table(SOURCE_STAGING).filter(f"business_month = '{BUSINESS_MONTH}'")

print(f"✓ Loaded {df_stock_holding_staging.count()} records from Silver for {BUSINESS_MONTH}")

# Task 27.2: Define Business Key and Aggregate at Stock Item Grain

# Task 1.3: Create Business Key
# Task 1.4: Aggregate at Stock Item Level
df_stock_holding_aggregated = (df_stock_holding_staging
    .withColumn("stock_holding_business_key", 
                col("wwi_stock_item_id").cast("string"))
    .groupBy("stock_holding_business_key")
    .agg(
        # Identifiers
        first("wwi_stock_item_id").alias("wwi_stock_item_id"),
        first("bin_location").alias("bin_location"),
        
        # Measures (aggregate - use max for snapshot values)
        max("quantity_on_hand").alias("quantity_on_hand"),
        max("last_stocktake_quantity").alias("last_stocktake_quantity"),
        max("last_cost_price").alias("last_cost_price"),
        max("reorder_level").alias("reorder_level"),
        max("target_stock_level").alias("target_stock_level"),
        
        # Audit
        max("last_updated_timestamp").alias("last_updated_timestamp")
    )
)

print(f"✓ Aggregated to {df_stock_holding_aggregated.count()} unique stock items")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 27.3: Load Gold Dimensions (Current Records Only)

# COMMAND ----------

# Task 1.4: Load Dimensions
dim_stock = spark.table("wwi.gold.dim_stock_item").filter("is_current = 1")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 27.2: Surrogate Key Lookups (The Joins)

# COMMAND ----------

# Task 1.5 & 1.7: Join Dimensions and Handle Missing with -1
df_stock_holding_with_keys = (df_stock_holding_aggregated.alias("stg")
    # Join Stock Item
    .join(dim_stock.alias("s"), 
          col("stg.wwi_stock_item_id") == col("s.wwi_stock_item_id"), "left")
    
    .select(
        col("stg.stock_holding_business_key"),
        
        # Surrogate Keys with -1 fallback
        coalesce(col("s.stock_item_key"), lit(-1)).cast("bigint").alias("stock_item_key"),
        
        # Measures
        col("stg.quantity_on_hand").cast("bigint"),
        col("stg.bin_location").cast("string"),
        col("stg.last_stocktake_quantity").cast("bigint"),
        col("stg.last_cost_price").cast("double"),
        col("stg.reorder_level").cast("bigint"),
        col("stg.target_stock_level").cast("bigint"),
        
        # Audit
        current_timestamp().alias("created_timestamp"),
        col("stg.last_updated_timestamp")
    )
)

# Task 27.5: Generate Surrogate Keys for New Records


# Task 1.6: Generate stock_holding_key
target_exists = spark.catalog.tableExists(TARGET_FACT)

if target_exists:
    max_key = spark.table(TARGET_FACT).select(max("stock_holding_key")).collect()[0][0]
    max_key = max_key if max_key is not None else 0
else:
    max_key = 0

df_stock_holding_final = (df_stock_holding_with_keys
    .withColumn("stock_holding_key", monotonically_increasing_id() + max_key + 1)
    .select(
        col("stock_holding_key").cast("bigint"),
        "stock_holding_business_key",
        "stock_item_key",
        "quantity_on_hand", "bin_location", "last_stocktake_quantity",
        "last_cost_price", "reorder_level", "target_stock_level",
        "created_timestamp", "last_updated_timestamp"
    )
)

print(f"✓ Generated surrogate keys starting from {max_key + 1}")

# Deduplicate on business key to prevent MERGE conflicts
df_stock_holding_final = df_stock_holding_final.dropDuplicates(["stock_holding_business_key"])
print(f"✓ Deduplicated to {df_stock_holding_final.count()} unique stock holdings")


# COMMAND ----------

# MAGIC %md
# MAGIC 27.3: Final Transformation and Write

# COMMAND ----------

# Task 1.7: Perform Delta MERGE
if target_exists:
    deltaTable = DeltaTable.forName(spark, TARGET_FACT)
    
    deltaTable.alias("target").merge(
        df_stock_holding_final.alias("source"),
        "target.stock_holding_business_key = source.stock_holding_business_key"
    ).whenMatchedUpdate(set = {
        "stock_item_key": "source.stock_item_key",
        "quantity_on_hand": "source.quantity_on_hand",
        "bin_location": "source.bin_location",
        "last_stocktake_quantity": "source.last_stocktake_quantity",
        "last_cost_price": "source.last_cost_price",
        "reorder_level": "source.reorder_level",
        "target_stock_level": "source.target_stock_level",
        "last_updated_timestamp": "source.last_updated_timestamp"
    }).whenNotMatchedInsertAll().execute()
    
    print("✓ MERGE completed")
else:
    df_stock_holding_final.write.format("delta").mode("overwrite").saveAsTable(TARGET_FACT)
    print("✓ Initial load completed")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 27.7: Validation

# COMMAND ----------

# Task 1.8: Row Count Validation
source_count = df_stock_holding_final.count()
target_count = spark.table(TARGET_FACT).count()

print("=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)
print(f"Source Records Processed: {source_count}")
print(f"Target Fact Table Records: {target_count}")
print(f"Records with Missing Dims (using -1): {spark.table(TARGET_FACT).filter('stock_item_key = -1').count()}")
print("=" * 60)
print(" SUCCESS: Fact Stock Holding table loaded with MERGE logic")
