# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Widget Setup
dbutils.widgets.text("business_month", "July 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

if not BUSINESS_MONTH:
    dbutils.notebook.exit("ERROR: business_month is mandatory")

print(f"Processing Gold Fact Purchase for: {BUSINESS_MONTH}")

# Configurations
SOURCE_STAGING = "wwi.silver.purchase_staging"
TARGET_FACT = "wwi.gold.fact_purchase"

# Task 1.2: Load Silver Source (Filter by business_month)
df_purchase_staging = spark.table(SOURCE_STAGING).filter(f"business_month = '{BUSINESS_MONTH}'")

print(f"✓ Loaded {df_purchase_staging.count()} records from Silver for {BUSINESS_MONTH}")

# Task 25.2: Define Business Key and Aggregate at PO-Line Grain


# Task 1.3: Create Business Key
# Task 1.4: Aggregate at Purchase Order Line Level (PO + Stock Item)
df_purchase_aggregated = (df_purchase_staging
    .withColumn("po_line_business_key", 
                concat_ws("-", col("wwi_purchase_order_id"), col("wwi_stock_item_id")))
    .groupBy("po_line_business_key")
    .agg(
        # Identifiers
        first("wwi_purchase_order_id").alias("wwi_purchase_order_id"),
        first("wwi_supplier_id").alias("wwi_supplier_id"),
        first("wwi_stock_item_id").alias("wwi_stock_item_id"),
        first("date_key").alias("date_key"),
        first("package").alias("package"),
        first("is_order_finalized").alias("is_order_finalized"),
        
        # Measures (aggregate)
        sum("ordered_outers").alias("ordered_outers"),
        sum("ordered_quantity").alias("ordered_quantity"),
        sum("received_outers").alias("received_outers"),
        
        # Audit
        max("last_updated_timestamp").alias("last_updated_timestamp")
    )
)

print(f"✓ Aggregated to {df_purchase_aggregated.count()} unique PO lines")


# Task 25.3: Load Gold Dimensions (Current Records Only)

# Task 1.4: Load Dimensions
dim_date = spark.table("wwi.gold.dim_date")
dim_supplier = spark.table("wwi.gold.dim_supplier").filter("is_current = 1")
dim_stock = spark.table("wwi.gold.dim_stock_item").filter("is_current = 1")


# COMMAND ----------

# Task 1.5 & 1.7: Join Dimensions and Handle Missing with -1
df_purchase_with_keys = (df_purchase_aggregated.alias("stg")
    # Join Date
    .join(dim_date.alias("d"), 
          col("stg.date_key") == col("d.date_key"), "left")
    
    # Join Supplier
    .join(dim_supplier.alias("sup"), 
          col("stg.wwi_supplier_id") == col("sup.wwi_supplier_id"), "left")
    
    # Join Stock Item
    .join(dim_stock.alias("s"), 
          col("stg.wwi_stock_item_id") == col("s.wwi_stock_item_id"), "left")
    
    .select(
        col("stg.po_line_business_key"),
        
        # Surrogate Keys with -1 fallback
        coalesce(col("d.date_key"), lit(-1)).cast("int").alias("date_key"),
        coalesce(col("sup.supplier_key"), lit(-1)).cast("bigint").alias("supplier_key"),
        coalesce(col("s.stock_item_key"), lit(-1)).cast("bigint").alias("stock_item_key"),
        
        # Business Keys
        col("stg.wwi_purchase_order_id").cast("bigint"),
        col("stg.wwi_supplier_id").cast("bigint"),
        col("stg.wwi_stock_item_id").cast("bigint"),
        
        # Measures
        col("stg.ordered_outers").cast("int"),
        col("stg.ordered_quantity").cast("int"),
        col("stg.received_outers").cast("int"),
        col("stg.package").cast("string"),
        col("stg.is_order_finalized").cast("string"),
        
        # Audit
        current_timestamp().alias("created_timestamp"),
        col("stg.last_updated_timestamp")
    )
)


# Task 25.5: Generate Surrogate Keys for New Records



# Task 1.6: Generate purchase_key
target_exists = spark.catalog.tableExists(TARGET_FACT)

if target_exists:
    max_key = spark.table(TARGET_FACT).select(max("purchase_key")).collect()[0][0]
    max_key = max_key if max_key is not None else 0
else:
    max_key = 0

df_purchase_final = (df_purchase_with_keys
    .withColumn("purchase_key", monotonically_increasing_id() + max_key + 1)
    .select(
        col("purchase_key").cast("bigint"),
        "po_line_business_key",
        "date_key", "supplier_key", "stock_item_key",
        "wwi_purchase_order_id", "wwi_supplier_id", "wwi_stock_item_id",
        "ordered_outers", "ordered_quantity", "received_outers",
        "package", "is_order_finalized",
        "created_timestamp", "last_updated_timestamp"
    )
)

print(f"✓ Generated surrogate keys starting from {max_key + 1}")

# Deduplicate on business key to prevent MERGE conflicts
df_purchase_final = df_purchase_final.dropDuplicates(["po_line_business_key"])
print(f"✓ Deduplicated to {df_purchase_final.count()} unique PO lines")

# COMMAND ----------

# Task 1.7: Perform Delta MERGE
if target_exists:
    deltaTable = DeltaTable.forName(spark, TARGET_FACT)
    
    deltaTable.alias("target").merge(
        df_purchase_final.alias("source"),
        "target.po_line_business_key = source.po_line_business_key"
    ).whenMatchedUpdate(set = {
        "date_key": "source.date_key",
        "supplier_key": "source.supplier_key",
        "stock_item_key": "source.stock_item_key",
        "ordered_outers": "source.ordered_outers",
        "ordered_quantity": "source.ordered_quantity",
        "received_outers": "source.received_outers",
        "package": "source.package",
        "is_order_finalized": "source.is_order_finalized",
        "last_updated_timestamp": "source.last_updated_timestamp"
    }).whenNotMatchedInsertAll().execute()
    
    print("✓ MERGE completed")
else:
    df_purchase_final.write.format("delta").mode("overwrite").saveAsTable(TARGET_FACT)
    print("✓ Initial load completed")


# Task 25.7: Validation


# Task 1.8: Row Count Validation
source_count = df_purchase_final.count()
target_count = spark.table(TARGET_FACT).count()

print("=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)
print(f"Source Records Processed: {source_count}")
print(f"Target Fact Table Records: {target_count}")
print(f"Records with Missing Dims (using -1): {spark.table(TARGET_FACT).filter('supplier_key = -1 OR stock_item_key = -1').count()}")
print("=" * 60)
print(" SUCCESS: Fact Purchase table loaded with MERGE logic")