# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Widget Setup
dbutils.widgets.text("business_month", "July 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

if not BUSINESS_MONTH:
    dbutils.notebook.exit("ERROR: business_month is mandatory")

print(f"Processing Gold Fact Movement for: {BUSINESS_MONTH}")

# Configurations
SOURCE_STAGING = "wwi.silver.movement_staging"
TARGET_FACT = "wwi.gold.fact_movement"

# Task 1.2: Load Silver Source (Filter by business_month)
df_movement_staging = spark.table(SOURCE_STAGING).filter(f"business_month = '{BUSINESS_MONTH}'")

print(f"✓ Loaded {df_movement_staging.count()} records from Silver for {BUSINESS_MONTH}")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 23.2: Define Business Key and Aggregate at Transaction Grain

# COMMAND ----------

# Task 1.3: Create Business Key
# Task 1.4: Aggregate at Stock Item Transaction Level
df_movement_aggregated = (df_movement_staging
    .withColumn("movement_business_key", 
                concat_ws("-", col("wwi_stock_item_transaction_id"), col("date_key")))
    .groupBy("movement_business_key")
    .agg(
        # Identifiers
        first("wwi_stock_item_transaction_id").alias("wwi_stock_item_transaction_id"),
        first("wwi_invoice_id").alias("wwi_invoice_id"),
        first("wwi_purchase_order_id").alias("wwi_purchase_order_id"),
        first("date_key").alias("date_key"),
        first("wwi_stock_item_id").alias("wwi_stock_item_id"),
        first("wwi_customer_id").alias("wwi_customer_id"),
        first("wwi_supplier_id").alias("wwi_supplier_id"),
        first("wwi_transaction_type_id").alias("wwi_transaction_type_id"),
        
        # Measures (aggregate)
        sum("quantity").alias("quantity"),
        
        # Audit
        max("last_updated_timestamp").alias("last_updated_timestamp")
    )
)

print(f"✓ Aggregated to {df_movement_aggregated.count()} unique movement transactions")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 23.3: Load Gold Dimensions (Current Records Only)

# COMMAND ----------

# Task 1.4: Load Dimensions
dim_date = spark.table("wwi.gold.dim_date")
dim_stock = spark.table("wwi.gold.dim_stock_item").filter("is_current = 1")
dim_customer = spark.table("wwi.gold.dim_customer").filter("is_current = 1")
dim_supplier = spark.table("wwi.gold.dim_supplier").filter("is_current = 1")
dim_tx_type = spark.table("wwi.gold.dim_transaction_type").filter("is_current = 1")

# COMMAND ----------

# Task 1.5 & 1.7: Join Dimensions and Handle Missing with -1
df_movement_with_keys = (df_movement_aggregated.alias("stg")
    # Join Date
    .join(dim_date.alias("d"), 
          col("stg.date_key") == col("d.date_key"), "left")
    
    # Join Stock Item
    .join(dim_stock.alias("s"), 
          col("stg.wwi_stock_item_id") == col("s.wwi_stock_item_id"), "left")
    
    # Join Customer
    .join(dim_customer.alias("c"), 
          col("stg.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    
    # Join Supplier
    .join(dim_supplier.alias("sup"), 
          col("stg.wwi_supplier_id") == col("sup.wwi_supplier_id"), "left")
    
    # Join Transaction Type
    .join(dim_tx_type.alias("tt"), 
          col("stg.wwi_transaction_type_id") == col("tt.wwi_transaction_type_id"), "left")
    
    .select(
        col("stg.movement_business_key"),
        
        # Surrogate Keys with -1 fallback
        coalesce(col("d.date_key"), lit(-1)).cast("int").alias("date_key"),
        coalesce(col("s.stock_item_key"), lit(-1)).cast("bigint").alias("stock_item_key"),
        coalesce(col("c.customer_key"), lit(-1)).cast("bigint").alias("customer_key"),
        coalesce(col("sup.supplier_key"), lit(-1)).cast("bigint").alias("supplier_key"),
        coalesce(col("tt.transaction_type_key"), lit(-1)).cast("bigint").alias("transaction_type_key"),
        
        # Business Keys
        col("stg.wwi_stock_item_transaction_id").cast("bigint"),
        col("stg.wwi_invoice_id").cast("bigint"),
        col("stg.wwi_purchase_order_id").cast("bigint"),
        
        # Measures
        col("stg.quantity").cast("int"),
        
        # Audit
        current_timestamp().alias("created_timestamp"),
        col("stg.last_updated_timestamp")
    )
)


#  Task 23.5: Generate Surrogate Keys for New Records

# Task 1.6: Generate movement_key
target_exists = spark.catalog.tableExists(TARGET_FACT)

if target_exists:
    max_key = spark.table(TARGET_FACT).select(max("movement_key")).collect()[0][0]
    max_key = max_key if max_key is not None else 0
else:
    max_key = 0

df_movement_final = (df_movement_with_keys
    .withColumn("movement_key", monotonically_increasing_id() + max_key + 1)
    .select(
        col("movement_key").cast("bigint"),
        "movement_business_key",
        "date_key", "stock_item_key", "customer_key", "supplier_key", "transaction_type_key",
        "wwi_stock_item_transaction_id", "wwi_invoice_id", "wwi_purchase_order_id",
        "quantity",
        "created_timestamp", "last_updated_timestamp"
    )
)

print(f"✓ Generated surrogate keys starting from {max_key + 1}")

# Deduplicate on business key to prevent MERGE conflicts
df_movement_final = df_movement_final.dropDuplicates(["movement_business_key"])
print(f"✓ Deduplicated to {df_movement_final.count()} unique movements")

# COMMAND ----------

# DBTITLE 1,Task 2.2: Final Selection and Schema Alignment
# Task 1.7: Perform Delta MERGE
if target_exists:
    deltaTable = DeltaTable.forName(spark, TARGET_FACT)
    
    deltaTable.alias("target").merge(
        df_movement_final.alias("source"),
        "target.movement_business_key = source.movement_business_key"
    ).whenMatchedUpdate(set = {
        "date_key": "source.date_key",
        "stock_item_key": "source.stock_item_key",
        "customer_key": "source.customer_key",
        "supplier_key": "source.supplier_key",
        "transaction_type_key": "source.transaction_type_key",
        "quantity": "source.quantity",
        "last_updated_timestamp": "source.last_updated_timestamp"
    }).whenNotMatchedInsertAll().execute()
    
    print("✓ MERGE completed")
else:
    df_movement_final.write.format("delta").mode("overwrite").saveAsTable(TARGET_FACT)
    print("✓ Initial load completed")


# Task 23.7: Validation

# Task 1.8: Row Count Validation
source_count = df_movement_final.count()
target_count = spark.table(TARGET_FACT).count()

print("=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)
print(f"Source Records Processed: {source_count}")
print(f"Target Fact Table Records: {target_count}")
print(f"Records with Missing Dims (using -1): {spark.table(TARGET_FACT).filter('stock_item_key = -1 OR transaction_type_key = -1').count()}")
print("=" * 60)
print(" SUCCESS: Fact Movement table loaded with MERGE logic")