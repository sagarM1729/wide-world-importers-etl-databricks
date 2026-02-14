# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Widget Setup
dbutils.widgets.text("business_month", "July 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

if not BUSINESS_MONTH:
    dbutils.notebook.exit("ERROR: business_month is mandatory")

print(f"Processing Gold Fact Transaction for: {BUSINESS_MONTH}")

# Configurations
SOURCE_STAGING = "wwi.silver.transaction_staging"
TARGET_FACT = "wwi.gold.fact_transaction"

# Task 1.2: Load Silver Source (Filter by business_month)
df_transaction_staging = spark.table(SOURCE_STAGING).filter(f"business_month = '{BUSINESS_MONTH}'")

print(f"✓ Loaded {df_transaction_staging.count()} records from Silver for {BUSINESS_MONTH}")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 28.2: Define Business Key and Aggregate at Transaction Grain

# COMMAND ----------

# Task 1.3: Create Business Key
# Task 1.4: Aggregate at Transaction Level
df_transaction_aggregated = (df_transaction_staging
    .withColumn("transaction_business_key", 
                concat_ws("-", 
                         col("transaction_source"),
                         col("wwi_transaction_id").cast("string"),
                         col("transaction_date").cast("date").cast("string")))
    .groupBy("transaction_business_key")
    .agg(
        # Identifiers
        first("transaction_source").alias("transaction_source"),
        first("wwi_transaction_id").alias("wwi_transaction_id"),
        first("wwi_customer_id").alias("wwi_customer_id"),
        first("wwi_bill_to_customer_id").alias("wwi_bill_to_customer_id"),
        first("wwi_supplier_id").alias("wwi_supplier_id"),
        first("wwi_transaction_type_id").alias("wwi_transaction_type_id"),
        first("wwi_payment_method_id").alias("wwi_payment_method_id"),
        first("wwi_invoice_id").alias("wwi_invoice_id"),
        first("wwi_purchase_order_id").alias("wwi_purchase_order_id"),
        first("supplier_invoice_number").alias("supplier_invoice_number"),
        first("transaction_date").alias("transaction_date"),
        first("is_finalized").alias("is_finalized"),
        
        # Measures (aggregate)
        sum("total_excluding_tax").alias("total_excluding_tax"),
        sum("tax_amount").alias("tax_amount"),
        sum("total_including_tax").alias("total_including_tax"),
        sum("outstanding_balance").alias("outstanding_balance"),
        
        # Audit
        max("last_updated_timestamp").alias("last_updated_timestamp")
    )
    .dropDuplicates(["transaction_business_key"])  # Ensure unique keys for MERGE
)

print(f"✓ Aggregated to {df_transaction_aggregated.count()} unique transactions")

# Task 28.3: Load Gold Dimensions (Current Records Only)


# Task 1.4: Load Dimensions
dim_date = spark.table("wwi.gold.dim_date")
dim_customer = spark.table("wwi.gold.dim_customer").filter("is_current = 1")
dim_supplier = spark.table("wwi.gold.dim_supplier").filter("is_current = 1")
dim_transaction_type = spark.table("wwi.gold.dim_transaction_type").filter("is_current = 1")
dim_payment_method = spark.table("wwi.gold.dim_payment_method").filter("is_current = 1")


# COMMAND ----------

# Task 1.5 & 1.7: Join Dimensions and Handle Missing with -1
df_transaction_with_keys = (df_transaction_aggregated.alias("stg")
    # Join Date
    .join(dim_date.alias("d"), 
          col("stg.transaction_date").cast("date") == col("d.date_value"), "left")
    
    # Join Customer
    .join(dim_customer.alias("c"), 
          col("stg.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    
    # Join Bill To Customer
    .join(dim_customer.alias("btc"), 
          col("stg.wwi_bill_to_customer_id") == col("btc.wwi_customer_id"), "left")
    
    # Join Supplier
    .join(dim_supplier.alias("sup"), 
          col("stg.wwi_supplier_id") == col("sup.wwi_supplier_id"), "left")
    
    # Join Transaction Type
    .join(dim_transaction_type.alias("tt"), 
          col("stg.wwi_transaction_type_id") == col("tt.wwi_transaction_type_id"), "left")
    
    # Join Payment Method
    .join(dim_payment_method.alias("pm"), 
          col("stg.wwi_payment_method_id") == col("pm.wwi_payment_method_id"), "left")
    
    .select(
        col("stg.transaction_business_key"),
        
        # Surrogate Keys with -1 fallback
        coalesce(col("d.date_key"), lit(-1)).cast("int").alias("transaction_date_key"),
        coalesce(col("c.customer_key"), lit(-1)).cast("bigint").alias("customer_key"),
        coalesce(col("btc.customer_key"), lit(-1)).cast("bigint").alias("bill_to_customer_key"),
        coalesce(col("sup.supplier_key"), lit(-1)).cast("bigint").alias("supplier_key"),
        coalesce(col("tt.transaction_type_key"), lit(-1)).cast("bigint").alias("transaction_type_key"),
        coalesce(col("pm.payment_method_key"), lit(-1)).cast("bigint").alias("payment_method_key"),
        
        # Business Keys
        col("stg.wwi_transaction_id").cast("int"),
        col("stg.wwi_invoice_id").cast("double"),
        col("stg.wwi_purchase_order_id").cast("int"),
        col("stg.supplier_invoice_number").cast("string"),
        
        # Measures
        col("stg.total_excluding_tax").cast("decimal(18,2)"),
        col("stg.tax_amount").cast("decimal(18,2)"),
        col("stg.total_including_tax").cast("decimal(18,2)"),
        col("stg.outstanding_balance").cast("decimal(18,2)"),
        col("stg.is_finalized").cast("boolean"),
        
        # Audit
        current_timestamp().alias("created_timestamp"),
        col("stg.last_updated_timestamp")
    )
)



# Task 1.6: Generate transaction_key
target_exists = spark.catalog.tableExists(TARGET_FACT)

if target_exists:
    max_key = spark.table(TARGET_FACT).select(max("transaction_key")).collect()[0][0]
    max_key = max_key if max_key is not None else 0
else:
    max_key = 0

df_transaction_final = (df_transaction_with_keys
    .withColumn("transaction_key", monotonically_increasing_id() + max_key + 1)
    .select(
        col("transaction_key").cast("bigint"),
        "transaction_business_key",
        "transaction_date_key", "customer_key", "bill_to_customer_key",
        "supplier_key", "transaction_type_key", "payment_method_key",
        "wwi_transaction_id",
        "wwi_invoice_id", "wwi_purchase_order_id", "supplier_invoice_number",
        "total_excluding_tax", "tax_amount", "total_including_tax",
        "outstanding_balance", "is_finalized",
        "created_timestamp", "last_updated_timestamp"
    )
    .dropDuplicates(["transaction_business_key"])  # Ensure unique keys for MERGE
)

print(f"✓ Generated surrogate keys starting from {max_key + 1}")

# Deduplicate on business key to prevent MERGE conflicts (already has one at line 148, but ensure it's here)
df_transaction_final = df_transaction_final.dropDuplicates(["transaction_business_key"])
print(f"✓ Deduplicated to {df_transaction_final.count()} unique transactions")

# COMMAND ----------

# Task 1.7: Perform Delta MERGE
if target_exists:
    deltaTable = DeltaTable.forName(spark, TARGET_FACT)
    
    deltaTable.alias("target").merge(
        df_transaction_final.alias("source"),
        "target.transaction_business_key = source.transaction_business_key"
    ).whenMatchedUpdate(set = {
        "transaction_date_key": "source.transaction_date_key",
        "customer_key": "source.customer_key",
        "bill_to_customer_key": "source.bill_to_customer_key",
        "supplier_key": "source.supplier_key",
        "transaction_type_key": "source.transaction_type_key",
        "payment_method_key": "source.payment_method_key",
        "total_excluding_tax": "source.total_excluding_tax",
        "tax_amount": "source.tax_amount",
        "total_including_tax": "source.total_including_tax",
        "outstanding_balance": "source.outstanding_balance",
        "is_finalized": "source.is_finalized",
        "last_updated_timestamp": "source.last_updated_timestamp"
    }).whenNotMatchedInsertAll().execute()
    
    print("✓ MERGE completed")
else:
    df_transaction_final.write.format("delta").mode("overwrite").saveAsTable(TARGET_FACT)
    print("✓ Initial load completed")


# Task 28.7: Validation

# Task 1.8: Row Count Validation
source_count = df_transaction_final.count()
target_count = spark.table(TARGET_FACT).count()
fact_df = spark.table(TARGET_FACT)

print("=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)
print(f"Source Records Processed: {source_count}")
print(f"Target Fact Table Records: {target_count}")
print("-" * 60)
print("DIMENSION KEY MISSES (-1 Breakdown):")
print(f"  Date Key = -1:             {fact_df.filter('transaction_date_key = -1').count()} (should be 0)")
print(f"  Transaction Type = -1:     {fact_df.filter('transaction_type_key = -1').count()} (should be 0)")
print(f"  Customer Key = -1:         {fact_df.filter('customer_key = -1').count()} (OK - supplier transactions)")
print(f"  Supplier Key = -1:         {fact_df.filter('supplier_key = -1').count()} (OK - customer transactions)")
print(f"  Payment Method = -1:       {fact_df.filter('payment_method_key = -1').count()} (OK - source has NULLs)")
print("=" * 60)
print(" SUCCESS: Fact Transaction table loaded with MERGE logic")   