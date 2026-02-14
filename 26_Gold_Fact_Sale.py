# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Widget Setup
dbutils.widgets.text("business_month", "July 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

if not BUSINESS_MONTH:
    dbutils.notebook.exit("ERROR: business_month is mandatory")

print(f"Processing Gold Fact Sale for: {BUSINESS_MONTH}")

# Configurations
SOURCE_STAGING = "wwi.silver.sale_staging"
TARGET_FACT = "wwi.gold.fact_sale"

# Task 1.2: Load Silver Source (Filter by business_month)
df_sale_staging = spark.table(SOURCE_STAGING).filter(f"business_month = '{BUSINESS_MONTH}'")

print(f"✓ Loaded {df_sale_staging.count()} records from Silver for {BUSINESS_MONTH}")

# Task 26.2: Define Business Key and Aggregate at Invoice-Line Grain


# Task 1.3: Create Business Key
# Task 1.4: Aggregate at Invoice-Line Level
df_sale_aggregated = (df_sale_staging
    .withColumn("invoice_line_business_key", 
                concat_ws("-", col("wwi_invoice_id"), col("wwi_invoice_line_id")))
    .groupBy("invoice_line_business_key")
    .agg(
        # Identifiers
        first("wwi_invoice_id").alias("wwi_invoice_id"),
        first("wwi_invoice_line_id").alias("wwi_invoice_line_id"),
        first("wwi_city_id").alias("wwi_city_id"),
        first("wwi_customer_id").alias("wwi_customer_id"),
        first("wwi_bill_to_customer_id").alias("wwi_bill_to_customer_id"),
        first("wwi_stock_item_id").alias("wwi_stock_item_id"),
        first("wwi_salesperson_person_id").alias("wwi_salesperson_person_id"),
        first("invoice_date").alias("invoice_date"),
        first("delivery_date").alias("delivery_date"),
        first("description").alias("description"),
        first("package").alias("package"),
        
        # Measures (aggregate)
        sum("quantity").alias("quantity"),
        sum("total_excluding_tax").alias("total_excluding_tax"),
        sum("tax_amount").alias("tax_amount"),
        sum("profit").alias("profit"),
        sum("total_including_tax").alias("total_including_tax"),
        sum("total_dry_items").alias("total_dry_items"),
        sum("total_chiller_items").alias("total_chiller_items"),
        
        # Pricing (use first for unit price and tax rate)
        first("unit_price").alias("unit_price"),
        first("tax_rate").alias("tax_rate"),
        
        # Audit
        max("last_updated_timestamp").alias("last_updated_timestamp")
    )
)

print(f"✓ Aggregated to {df_sale_aggregated.count()} unique invoice lines")


# Task 26.3: Load Gold Dimensions (Current Records Only)

# Task 1.4: Load Dimensions
dim_date = spark.table("wwi.gold.dim_date")
dim_city = spark.table("wwi.gold.dim_city").filter("is_current = 1")
dim_customer = spark.table("wwi.gold.dim_customer").filter("is_current = 1")
dim_stock = spark.table("wwi.gold.dim_stock_item").filter("is_current = 1")
dim_employee = spark.table("wwi.gold.dim_employee").filter("is_current = 1")

# COMMAND ----------

# Task 1.5 & 1.7: Join Dimensions and Handle Missing with -1
df_sale_with_keys = (df_sale_aggregated.alias("stg")
    # Join Invoice Date
    .join(dim_date.alias("inv_d"), 
          col("stg.invoice_date").cast("date") == col("inv_d.date_value"), "left")
    
    # Join Delivery Date
    .join(dim_date.alias("del_d"), 
          col("stg.delivery_date").cast("date") == col("del_d.date_value"), "left")
    
    # Join City
    .join(dim_city.alias("ct"), 
          col("stg.wwi_city_id") == col("ct.wwi_city_id"), "left")
    
    # Join Customer
    .join(dim_customer.alias("c"), 
          col("stg.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    
    # Join Bill To Customer
    .join(dim_customer.alias("btc"), 
          col("stg.wwi_bill_to_customer_id") == col("btc.wwi_customer_id"), "left")
    
    # Join Stock Item
    .join(dim_stock.alias("s"), 
          col("stg.wwi_stock_item_id") == col("s.wwi_stock_item_id"), "left")
    
    # Join Salesperson
    .join(dim_employee.alias("sp"), 
          col("stg.wwi_salesperson_person_id") == col("sp.wwi_employee_id"), "left")
    
    .select(
        col("stg.invoice_line_business_key"),
        
        # Surrogate Keys with -1 fallback
        coalesce(col("ct.city_key"), lit(-1)).cast("bigint").alias("city_key"),
        coalesce(col("c.customer_key"), lit(-1)).cast("bigint").alias("customer_key"),
        coalesce(col("btc.customer_key"), lit(-1)).cast("bigint").alias("bill_to_customer_key"),
        coalesce(col("s.stock_item_key"), lit(-1)).cast("bigint").alias("stock_item_key"),
        coalesce(col("inv_d.date_key"), lit(-1)).cast("int").alias("invoice_date_key"),
        coalesce(col("del_d.date_key"), lit(-1)).cast("int").alias("delivery_date_key"),
        coalesce(col("sp.employee_key"), lit(-1)).cast("bigint").alias("salesperson_key"),
        
        # Business Keys
        col("stg.wwi_invoice_id").cast("bigint"),
        
        # Descriptive
        col("stg.description").cast("string"),
        col("stg.package").cast("string"),
        
        # Measures
        col("stg.quantity").cast("int"),
        col("stg.unit_price").cast("decimal(18,2)"),
        col("stg.tax_rate").cast("decimal(18,3)"),
        col("stg.total_excluding_tax").cast("decimal(18,2)"),
        col("stg.tax_amount").cast("decimal(18,2)"),
        col("stg.profit").cast("decimal(18,2)"),
        col("stg.total_including_tax").cast("decimal(18,2)"),
        col("stg.total_dry_items").cast("int"),
        col("stg.total_chiller_items").cast("int"),
        
        # Audit
        current_timestamp().alias("created_timestamp"),
        col("stg.last_updated_timestamp")
    )
)


# Task 26.5: Generate Surrogate Keys for New Records

# Task 1.6: Generate sale_key
target_exists = spark.catalog.tableExists(TARGET_FACT)

if target_exists:
    max_key = spark.table(TARGET_FACT).select(max("sale_key")).collect()[0][0]
    max_key = max_key if max_key is not None else 0
else:
    max_key = 0

df_sale_final = (df_sale_with_keys
    .withColumn("sale_key", monotonically_increasing_id() + max_key + 1)
    .select(
        col("sale_key").cast("bigint"),
        "invoice_line_business_key",
        "city_key", "customer_key", "bill_to_customer_key",
        "stock_item_key", "invoice_date_key", "delivery_date_key", "salesperson_key",
        "wwi_invoice_id", "description", "package",
        "quantity", "unit_price", "tax_rate",
        "total_excluding_tax", "tax_amount", "profit", "total_including_tax",
        "total_dry_items", "total_chiller_items",
        "created_timestamp", "last_updated_timestamp"
    )
)

print(f"✓ Generated surrogate keys starting from {max_key + 1}")

# Deduplicate on business key to prevent MERGE conflicts
df_sale_final = df_sale_final.dropDuplicates(["invoice_line_business_key"])
print(f"✓ Deduplicated to {df_sale_final.count()} unique invoice lines")

# COMMAND ----------

# Task 1.7: Perform Delta MERGE
if target_exists:
    deltaTable = DeltaTable.forName(spark, TARGET_FACT)
    
    deltaTable.alias("target").merge(
        df_sale_final.alias("source"),
        "target.invoice_line_business_key = source.invoice_line_business_key"
    ).whenMatchedUpdate(set = {
        "city_key": "source.city_key",
        "customer_key": "source.customer_key",
        "bill_to_customer_key": "source.bill_to_customer_key",
        "stock_item_key": "source.stock_item_key",
        "invoice_date_key": "source.invoice_date_key",
        "delivery_date_key": "source.delivery_date_key",
        "salesperson_key": "source.salesperson_key",
        "quantity": "source.quantity",
        "unit_price": "source.unit_price",
        "tax_rate": "source.tax_rate",
        "total_excluding_tax": "source.total_excluding_tax",
        "tax_amount": "source.tax_amount",
        "profit": "source.profit",
        "total_including_tax": "source.total_including_tax",
        "total_dry_items": "source.total_dry_items",
        "total_chiller_items": "source.total_chiller_items",
        "last_updated_timestamp": "source.last_updated_timestamp"
    }).whenNotMatchedInsertAll().execute()
    
    print("✓ MERGE completed")
else:
    df_sale_final.write.format("delta").mode("overwrite").saveAsTable(TARGET_FACT)
    print("✓ Initial load completed")


# Task 26.7: Validation



# Task 1.8: Row Count Validation
source_count = df_sale_final.count()
target_count = spark.table(TARGET_FACT).count()

print("=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)
print(f"Source Records Processed: {source_count}")
print(f"Target Fact Table Records: {target_count}")
print(f"Records with Missing Dims (using -1): {spark.table(TARGET_FACT).filter('customer_key = -1 OR stock_item_key = -1').count()}")
print("=" * 60)
print(" SUCCESS: Fact Sale table loaded with MERGE logic")
