# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Widget Setup
dbutils.widgets.text("business_month", "July 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

if not BUSINESS_MONTH:
    dbutils.notebook.exit("ERROR: business_month is mandatory")

print(f"Processing Gold Fact Order for: {BUSINESS_MONTH}")

# Configurations
SOURCE_STAGING = "wwi.silver.order_staging"
TARGET_FACT = "wwi.gold.fact_order"

# Task 1.2: Load Silver Source (Filter by business_month)
df_order_staging = spark.table(SOURCE_STAGING).filter(f"business_month = '{BUSINESS_MONTH}'")

print(f"✓ Loaded {df_order_staging.count()} records from Silver for {BUSINESS_MONTH}")


# Task 24.2: Define Business Key and Aggregate at Order-Line Grain

# Task 1.3: Create Business Key
# Task 1.4: Aggregate at Order-Line Level
df_order_aggregated = (df_order_staging
    .withColumn("order_line_business_key", 
                concat_ws("-", col("wwi_order_id"), col("wwi_order_line_id")))
    .groupBy("order_line_business_key")
    .agg(
        # Identifiers (use first since they should be same within group)
        first("wwi_order_id").alias("wwi_order_id"),
        first("wwi_order_line_id").alias("wwi_order_line_id"),
        first("wwi_customer_id").alias("wwi_customer_id"),
        first("wwi_city_id").alias("wwi_city_id"),
        first("wwi_stock_item_id").alias("wwi_stock_item_id"),
        first("wwi_salesperson_person_id").alias("wwi_salesperson_person_id"),
        first("wwi_picker_person_id").alias("wwi_picker_person_id"),
        first("order_date").alias("order_date"),
        first("picking_completed_when").alias("picking_completed_when"),
        
        # Measures (aggregate)
        sum("quantity").alias("quantity"),
        sum("total_excluding_tax").alias("total_excluding_tax"),
        sum("tax_amount").alias("tax_amount"),
        sum("total_including_tax").alias("total_including_tax"),
        
        # Audit (latest timestamp)
        max("last_updated_timestamp").alias("last_updated_timestamp")
    )
)

print(f"✓ Aggregated to {df_order_aggregated.count()} unique order lines")


# Task 24.3: Load Gold Dimensions (Current Records Only)

# Task 1.4: Load Dimensions
dim_date = spark.table("wwi.gold.dim_date")
dim_customer = spark.table("wwi.gold.dim_customer").filter("is_current = 1")
dim_employee = spark.table("wwi.gold.dim_employee").filter("is_current = 1")
dim_stock = spark.table("wwi.gold.dim_stock_item").filter("is_current = 1")
dim_city = spark.table("wwi.gold.dim_city").filter("is_current = 1")


# COMMAND ----------

# Task 1.5 & 1.7: Join Dimensions and Handle Missing with -1
df_order_with_keys = (df_order_aggregated.alias("stg")
    # Join Date (Order Date)
    .join(dim_date.alias("od"), 
          col("stg.order_date").cast("date") == col("od.date_value"), "left")
    
    # Join Date (Picked Date)
    .join(dim_date.alias("pd"), 
          col("stg.picking_completed_when").cast("date") == col("pd.date_value"), "left")
    
    # Join Customer
    .join(dim_customer.alias("c"), 
          col("stg.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    
    # Join Salesperson
    .join(dim_employee.alias("se"), 
          col("stg.wwi_salesperson_person_id") == col("se.wwi_employee_id"), "left")
    
    # Join Picker
    .join(dim_employee.alias("pe"), 
          col("stg.wwi_picker_person_id") == col("pe.wwi_employee_id"), "left")
    
    # Join Stock Item
    .join(dim_stock.alias("s"), 
          col("stg.wwi_stock_item_id") == col("s.wwi_stock_item_id"), "left")
    
    # Join City
    .join(dim_city.alias("ct"), 
          col("stg.wwi_city_id") == col("ct.wwi_city_id"), "left")
    
    .select(
        col("stg.order_line_business_key"),
        
        # Surrogate Keys with -1 fallback
        coalesce(col("od.date_key"), lit(-1)).cast("int").alias("order_date_key"),
        coalesce(col("pd.date_key"), lit(-1)).cast("int").alias("picked_date_key"),
        coalesce(col("c.customer_key"), lit(-1)).cast("bigint").alias("customer_key"),
        coalesce(col("se.employee_key"), lit(-1)).cast("bigint").alias("salesperson_key"),
        coalesce(col("pe.employee_key"), lit(-1)).cast("bigint").alias("picker_key"),
        coalesce(col("s.stock_item_key"), lit(-1)).cast("bigint").alias("stock_item_key"),
        coalesce(col("ct.city_key"), lit(-1)).cast("bigint").alias("city_key"),
        
        # Business Keys
        col("stg.wwi_order_id").cast("bigint"),
        col("stg.wwi_order_line_id").cast("bigint"),
        col("stg.wwi_customer_id").cast("bigint"),
        col("stg.wwi_stock_item_id").cast("bigint"),
        
        # Measures
        col("stg.quantity").cast("int"),
        col("stg.total_excluding_tax").cast("decimal(18,2)"),
        col("stg.tax_amount").cast("decimal(18,2)"),
        col("stg.total_including_tax").cast("decimal(18,2)"),
        
        # Audit
        current_timestamp().alias("created_timestamp"),
        col("stg.last_updated_timestamp")
    )
)


# Task 24.5: Generate Surrogate Keys for New Records

# Task 1.6: Generate order_key
# Check if target exists
target_exists = spark.catalog.tableExists(TARGET_FACT)

if target_exists:
    max_key = spark.table(TARGET_FACT).select(max("order_key")).collect()[0][0]
    max_key = max_key if max_key is not None else 0
else:
    max_key = 0

df_order_final = (df_order_with_keys
    .withColumn("order_key", monotonically_increasing_id() + max_key + 1)
    .select(
        col("order_key").cast("bigint"),
        "order_line_business_key",
        "order_date_key", "picked_date_key",
        "customer_key", "salesperson_key", "picker_key",
        "stock_item_key", "city_key",
        "wwi_order_id", "wwi_order_line_id",
        "wwi_customer_id", "wwi_stock_item_id",
        "quantity", "total_excluding_tax", "tax_amount", "total_including_tax",
        "created_timestamp", "last_updated_timestamp"
    )
)

print(f"✓ Generated surrogate keys starting from {max_key + 1}")

# Deduplicate on business key to prevent MERGE conflicts
df_order_final = df_order_final.dropDuplicates(["order_line_business_key"])
print(f"✓ Deduplicated to {df_order_final.count()} unique order lines")

# COMMAND ----------

# Task 1.7: Perform Delta MERGE
if target_exists:
    # Incremental MERGE
    deltaTable = DeltaTable.forName(spark, TARGET_FACT)
    
    deltaTable.alias("target").merge(
        df_order_final.alias("source"),
        "target.order_line_business_key = source.order_line_business_key"
    ).whenMatchedUpdate(set = {
        "order_date_key": "source.order_date_key",
        "picked_date_key": "source.picked_date_key",
        "customer_key": "source.customer_key",
        "salesperson_key": "source.salesperson_key",
        "picker_key": "source.picker_key",
        "stock_item_key": "source.stock_item_key",
        "city_key": "source.city_key",
        "quantity": "source.quantity",
        "total_excluding_tax": "source.total_excluding_tax",
        "tax_amount": "source.tax_amount",
        "total_including_tax": "source.total_including_tax",
        "last_updated_timestamp": "source.last_updated_timestamp"
    }).whenNotMatchedInsertAll().execute()
    
    print("✓ MERGE completed (updated existing + inserted new)")
else:
    # Initial Load
    df_order_final.write.format("delta").mode("overwrite").saveAsTable(TARGET_FACT)
    print("✓ Initial load completed")


# Task 24.7: Validation

# Task 1.8: Row Count Validation
source_count = df_order_final.count()
target_count = spark.table(TARGET_FACT).count()

print("=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)
print(f"Source Records Processed: {source_count}")
print(f"Target Fact Table Records: {target_count}")
print(f"Records with Missing Dims (using -1): {spark.table(TARGET_FACT).filter('customer_key = -1 OR stock_item_key = -1').count()}")
print("=" * 60)
print(" SUCCESS: Fact Order table loaded with MERGE logic")