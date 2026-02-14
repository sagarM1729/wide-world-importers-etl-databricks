# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 5.2 - 5.4: Setup & Audit Integration

# COMMAND ----------

# Task 5.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 5.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging aborted.")

# Task 5.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 5.5 - 5.7: Multi-Table Join & Standardization

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Sources (Filtered by Business Month)
# =============================================================================
orders_raw = spark.table("wwi.bronze.sales_orders").filter(col("business_month") == BUSINESS_MONTH)
orderlines_raw = spark.table("wwi.bronze.sales_orderlines").filter(col("business_month") == BUSINESS_MONTH)
cust_raw = spark.table("wwi.bronze.sales_customers").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE FIRST (In-Memory, Before Joins)
# =============================================================================
# Standardize orders
orders_standardized = orders_raw.select(
    col("OrderID").cast("bigint").alias("wwi_order_id"),
    col("CustomerID").cast("bigint").alias("wwi_customer_id"),
    col("SalespersonPersonID").cast("bigint").alias("wwi_salesperson_person_id"),
    col("PickedByPersonID").cast("bigint").alias("wwi_picker_person_id"),
    col("BackorderOrderID").cast("bigint").alias("backorder_order_id"),
    to_timestamp(col("OrderDate"), "dd-MM-yyyy HH:mm:ss").cast("date").alias("order_date"),
    to_timestamp(col("PickingCompletedWhen"), "dd-MM-yyyy HH:mm:ss").alias("picking_completed_when"),
    regexp_replace(substring(col("OrderDate"), 1, 10), "-", "").cast("int").alias("order_date_key"),
    regexp_replace(substring(col("PickingCompletedWhen"), 1, 10), "-", "").cast("int").alias("picked_date_key"),
    to_timestamp(col("LastEditedWhen"), "dd-MM-yyyy HH:mm:ss").alias("last_modified_when")
)

# Standardize orderlines
orderlines_standardized = orderlines_raw.select(
    col("OrderLineID").cast("bigint").alias("wwi_order_line_id"),
    col("OrderID").cast("bigint").alias("wwi_order_id"),
    col("StockItemID").cast("bigint").alias("wwi_stock_item_id"),
    floor(col("Quantity").cast("decimal(18,3)")).cast("int").alias("quantity"),  # Handle decimal strings
    col("UnitPrice").cast("decimal(18,2)").alias("unit_price"),
    col("TaxRate").cast("double").alias("tax_rate")
)

# Standardize customers (to get city reference)
cust_standardized = cust_raw.select(
    col("CustomerID").cast("bigint").alias("wwi_customer_id"),
    col("DeliveryCityID").cast("bigint").alias("wwi_city_id")
)

print("✓ Standardized all tables (cast types, parsed dates)")

# =============================================================================
# STEP 2.5: REMOVE DUPLICATES FROM LOOKUPS (Task 1.8)
# =============================================================================
cust_standardized = cust_standardized.dropDuplicates(["wwi_customer_id"])

print("✓ Removed duplicates from lookup tables (customers)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA (Before Joins)
# =============================================================================
# DQ Check 1: Order ID Not Null
log_dq_result(orders_standardized, "order_staging", "wwi_order_id", "Completeness", 
              "Order ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_order_id").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 2: Order Date Key Valid
log_dq_result(orders_standardized, "order_staging", "order_date_key", "Validity", 
              "Order Date Key Valid Format", "Critical", "NotNull", "High", 
              col("order_date_key").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 3: OrderLine ID Not Null
log_dq_result(orderlines_standardized, "order_staging", "wwi_order_line_id", "Completeness", 
              "OrderLine ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_order_line_id").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 4: Quantity Positive
log_dq_result(orderlines_standardized, "order_staging", "quantity", "Validity", 
              "Quantity Must Be Positive", "Critical", "Range", "High", 
              (col("quantity").isNotNull()) & (col("quantity") > 0), PIPELINE_RUN_ID)

# DQ Check 5: Unit Price Non-Negative
log_dq_result(orderlines_standardized, "order_staging", "unit_price", "Validity", 
              "Unit Price Non-Negative", "Critical", "Range", "High", 
              (col("unit_price").isNotNull()) & (col("unit_price") >= 0), PIPELINE_RUN_ID)

print("✓ DQ checks logged (metadata only, no bad data stored)")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS (In-Memory Only)
# =============================================================================
# Filter orders
orders_clean = orders_standardized.filter(
    (col("wwi_order_id").isNotNull()) &
    (col("order_date_key").isNotNull())
)

# Filter orderlines
orderlines_clean = orderlines_standardized.filter(
    (col("wwi_order_line_id").isNotNull()) &
    (col("quantity").isNotNull()) & (col("quantity") > 0) &
    (col("unit_price").isNotNull()) & (col("unit_price") >= 0)
)

bad_orders = orders_standardized.count() - orders_clean.count()
bad_lines = orderlines_standardized.count() - orderlines_clean.count()
print(f"✓ Filtered bad orders: {bad_orders} rows removed")
print(f"✓ Filtered bad orderlines: {bad_lines} rows removed")
print(f"✓ Clean records ready for joins")

# =============================================================================
# STEP 5: PERFORM JOINS ON CLEAN DATA ONLY
# =============================================================================
order_staging = (orders_clean.alias("o")
    .join(orderlines_clean.alias("ol"), col("o.wwi_order_id") == col("ol.wwi_order_id"), "inner")
    .join(cust_standardized.alias("c"), col("o.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    .select(
        # Primary Keys
        col("o.wwi_order_id"),
        col("ol.wwi_order_line_id"),
        
        # Foreign Keys
        col("o.wwi_customer_id"),
        col("o.wwi_salesperson_person_id"),
        col("o.wwi_picker_person_id"),
        col("ol.wwi_stock_item_id"),
        col("o.backorder_order_id"),
        col("c.wwi_city_id"),
        
        # Dates
        col("o.order_date"),
        col("o.picking_completed_when"),
        col("o.order_date_key"),
        col("o.picked_date_key"),
        
        # Financial Calculations
        col("ol.quantity"),
        col("ol.unit_price"),
        (col("ol.quantity") * col("ol.unit_price")).cast("decimal(18,2)").alias("total_excluding_tax"),
        ((col("ol.quantity") * col("ol.unit_price")) * (col("ol.tax_rate") / 100)).cast("double").alias("tax_amount"),
        ((col("ol.quantity") * col("ol.unit_price")) * (1 + (col("ol.tax_rate") / 100))).cast("double").alias("total_including_tax"),
        
        # Audit Columns
        lit(BUSINESS_MONTH).alias("business_month"),
        col("o.last_modified_when"),
        current_timestamp().alias("created_timestamp"),
        current_timestamp().alias("last_updated_timestamp"),
        lit(PIPELINE_RUN_ID).alias("pipeline_run_id")
    )
)

print("✓ Joins completed on clean data only")

# =============================================================================
# STEP 5.1: DISPLAY JOINED SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample joined data (orders + orderlines + customers):")
order_staging.select(
    "wwi_order_id", "wwi_order_line_id", "wwi_customer_id", 
    "wwi_stock_item_id", "quantity", "unit_price", "total_including_tax"
).show(5, truncate=False)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Orphan Detection (Referential Integrity)
# Purpose: Identify orders that didn't match to customers AND orderlines without parent orders
orphan_customer = (orders_clean.alias("o")
    .join(cust_standardized.alias("c"), col("o.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    .filter(col("c.wwi_customer_id").isNull())
    .count()
)

# Check for orphaned order lines (lines without parent orders)
orphan_orderlines = (orderlines_clean.alias("ol")
    .join(orders_clean.alias("o"), col("ol.wwi_order_id") == col("o.wwi_order_id"), "left")
    .filter(col("o.wwi_order_id").isNull())
    .count()
)

print("Post-Join Orphan Check:")
print(f"   - Orders with Missing Customer: {orphan_customer} records")
print(f"   - Order Lines with Missing Parent Order: {orphan_orderlines} records")
print(f"   - Note: Orphaned order lines are dropped by INNER JOIN (expected behavior)")

if orphan_customer > 0:
    log_dq_result(order_staging, "order_staging", "wwi_customer_id", "Referential Integrity",
                  "Post-Join Orphan Check - Customer", "Warning", "OrphanCheck", "Medium",
                  col("wwi_customer_id").isNotNull(), PIPELINE_RUN_ID)

if orphan_orderlines > 0:
    log_dq_result(order_staging, "order_staging", "wwi_order_id", "Referential Integrity",
                  "Post-Join Orphan Check - Order Lines", "Warning", "OrphanCheck", "High",
                  col("wwi_order_id").isNotNull(), PIPELINE_RUN_ID)

# Check 2: Count Stability (Fan-Out Detection)
# Purpose: Ensure join didn't multiply rows
pre_join_count = orderlines_clean.count()
post_join_count = order_staging.count()
row_difference = post_join_count - pre_join_count

print("Post-Join Count Stability Check:")
print(f"   - Order Lines Before Join: {pre_join_count}")
print(f"   - Records After Join: {post_join_count}")
print(f"   - Row Difference: {row_difference}")

if row_difference > 0:
    print(f"   - WARNING: Join created {row_difference} additional rows (fan-out detected)")
elif row_difference < 0:
    print(f"   - WARNING: Join lost {-row_difference} rows")
else:
    print("   - PASS: No row multiplication or loss")

# Check 3: Schema Validation
# Purpose: Verify final columns match expected schema
expected_columns = [
    "wwi_order_id", "wwi_order_line_id", "wwi_customer_id",
    "wwi_salesperson_person_id", "wwi_picker_person_id",
    "wwi_stock_item_id", "backorder_order_id", "wwi_city_id",
    "order_date", "picking_completed_when", "order_date_key",
    "picked_date_key", "quantity", "unit_price",
    "total_excluding_tax", "tax_amount", "total_including_tax",
    "business_month", "last_modified_when", "created_timestamp",
    "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = order_staging.columns
missing_cols = set(expected_columns) - set(actual_columns)
extra_cols = set(actual_columns) - set(expected_columns)

print("Post-Join Schema Validation:")
print(f"   - Expected Columns: {len(expected_columns)}")
print(f"   - Actual Columns: {len(actual_columns)}")

if missing_cols:
    print(f"   - WARNING: Missing columns: {missing_cols}")
if extra_cols:
    print(f"   - WARNING: Extra columns: {extra_cols}")
if not missing_cols and not extra_cols:
    print("   - PASS: Schema matches expected structure")

# =============================================================================
# STEP 6: DELTA MERGE (SCD TYPE 1) INTO SILVER
# =============================================================================
# Deduplicate source data on business key to prevent MERGE conflicts
order_staging = order_staging.dropDuplicates(["wwi_order_line_id"])

# Create temp view for MERGE source
order_staging.createOrReplaceTempView("order_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.order_staging (
        wwi_order_id BIGINT,
        wwi_order_line_id BIGINT,
        wwi_customer_id BIGINT,
        wwi_salesperson_person_id BIGINT,
        wwi_picker_person_id BIGINT,
        wwi_stock_item_id BIGINT,
        backorder_order_id BIGINT,
        wwi_city_id BIGINT,
        order_date DATE,
        picking_completed_when TIMESTAMP,
        order_date_key INT,
        picked_date_key INT,
        quantity INT,
        unit_price DECIMAL(18,2),
        total_excluding_tax DECIMAL(18,2),
        tax_amount DOUBLE,
        total_including_tax DOUBLE,
        business_month STRING,
        last_modified_when TIMESTAMP,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.order_staging AS target
    USING order_staging_temp AS source
    ON target.wwi_order_line_id = source.wwi_order_line_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.order_staging").count()
print(f" SUCCESS: wwi.silver.order_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_order_line_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")