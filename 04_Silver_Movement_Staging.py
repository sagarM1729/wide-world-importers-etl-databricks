# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 4.2 - 4.4: Setup & Audit Integration

# COMMAND ----------

# Task 4.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 4.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging aborted.")

# Task 4.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 4.5 - 4.7: Transformation and Professional DQ

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Source
# =============================================================================
movements_raw = spark.table("wwi.bronze.warehouse_stockitemtransactions").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE
# =============================================================================
movement_standardized = movements_raw.select(
    col("StockItemTransactionID").cast("bigint").alias("wwi_stock_item_transaction_id"),
    col("StockItemID").cast("bigint").alias("wwi_stock_item_id"),
    col("TransactionTypeID").cast("bigint").alias("wwi_transaction_type_id"),
    col("CustomerID").cast("bigint").alias("wwi_customer_id"),
    col("InvoiceID").cast("bigint").alias("wwi_invoice_id"),
    col("SupplierID").cast("bigint").alias("wwi_supplier_id"),
    col("PurchaseOrderID").cast("bigint").alias("wwi_purchase_order_id"),
    regexp_replace(substring(col("LastEditedWhen"), 1, 10), "-", "").cast("int").alias("date_key"),
    floor(col("Quantity").cast("decimal(18,3)")).cast("int").alias("quantity"),  # Handle decimal strings
    to_timestamp(col("LastEditedWhen"), "dd-MM-yyyy HH:mm:ss").alias("last_modified_when")
)

print("✓ Standardized movement data")

# =============================================================================
# STEP 2.5: DISPLAY SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample movement data after standardization:")
movement_standardized.select(
    "wwi_stock_item_transaction_id", "wwi_stock_item_id", "wwi_transaction_type_id", 
    "quantity", "date_key"
).show(5, truncate=False)

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
log_dq_result(movement_standardized, "movement_staging", "wwi_stock_item_transaction_id", "Completeness", 
              "Transaction ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_stock_item_transaction_id").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(movement_standardized, "movement_staging", "quantity", "Validity", 
              "Quantity Must Not Be Zero", "Standard", "NonZero", "Medium", 
              (col("quantity").isNotNull()) & (col("quantity") != 0), PIPELINE_RUN_ID)

log_dq_result(movement_standardized, "movement_staging", "date_key", "Validity", 
              "Date Key Extracted Successfully", "Critical", "NotNull", "High", 
              col("date_key").isNotNull(), PIPELINE_RUN_ID)

print("✓ DQ checks logged")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS
# =============================================================================
movement_clean = movement_standardized.filter(
    (col("wwi_stock_item_transaction_id").isNotNull()) &
    (col("quantity").isNotNull()) & (col("quantity") != 0) &
    (col("date_key").isNotNull())
)

bad_count = movement_standardized.count() - movement_clean.count()
print(f"✓ Filtered bad records: {bad_count} rows removed")

# =============================================================================
# STEP 5: ADD AUDIT METADATA
# =============================================================================
movement_staging = movement_clean.select(
    col("wwi_stock_item_transaction_id"),
    col("wwi_stock_item_id"),
    col("wwi_transaction_type_id"),
    col("wwi_customer_id"),
    col("wwi_invoice_id"),
    col("wwi_supplier_id"),
    col("wwi_purchase_order_id"),
    col("date_key"),
    col("quantity"),
    col("last_modified_when"),
    lit(BUSINESS_MONTH).alias("business_month"),
    current_timestamp().alias("created_timestamp"),
    current_timestamp().alias("last_updated_timestamp"),
    lit(PIPELINE_RUN_ID).alias("pipeline_run_id")
)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Data Completeness
total_raw = spark.table("wwi.bronze.warehouse_stockitemtransactions").filter(col("business_month") == BUSINESS_MONTH).count()
total_clean = movement_clean.count()
total_filtered = total_raw - total_clean

print("Data Quality Summary:")
print(f"   - Total Raw Records: {total_raw}")
print(f"   - Clean Records: {total_clean}")
print(f"   - Filtered Out (Bad Data): {total_filtered}")
print(f"   - Data Quality Rate: {(total_clean/total_raw*100):.2f}%")

# Check 2: Count Stability
pre_transform_count = movement_clean.count()
post_transform_count = movement_staging.count()
row_difference = post_transform_count - pre_transform_count

print("Post-Transform Count Stability Check:")
print(f"   - Records Before Transform: {pre_transform_count}")
print(f"   - Records After Transform: {post_transform_count}")
print(f"   - Row Difference: {row_difference}")

if row_difference != 0:
    print(f"   - WARNING: Transform changed row count by {row_difference}")
else:
    print("   - PASS: No row loss or multiplication")

# Check 3: Schema Validation
expected_columns = [
    "wwi_stock_item_transaction_id", "wwi_stock_item_id", "wwi_customer_id",
    "wwi_invoice_id", "wwi_supplier_id", "wwi_purchase_order_id",
    "transaction_type_id", "transaction_occurred_when", "quantity",
    "business_month", "last_edited_when", "created_timestamp",
    "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = movement_staging.columns
missing_cols = set(expected_columns) - set(actual_columns)
extra_cols = set(actual_columns) - set(expected_columns)

print("Post-Transform Schema Validation:")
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
movement_staging = movement_staging.dropDuplicates(["wwi_stock_item_transaction_id"])

# Create temp view for MERGE source
movement_staging.createOrReplaceTempView("movement_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.movement_staging (
        wwi_stock_item_transaction_id BIGINT,
        wwi_stock_item_id BIGINT,
        wwi_transaction_type_id BIGINT,
        wwi_customer_id BIGINT,
        wwi_invoice_id BIGINT,
        wwi_supplier_id BIGINT,
        wwi_purchase_order_id BIGINT,
        date_key INT,
        quantity INT,
        last_modified_when TIMESTAMP,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.movement_staging AS target
    USING movement_staging_temp AS source
    ON target.wwi_stock_item_transaction_id = source.wwi_stock_item_transaction_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.movement_staging").count()
print(f" SUCCESS: wwi.silver.movement_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_stock_item_transaction_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")