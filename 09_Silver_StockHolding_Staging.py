# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 9.2 - 9.4: Setup & Audit Integration

# COMMAND ----------

# Task 9.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 9.3: Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging aborted.")

# Task 9.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 9.5 - 9.7: Multi-Table Join & Integrity Checks

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Sources
# =============================================================================
holding_raw = spark.table("wwi.bronze.warehouse_stockitemholdings").filter(col("business_month") == BUSINESS_MONTH)
items_raw = spark.table("wwi.bronze.warehouse_stockitems").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE FIRST
# =============================================================================
stockholdings_standardized = holding_raw.select(
    col("StockItemID").cast("bigint").alias("wwi_stock_item_id"),
    floor(col("QuantityOnHand").cast("decimal(18,3)")).cast("int").alias("quantity_on_hand"),  # Handle decimal strings
    col("BinLocation").cast("string").alias("bin_location"),
    floor(col("LastStocktakeQuantity").cast("decimal(18,3)")).cast("int").alias("last_stocktake_quantity"),  # Handle decimal strings
    col("LastCostPrice").cast("decimal(18,2)").alias("last_cost_price"),
    floor(col("ReorderLevel").cast("decimal(18,3)")).cast("int").alias("reorder_level"),  # Handle decimal strings
    floor(col("TargetStockLevel").cast("decimal(18,3)")).cast("int").alias("target_stock_level"),  # Handle decimal strings
    coalesce(
        try_to_timestamp(regexp_replace(col("LastEditedWhen"), "T", " "), lit("yyyy-MM-dd HH:mm:ss")),
        try_to_timestamp(col("LastEditedWhen"), lit("dd-MM-yyyy HH:mm:ss")),
        try_to_timestamp(col("LastEditedWhen"), lit("dd-MM-yyyy HH:mm")),
        try_to_timestamp(col("LastEditedWhen"), lit("yyyy-MM-dd")),
        try_to_timestamp(col("LastEditedWhen"), lit("dd-MM-yyyy"))
    ).alias("last_modified_date")
)

items_standardized = items_raw.select(
    col("StockItemID").cast("bigint").alias("wwi_stock_item_id"),
    initcap(trim(col("StockItemName"))).alias("stock_item_name")
)

print("✓ Standardized all tables")

# =============================================================================
# STEP 2.5: REMOVE DUPLICATES FROM LOOKUPS (Task 1.8)
# =============================================================================
items_standardized = items_standardized.dropDuplicates(["wwi_stock_item_id"])

print("✓ Removed duplicates from lookup tables (items)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
log_dq_result(stockholdings_standardized, "stock_holding_staging", "wwi_stock_item_id", "Completeness", 
              "Stock Item ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_stock_item_id").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(stockholdings_standardized, "stock_holding_staging", "quantity_on_hand", "Validity", 
              "Quantity On Hand Non-Negative", "Standard", "RangeCheck", "Medium", 
              (col("quantity_on_hand").isNotNull()) & (col("quantity_on_hand") >= 0), PIPELINE_RUN_ID)

print("✓ DQ checks logged")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS
# =============================================================================
holding_clean = stockholdings_standardized.filter(
    (col("wwi_stock_item_id").isNotNull()) &
    (col("quantity_on_hand").isNotNull()) & (col("quantity_on_hand") >= 0)
)

bad_count = stockholdings_standardized.count() - holding_clean.count()
print(f"✓ Filtered bad records: {bad_count} rows removed")

# =============================================================================
# STEP 5: PERFORM JOINS ON CLEAN DATA ONLY
# =============================================================================
stock_holding_staging = (holding_clean.alias("h")
    .join(items_standardized.alias("si"), col("h.wwi_stock_item_id") == col("si.wwi_stock_item_id"), "left")
    .select(
        col("h.wwi_stock_item_id"),
        col("h.quantity_on_hand"),
        col("h.bin_location"),
        col("h.last_stocktake_quantity"),
        col("h.last_cost_price"),
        col("h.reorder_level"),
        col("h.target_stock_level"),
        coalesce(col("si.stock_item_name"), lit("Unknown")).alias("stock_item_name"),
        col("h.last_modified_date"),
        lit("WWI_WAREHOUSE").alias("source_system"),
        lit(BUSINESS_MONTH).alias("business_month"),
        current_timestamp().alias("created_timestamp"),
        current_timestamp().alias("last_updated_timestamp"),
        lit(PIPELINE_RUN_ID).alias("pipeline_run_id")
    )
)

print("✓ Joins completed on clean data only")

# =============================================================================
# STEP 5.1: DISPLAY JOINED SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample joined data (holdings + items):")
stock_holding_staging.select(
    "wwi_stock_item_id", "stock_item_name", "quantity_on_hand", 
    "bin_location", "reorder_level", "target_stock_level"
).show(5, truncate=False)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Orphan Detection
orphan_stock_item = (holding_clean.alias("h")
    .join(items_standardized.alias("si"), col("h.wwi_stock_item_id") == col("si.wwi_stock_item_id"), "left")
    .filter(col("si.wwi_stock_item_id").isNull())
    .count()
)

print("Post-Join Orphan Check:")
print(f"   - Stock Holdings with Missing Stock Item: {orphan_stock_item} records")

if orphan_stock_item > 0:
    log_dq_result(stock_holding_staging, "stock_holding_staging", "wwi_stock_item_id", "Referential Integrity",
                  "Post-Join Orphan Check - Stock Item", "Warning", "OrphanCheck", "High",
                  col("stock_item_name") != "Unknown", PIPELINE_RUN_ID)

# Check 2: Count Stability
pre_join_count = holding_clean.count()
post_join_count = stock_holding_staging.count()
row_difference = post_join_count - pre_join_count

print("Post-Join Count Stability Check:")
print(f"   - Holdings Before Join: {pre_join_count}")
print(f"   - Records After Join: {post_join_count}")
print(f"   - Row Difference: {row_difference}")

if row_difference > 0:
    print(f"   - WARNING: Join created {row_difference} additional rows")
elif row_difference < 0:
    print(f"   - WARNING: Join lost {-row_difference} rows")
else:
    print("   - PASS: No row multiplication or loss")

# Check 3: Schema Validation
# Check 3: Schema Validation
expected_columns = [
    "wwi_stock_item_id", "quantity_on_hand", "bin_location",
    "last_stocktake_quantity", "last_cost_price", "reorder_level",
    "target_stock_level", "stock_item_name", "last_modified_date",
    "source_system", "business_month", "created_timestamp",
    "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = stock_holding_staging.columns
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
stock_holding_staging = stock_holding_staging.dropDuplicates(["wwi_stock_item_id"])

# Create temp view for MERGE source
stock_holding_staging.createOrReplaceTempView("stock_holding_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.stock_holding_staging (
        wwi_stock_item_id BIGINT,
        quantity_on_hand INT,
        bin_location STRING,
        last_stocktake_quantity INT,
        last_cost_price DECIMAL(18,2),
        reorder_level INT,
        target_stock_level INT,
        stock_item_name STRING,
        last_modified_date TIMESTAMP,
        source_system STRING,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.stock_holding_staging AS target
    USING stock_holding_staging_temp AS source
    ON target.wwi_stock_item_id = source.wwi_stock_item_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.stock_holding_staging").count()
print(f" SUCCESS: wwi.silver.stock_holding_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_stock_item_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")