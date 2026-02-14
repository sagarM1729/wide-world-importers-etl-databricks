# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 7.2 - 7.4: Setup & Audit Integration

# COMMAND ----------

# Task 7.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 7.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging aborted.")

# Task 7.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 7.5 - 7.7: Multi-Table Join & Standardization

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Sources
# =============================================================================
po_raw = spark.table("wwi.bronze.purchasing_purchaseorders").filter(col("business_month") == BUSINESS_MONTH)
pol_raw = spark.table("wwi.bronze.purchasing_purchaseorderlines").filter(col("business_month") == BUSINESS_MONTH)
items_raw = spark.table("wwi.bronze.warehouse_stockitems").filter(col("business_month") == BUSINESS_MONTH)
packages_raw = spark.table("wwi.bronze.warehouse_packagetypes").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE FIRST
# =============================================================================
po_standardized = po_raw.select(
    col("PurchaseOrderID").cast("bigint").alias("wwi_purchase_order_id"),
    col("SupplierID").cast("bigint").alias("wwi_supplier_id"),
    col("IsOrderFinalized").cast("string").alias("is_order_finalized"),
    concat(
        substring(col("OrderDate"), 7, 4),
        substring(col("OrderDate"), 4, 2),
        substring(col("OrderDate"), 1, 2)
    ).cast("int").alias("date_key"),
    to_timestamp(col("LastEditedWhen"), "dd-MM-yyyy HH:mm:ss").alias("last_modified_date")
)

pol_standardized = pol_raw.select(
    col("PurchaseOrderID").cast("bigint").alias("wwi_purchase_order_id"),
    col("StockItemID").cast("bigint").alias("wwi_stock_item_id"),
    col("PackageTypeID").cast("bigint").alias("package_type_id"),
    floor(col("OrderedOuters").cast("decimal(18,3)")).cast("int").alias("ordered_outers"),  # Handle decimal strings
    floor(col("ReceivedOuters").cast("decimal(18,3)")).cast("int").alias("received_outers")  # Handle decimal strings
)

items_standardized = items_raw.select(
    col("StockItemID").cast("bigint").alias("wwi_stock_item_id")
)

packages_standardized = packages_raw.select(
    col("PackageTypeID").cast("bigint").alias("package_type_id"),
    col("PackageTypeName").cast("string").alias("package")
)

print("✓ Standardized all tables")

# =============================================================================
# STEP 2.5: REMOVE DUPLICATES FROM LOOKUPS (Task 1.8)
# =============================================================================
items_standardized = items_standardized.dropDuplicates(["wwi_stock_item_id"])
packages_standardized = packages_standardized.dropDuplicates(["package_type_id"])

print("✓ Removed duplicates from lookup tables (items, packages)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
log_dq_result(po_standardized, "purchase_staging", "wwi_purchase_order_id", "Completeness", 
              "Purchase Order ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_purchase_order_id").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(po_standardized, "purchase_staging", "date_key", "Validity", 
              "Date Key Extracted Successfully", "Critical", "NotNull", "High", 
              col("date_key").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(pol_standardized, "purchase_staging", "ordered_outers", "Validity", 
              "Ordered Outers Non-Negative", "Standard", "RangeCheck", "Medium", 
              (col("ordered_outers").isNotNull()) & (col("ordered_outers") >= 0), PIPELINE_RUN_ID)

print("✓ DQ checks logged")

# ================================================================================
# STEP 4: FILTER OUT BAD RECORDS
# =============================================================================
po_clean = po_standardized.filter(
    (col("wwi_purchase_order_id").isNotNull()) &
    (col("date_key").isNotNull())
)

pol_clean = pol_standardized.filter(
    (col("ordered_outers").isNotNull()) & (col("ordered_outers") >= 0)
)

bad_po = po_standardized.count() - po_clean.count()
bad_pol = pol_standardized.count() - pol_clean.count()
print(f"✓ Filtered bad PO: {bad_po}, bad PO Lines: {bad_pol}")

# =============================================================================
# STEP 5: PERFORM JOINS ON CLEAN DATA ONLY
# =============================================================================
purchase_staging = (po_clean.alias("po")
    .join(pol_clean.alias("pol"), col("po.wwi_purchase_order_id") == col("pol.wwi_purchase_order_id"), "inner")
    .join(items_standardized.alias("si"), col("pol.wwi_stock_item_id") == col("si.wwi_stock_item_id"), "left")
    .join(packages_standardized.alias("p"), col("pol.package_type_id") == col("p.package_type_id"), "left")
    .select(
        col("po.wwi_purchase_order_id"),
        col("po.wwi_supplier_id"),
        col("pol.wwi_stock_item_id"),
        col("pol.ordered_outers"),
        col("pol.ordered_outers").alias("ordered_quantity"),
        col("pol.received_outers"),
        coalesce(col("p.package"), lit("Unknown")).alias("package"),
        col("po.is_order_finalized"),
        col("po.date_key"),
        col("po.last_modified_date"),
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
print("Sample joined data (purchase orders + lines + items + packages):")
purchase_staging.select(
    "wwi_purchase_order_id", "wwi_supplier_id", "wwi_stock_item_id", 
    "ordered_quantity", "package", "is_order_finalized"
).show(5, truncate=False)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================


# Check 1: Orphan Detection
# Prioritize checking relationships involved in the join (Purchase Order -> Package)
orphan_package = (pol_clean.alias("pol")
    .join(packages_standardized.alias("p"), col("pol.package_type_id") == col("p.package_type_id"), "left")
    .filter(col("p.package_type_id").isNull())
    .count()
)

# Check for orphaned purchase lines (lines without parent POs) - Likely cause of row loss
orphan_lines = (pol_clean.alias("pol")
    .join(po_clean.alias("po"), col("pol.wwi_purchase_order_id") == col("po.wwi_purchase_order_id"), "left")
    .filter(col("po.wwi_purchase_order_id").isNull())
    .count()
)

# Also check Stock Item validity (even if not strictly joined, good for DQ)
orphan_stock = (pol_clean.alias("pol")
    .join(items_standardized.alias("si"), col("pol.wwi_stock_item_id") == col("si.wwi_stock_item_id"), "left")
    .filter(col("si.wwi_stock_item_id").isNull())
    .count()
)

print("Post-Join Orphan Check:")
print(f"   - Purchase Lines with Missing Package: {orphan_package} records")
print(f"   - Purchase Lines with Missing Parent PO: {orphan_lines} records")
print(f"   - Purchase Lines with Missing Stock Item: {orphan_stock} records")
print(f"   - Note: Orphaned lines are dropped by INNER JOIN (expected behavior)")

if orphan_lines > 0:
    log_dq_result(purchase_staging, "purchase_staging", "wwi_purchase_order_id", "Referential Integrity",
                  "Post-Join Orphan Check - Orphan Lines", "Warning", "OrphanCheck", "High",
                  col("wwi_purchase_order_id").isNotNull(), PIPELINE_RUN_ID)

if orphan_package > 0:
    log_dq_result(purchase_staging, "purchase_staging", "package", "Referential Integrity",
                  "Post-Join Orphan Check - Package", "Warning", "OrphanCheck", "Low",
                  col("package") != "Unknown", PIPELINE_RUN_ID)

if orphan_stock > 0:
    log_dq_result(purchase_staging, "purchase_staging", "wwi_stock_item_id", "Referential Integrity",
                  "Post-Join Orphan Check - Stock Item", "Warning", "OrphanCheck", "Medium",
                  col("wwi_stock_item_id").isNotNull(), PIPELINE_RUN_ID)

# Check 2: Count Stability
pre_join_count = pol_clean.count()
post_join_count = purchase_staging.count()
row_difference = post_join_count - pre_join_count

print("Post-Join Count Stability Check:")
print(f"   - Purchase Lines Before Join: {pre_join_count}")
print(f"   - Records After Join: {post_join_count}")
print(f"   - Row Difference: {row_difference}")

if row_difference > 0:
    print(f"   - WARNING: Join created {row_difference} additional rows")
elif row_difference < 0:
    print(f"   - WARNING: Join lost {-row_difference} rows")
else:
    print("   - PASS: No row multiplication or loss")

# Check 3: Schema Validation
expected_columns = [
    "wwi_purchase_order_id", "wwi_supplier_id", "wwi_stock_item_id",
    "ordered_outers", "ordered_quantity", "received_outers",
    "package", "is_order_finalized", "date_key", "last_modified_date",
    "business_month", "created_timestamp", "last_updated_timestamp",
    "pipeline_run_id"
]

actual_columns = purchase_staging.columns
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
# Deduplicate source data on composite business key to prevent MERGE conflicts
purchase_staging = purchase_staging.dropDuplicates(["wwi_purchase_order_id", "wwi_stock_item_id"])

# Create temp view for MERGE source
purchase_staging.createOrReplaceTempView("purchase_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.purchase_staging (
        wwi_purchase_order_id BIGINT,
        wwi_supplier_id BIGINT,
        wwi_stock_item_id BIGINT,
        ordered_outers INT,
        ordered_quantity INT,
        received_outers INT,
        package STRING,
        is_order_finalized STRING,
        date_key INT,
        last_modified_date TIMESTAMP,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.purchase_staging AS target
    USING purchase_staging_temp AS source
    ON target.wwi_purchase_order_id = source.wwi_purchase_order_id 
       AND target.wwi_stock_item_id = source.wwi_stock_item_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.purchase_staging").count()
print(f" SUCCESS: wwi.silver.purchase_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_purchase_order_id + wwi_stock_item_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")