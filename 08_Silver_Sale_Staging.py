# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 8.2 - 8.4: Setup & Audit Integration

# COMMAND ----------

# Task 8.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 8.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging halted.")

# Task 8.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 8.5 - 8.7: Multi-Table Join & Financial Logic

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Sources (Filtered by Business Month)
# =============================================================================
inv_raw = spark.table("wwi.bronze.sales_invoices").filter(col("business_month") == BUSINESS_MONTH)
invl_raw = spark.table("wwi.bronze.sales_invoicelines").filter(col("business_month") == BUSINESS_MONTH)
cust_raw = spark.table("wwi.bronze.sales_customers").filter(col("business_month") == BUSINESS_MONTH)
items_raw = spark.table("wwi.bronze.warehouse_stockitems").filter(col("business_month") == BUSINESS_MONTH)
packages_raw = spark.table("wwi.bronze.warehouse_packagetypes").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE FIRST (In-Memory, Before Joins)
# =============================================================================
# Standardize invoices
inv_standardized = inv_raw.select(
    col("InvoiceID").cast("bigint").alias("wwi_invoice_id"),
    col("CustomerID").cast("bigint").alias("wwi_customer_id"),
    col("BillToCustomerID").cast("bigint").alias("wwi_bill_to_customer_id"),
    col("SalespersonPersonID").cast("bigint").alias("wwi_salesperson_person_id"),
    coalesce(
        try_to_timestamp(regexp_replace(col("InvoiceDate"), "T", " "), lit("yyyy-MM-dd HH:mm:ss")),
        try_to_timestamp(col("InvoiceDate"), lit("dd-MM-yyyy HH:mm:ss")),
        try_to_timestamp(col("InvoiceDate"), lit("yyyy-MM-dd")),
        try_to_timestamp(col("InvoiceDate"), lit("dd-MM-yyyy"))
    ).alias("invoice_date"),
    coalesce(
        try_to_timestamp(regexp_replace(col("ConfirmedDeliveryTime"), "T", " "), lit("yyyy-MM-dd HH:mm:ss")),
        try_to_timestamp(col("ConfirmedDeliveryTime"), lit("dd-MM-yyyy HH:mm:ss")),
        try_to_timestamp(col("ConfirmedDeliveryTime"), lit("yyyy-MM-dd")),
        try_to_timestamp(col("ConfirmedDeliveryTime"), lit("dd-MM-yyyy"))
    ).alias("delivery_date"),
    floor(col("TotalDryItems").cast("decimal(18,3)")).cast("int").alias("total_dry_items"),  # Handle decimal strings
    floor(col("TotalChillerItems").cast("decimal(18,3)")).cast("int").alias("total_chiller_items")  # Handle decimal strings
)

# Standardize invoice lines
invl_standardized = invl_raw.select(
    col("InvoiceLineID").cast("bigint").alias("wwi_invoice_line_id"),
    col("InvoiceID").cast("bigint").alias("wwi_invoice_id"),
    col("StockItemID").cast("bigint").alias("wwi_stock_item_id"),
    col("PackageTypeID").cast("bigint").alias("package_type_id"),
    trim(col("Description")).alias("description"),
    floor(col("Quantity").cast("decimal(18,3)")).cast("int").alias("quantity"),  # Handle decimal strings
    col("UnitPrice").cast("decimal(18,2)").alias("unit_price"),
    col("TaxRate").cast("decimal(18,3)").alias("tax_rate"),
    col("LineProfit").cast("decimal(18,2)").alias("profit")
)

# Standardize customers
cust_standardized = cust_raw.select(
    col("CustomerID").cast("bigint").alias("wwi_customer_id"),
    col("DeliveryCityID").cast("bigint").alias("wwi_city_id")
)

# Standardize stock items
items_standardized = items_raw.select(
    col("StockItemID").cast("bigint").alias("wwi_stock_item_id")
)

# Standardize packages
packages_standardized = packages_raw.select(
    col("PackageTypeID").cast("bigint").alias("package_type_id"),
    trim(col("PackageTypeName")).alias("package")
)

print("✓ Standardized all tables (cast types, parsed dates, trimmed strings)")

# =============================================================================
# STEP 2.5: REMOVE DUPLICATES FROM LOOKUPS (Task 1.8)
# =============================================================================
cust_standardized = cust_standardized.dropDuplicates(["wwi_customer_id"])
items_standardized = items_standardized.dropDuplicates(["wwi_stock_item_id"])
packages_standardized = packages_standardized.dropDuplicates(["package_type_id"])

print("✓ Removed duplicates from lookup tables (customers, items, packages)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA (Before Joins)
# =============================================================================
# DQ Check 1: Invoice ID Not Null
log_dq_result(inv_standardized, "sale_staging", "wwi_invoice_id", "Completeness", 
              "Invoice ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_invoice_id").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 2: Invoice Date Valid
log_dq_result(inv_standardized, "sale_staging", "invoice_date", "Validity", 
              "Invoice Date Parsed Successfully", "Critical", "NotNull", "High", 
              col("invoice_date").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 3: Invoice Line ID Not Null
log_dq_result(invl_standardized, "sale_staging", "wwi_invoice_line_id", "Completeness", 
              "Invoice Line ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_invoice_line_id").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 4: Quantity Positive
log_dq_result(invl_standardized, "sale_staging", "quantity", "Validity", 
              "Quantity Must Be Positive", "Critical", "Range", "High", 
              (col("quantity").isNotNull()) & (col("quantity") > 0), PIPELINE_RUN_ID)

# DQ Check 5: Unit Price Non-Negative
log_dq_result(invl_standardized, "sale_staging", "unit_price", "Validity", 
              "Unit Price Non-Negative", "Critical", "Range", "High", 
              (col("unit_price").isNotNull()) & (col("unit_price") >= 0), PIPELINE_RUN_ID)

print("✓ DQ checks logged (metadata only, no bad data stored)")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS (In-Memory Only)
# =============================================================================
# Filter invoices
inv_clean = inv_standardized.filter(
    (col("wwi_invoice_id").isNotNull()) &
    (col("invoice_date").isNotNull())
)

# Filter invoice lines
invl_clean = invl_standardized.filter(
    (col("wwi_invoice_line_id").isNotNull()) &
    (col("quantity").isNotNull()) & (col("quantity") > 0) &
    (col("unit_price").isNotNull()) & (col("unit_price") >= 0)
)

bad_invoices = inv_standardized.count() - inv_clean.count()
bad_lines = invl_standardized.count() - invl_clean.count()
print(f"✓ Filtered bad invoices: {bad_invoices} rows removed")
print(f"✓ Filtered bad invoice lines: {bad_lines} rows removed")
print(f"✓ Clean records ready for joins")

# =============================================================================
# STEP 5: PERFORM JOINS ON CLEAN DATA ONLY
# =============================================================================
sale_staging = (invl_clean.alias("il")
    .join(inv_clean.alias("i"), col("il.wwi_invoice_id") == col("i.wwi_invoice_id"), "inner")
    .join(cust_standardized.alias("c"), col("i.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    .join(items_standardized.alias("si"), col("il.wwi_stock_item_id") == col("si.wwi_stock_item_id"), "left")
    .join(packages_standardized.alias("p"), col("il.package_type_id") == col("p.package_type_id"), "left")
    .select(
        # Primary Keys
        col("i.wwi_invoice_id"),
        col("il.wwi_invoice_line_id"),
        
        # Foreign Keys
        col("i.wwi_customer_id"),
        col("i.wwi_bill_to_customer_id"),
        col("il.wwi_stock_item_id"),
        col("i.wwi_salesperson_person_id"),
        col("c.wwi_city_id"),
        
        # Dates
        col("i.invoice_date"),
        col("i.delivery_date"),
        
        # Description and Package
        col("il.description"),
        coalesce(col("p.package"), lit("Unknown")).alias("package"),
        
        # Quantity and Pricing
        col("il.quantity"),
        col("il.unit_price"),
        col("il.tax_rate"),
        
        # Financial Calculations
        (col("il.quantity") * col("il.unit_price")).cast("decimal(18,2)").alias("total_excluding_tax"),
        ((col("il.quantity") * col("il.unit_price")) * (col("il.tax_rate") / 100)).cast("decimal(18,2)").alias("tax_amount"),
        col("il.profit"),
        ((col("il.quantity") * col("il.unit_price")) * (1 + (col("il.tax_rate") / 100))).cast("decimal(18,2)").alias("total_including_tax"),
        
        # Dry and Chiller Items
        col("i.total_dry_items"),
        col("i.total_chiller_items"),
        
        # Audit Columns
        lit(BUSINESS_MONTH).alias("business_month"),
        lit(PIPELINE_RUN_ID).alias("pipeline_run_id"),
        current_timestamp().alias("created_timestamp"),
        current_timestamp().alias("last_updated_timestamp")
    )
)

print("✓ Joins completed on clean data only")

# =============================================================================
# STEP 5.1: DISPLAY JOINED SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample joined data (invoices + lines + customers + items + packages):")
sale_staging.select(
    "wwi_invoice_id", "wwi_invoice_line_id", "wwi_customer_id", 
    "wwi_stock_item_id", "quantity", "unit_price", "total_including_tax", "package"
).show(5, truncate=False)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================


# Check 1: Orphan Detection (Referential Integrity)
# Purpose: Identify sales that didn't match to customers or stock items AND orphan lines
orphan_customer = (inv_clean.alias("i")
    .join(cust_standardized.alias("c"), col("i.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    .filter(col("c.wwi_customer_id").isNull())
    .count()
)

# Check for orphaned invoice lines (lines without parent Invoices)
orphan_lines = (invl_clean.alias("il")
    .join(inv_clean.alias("i"), col("il.wwi_invoice_id") == col("i.wwi_invoice_id"), "left")
    .filter(col("i.wwi_invoice_id").isNull())
    .count()
)

orphan_stock = (invl_clean.alias("il")
    .join(items_standardized.alias("si"), col("il.wwi_stock_item_id") == col("si.wwi_stock_item_id"), "left")
    .filter(col("si.wwi_stock_item_id").isNull())
    .count()
)

print("Post-Join Orphan Check:")
print(f"   - Sales with Missing Customer: {orphan_customer} records")
print(f"   - Sale Lines with Missing Parent Invoice: {orphan_lines} records")
print(f"   - Sale Lines with Missing Stock Item: {orphan_stock} records")
print(f"   - Note: Orphaned lines are dropped by INNER JOIN (expected behavior)")

if orphan_customer > 0:
    log_dq_result(sale_staging, "sale_staging", "wwi_customer_id", "Referential Integrity",
                  "Post-Join Orphan Check - Customer", "Warning", "OrphanCheck", "Medium",
                  col("wwi_customer_id").isNotNull(), PIPELINE_RUN_ID)

if orphan_lines > 0:
    log_dq_result(sale_staging, "sale_staging", "wwi_invoice_id", "Referential Integrity",
                  "Post-Join Orphan Check - Orphan Lines", "Warning", "OrphanCheck", "High",
                  col("wwi_invoice_id").isNotNull(), PIPELINE_RUN_ID)



# Check 2: Count Stability (Fan-Out Detection)
# Purpose: Ensure join didn't multiply rows
pre_join_count = invl_clean.count()
post_join_count = sale_staging.count()
row_difference = post_join_count - pre_join_count

print("Post-Join Count Stability Check:")
print(f"   - Invoice Lines Before Join: {pre_join_count}")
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
    "wwi_invoice_id", "wwi_invoice_line_id", "wwi_customer_id",
    "wwi_bill_to_customer_id", "wwi_stock_item_id", "wwi_salesperson_person_id",
    "wwi_city_id", "invoice_date", "delivery_date", "description", "package",
    "quantity", "unit_price", "tax_rate", "total_excluding_tax", "tax_amount",
    "profit", "total_including_tax", "total_dry_items", "total_chiller_items",
    "business_month", "pipeline_run_id", "created_timestamp", "last_updated_timestamp"
]

actual_columns = sale_staging.columns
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
sale_staging = sale_staging.dropDuplicates(["wwi_invoice_line_id"])

# Create temp view for MERGE source
sale_staging.createOrReplaceTempView("sale_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.sale_staging (
        wwi_invoice_id BIGINT,
        wwi_invoice_line_id BIGINT,
        wwi_customer_id BIGINT,
        wwi_bill_to_customer_id BIGINT,
        wwi_stock_item_id BIGINT,
        wwi_salesperson_person_id BIGINT,
        wwi_city_id BIGINT,
        invoice_date TIMESTAMP,
        delivery_date TIMESTAMP,
        description STRING,
        package STRING,
        quantity INT,
        unit_price DECIMAL(18,2),
        tax_rate DECIMAL(18,3),
        total_excluding_tax DECIMAL(18,2),
        tax_amount DECIMAL(18,2),
        profit DECIMAL(18,2),
        total_including_tax DECIMAL(18,2),
        total_dry_items INT,
        total_chiller_items INT,
        business_month STRING,
        pipeline_run_id STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.sale_staging AS target
    USING sale_staging_temp AS source
    ON target.wwi_invoice_line_id = source.wwi_invoice_line_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.sale_staging").count()
print(f" SUCCESS: wwi.silver.sale_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_invoice_line_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")