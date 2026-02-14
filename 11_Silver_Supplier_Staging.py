# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 11.2 - 11.4: Setup & Audit Integration

# COMMAND ----------

# Task 11.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 11.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging aborted.")

# Task 11.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 11.5 - 11.7: Multi-Table Join & Standardization

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Sources
# =============================================================================
supp_raw = spark.table("wwi.bronze.purchasing_suppliers").filter(col("business_month") == BUSINESS_MONTH)
cat_raw = spark.table("wwi.bronze.purchasing_suppliercategories").filter(col("business_month") == BUSINESS_MONTH)
people_raw = spark.table("wwi.bronze.application_people").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE FIRST
# =============================================================================
supp_standardized = supp_raw.select(
    col("SupplierID").cast("int").alias("wwi_supplier_id"),
    initcap(trim(col("SupplierName"))).alias("supplier_name"),
    col("SupplierCategoryID").cast("int").alias("supplier_category_id"),
    col("PrimaryContactPersonID").cast("int").alias("primary_contact_person_id"),
    trim(col("WebsiteURL")).alias("website_url"),
    trim(col("SupplierReference")).alias("supplier_reference"),
    col("PaymentDays").cast("int").alias("payment_days"),
    trim(col("DeliveryPostalCode")).alias("postal_code"),
    coalesce(
        try_to_timestamp(regexp_replace(col("ValidFrom"), "T", " "), lit("yyyy-MM-dd HH:mm:ss")),
        try_to_timestamp(col("ValidFrom"), lit("dd-MM-yyyy HH:mm:ss")),
        try_to_timestamp(col("ValidFrom"), lit("yyyy-MM-dd")),
        try_to_timestamp(col("ValidFrom"), lit("dd-MM-yyyy"))
    ).alias("last_updated_timestamp")
)

cat_standardized = cat_raw.select(
    col("SupplierCategoryID").cast("int").alias("supplier_category_id"),
    trim(col("SupplierCategoryName")).alias("category")
)

people_standardized = people_raw.select(
    col("PersonID").cast("int").alias("primary_contact_person_id"),
    trim(col("FullName")).alias("primary_contact")
)

print("✓ Standardized all tables")

# =============================================================================
# STEP 2.5: REMOVE DUPLICATES FROM LOOKUPS (Task 1.8)
# =============================================================================
cat_standardized = cat_standardized.dropDuplicates(["supplier_category_id"])
people_standardized = people_standardized.dropDuplicates(["primary_contact_person_id"])

print("✓ Removed duplicates from lookup tables (categories, people)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
log_dq_result(supp_standardized, "supplier_staging", "wwi_supplier_id", "Completeness", 
              "Supplier ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_supplier_id").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(supp_standardized, "supplier_staging", "supplier_name", "Completeness", 
              "Supplier Name Not Empty", "Critical", "NotNull", "High", 
              (col("supplier_name").isNotNull()) & (trim(col("supplier_name")) != ""), PIPELINE_RUN_ID)

log_dq_result(supp_standardized, "supplier_staging", "last_updated_timestamp", "Completeness", 
              "Timestamp Parsed Successfully", "Critical", "NotNull", "High", 
              col("last_updated_timestamp").isNotNull(), PIPELINE_RUN_ID)

print("✓ DQ checks logged")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS
# =============================================================================
supp_clean = supp_standardized.filter(
    (col("wwi_supplier_id").isNotNull()) &
    (col("supplier_name").isNotNull()) & (trim(col("supplier_name")) != "") &
    (col("last_updated_timestamp").isNotNull())
)

bad_count = supp_standardized.count() - supp_clean.count()
print(f"✓ Filtered bad records: {bad_count} rows removed")

# =============================================================================
# STEP 5: PERFORM JOINS ON CLEAN DATA ONLY
# =============================================================================
supplier_staging = (supp_clean.alias("s")
    .join(cat_standardized.alias("sc"), col("s.supplier_category_id") == col("sc.supplier_category_id"), "left")
    .join(people_standardized.alias("p"), col("s.primary_contact_person_id") == col("p.primary_contact_person_id"), "left")
    .select(
        col("s.wwi_supplier_id"),
        col("s.supplier_name"),
        coalesce(col("sc.category"), lit("Unknown")).alias("category"),
        col("s.website_url"),
        coalesce(col("p.primary_contact"), lit("Unknown")).alias("primary_contact"),
        col("s.supplier_reference"),
        col("s.payment_days"),
        col("s.postal_code"),
        col("s.last_updated_timestamp"),
        current_timestamp().alias("created_timestamp"),
        lit(PIPELINE_RUN_ID).alias("pipeline_run_id"),
        lit(BUSINESS_MONTH).alias("business_month")
    )
)

print("✓ Joins completed on clean data only")

# =============================================================================
# STEP 5.1: DISPLAY JOINED SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample joined data (suppliers + categories + people):")
supplier_staging.select(
    "wwi_supplier_id", "supplier_name", "category", 
    "primary_contact", "payment_days", "postal_code"
).show(5, truncate=False)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Orphan Detection
orphan_category = (supp_clean.alias("s")
    .join(cat_standardized.alias("cat"), col("s.supplier_category_id") == col("cat.supplier_category_id"), "left")
    .filter(col("cat.supplier_category_id").isNull())
    .count()
)

orphan_contact = (supp_clean.alias("s")
    .join(people_standardized.alias("p"), col("s.primary_contact_person_id") == col("p.primary_contact_person_id"), "left")
    .filter(col("p.primary_contact_person_id").isNull())
    .count()
)

print("Post-Join Orphan Check:")
print(f"   - Suppliers with Missing Category: {orphan_category} records")
print(f"   - Suppliers with Missing Contact Person: {orphan_contact} records")

if orphan_category > 0:
    log_dq_result(supplier_staging, "supplier_staging", "supplier_category", "Referential Integrity",
                  "Post-Join Orphan Check - Category", "Warning", "OrphanCheck", "Medium",
                  col("supplier_category") != "Unknown", PIPELINE_RUN_ID)

# Check 2: Count Stability
pre_join_count = supp_clean.count()
post_join_count = supplier_staging.count()
row_difference = post_join_count - pre_join_count

print("Post-Join Count Stability Check:")
print(f"   - Suppliers Before Join: {pre_join_count}")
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
    "wwi_supplier_id", "supplier_name", "category", "website_url",
    "primary_contact", "supplier_reference", "payment_days",
    "postal_code", "last_updated_timestamp", "created_timestamp",
    "pipeline_run_id", "business_month"
]

actual_columns = supplier_staging.columns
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
supplier_staging = supplier_staging.dropDuplicates(["wwi_supplier_id"])

# Create temp view for MERGE source
supplier_staging.createOrReplaceTempView("supplier_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.supplier_staging (
        wwi_supplier_id INT,
        supplier_name STRING,
        category STRING,
        website_url STRING,
        primary_contact STRING,
        supplier_reference STRING,
        payment_days INT,
        postal_code STRING,
        last_updated_timestamp TIMESTAMP,
        created_timestamp TIMESTAMP,
        pipeline_run_id STRING,
        business_month STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.supplier_staging AS target
    USING supplier_staging_temp AS source
    ON target.wwi_supplier_id = source.wwi_supplier_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.supplier_staging").count()
print(f" SUCCESS: wwi.silver.supplier_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_supplier_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")