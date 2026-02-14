# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 3.2 - 3.4: Setup & Audit Integration

# COMMAND ----------

# Task 3.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 3.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory.")

# Task 3.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 3.5 - 3.7: Transformation and Professional DQ

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Source (Filtered by Business Month)
# =============================================================================
people_raw = spark.table("wwi.bronze.application_people").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE (In-Memory)
# =============================================================================
employee_standardized = people_raw.select(
    col("PersonID").cast("int").alias("wwi_employee_id"),
    initcap(trim(col("FullName"))).alias("employee"),
    initcap(trim(col("PreferredName"))).alias("preferred_name"),
    col("IsSalesperson").cast("boolean").alias("is_salesperson"),
    col("Photo").cast("string").alias("photo")
)

print("✓ Standardized employee data (cast types, trimmed, capitalized)")

# =============================================================================
# STEP 2.5: DISPLAY SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample employee data after standardization:")
employee_standardized.select(
    "wwi_employee_id", "employee", "preferred_name", "is_salesperson"
).show(5, truncate=False)

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
# DQ Check 1: Employee ID Not Null
log_dq_result(employee_standardized, "employee_staging", "wwi_employee_id", "Completeness", 
              "Employee ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_employee_id").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 2: Employee Name Not Empty
log_dq_result(employee_standardized, "employee_staging", "employee", "Completeness", 
              "Employee Name Not Empty", "Critical", "NotNull", "High", 
              (col("employee").isNotNull()) & (trim(col("employee")) != ""), PIPELINE_RUN_ID)

# DQ Check 3: Salesperson Flag Not Null
log_dq_result(employee_standardized, "employee_staging", "is_salesperson", "Validity", 
              "Salesperson Flag Must Be Populated", "Standard", "NotNull", "Medium", 
              col("is_salesperson").isNotNull(), PIPELINE_RUN_ID)

print("✓ DQ checks logged (metadata only, no bad data stored)")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS (In-Memory Only)
# =============================================================================
employee_clean = employee_standardized.filter(
    (col("wwi_employee_id").isNotNull()) &
    (col("employee").isNotNull()) & (trim(col("employee")) != "") &
    (col("is_salesperson").isNotNull())
)

bad_count = employee_standardized.count() - employee_clean.count()
print(f"✓ Filtered bad records: {bad_count} rows removed (not stored)")
print(f"✓ Clean records: {employee_clean.count()} rows ready")

# =============================================================================
# STEP 5: ADD AUDIT METADATA TO CLEAN DATA
# =============================================================================
employee_staging = employee_clean.select(
    col("wwi_employee_id"),
    col("employee"),
    col("preferred_name"),
    col("is_salesperson"),
    col("photo"),
    lit(BUSINESS_MONTH).alias("business_month"),
    current_timestamp().alias("created_timestamp"),
    current_timestamp().alias("last_updated_timestamp"),
    lit(PIPELINE_RUN_ID).alias("pipeline_run_id")
)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Data Completeness
total_raw = spark.table("wwi.bronze.application_people").filter(col("business_month") == BUSINESS_MONTH).count()
total_clean = employee_clean.count()
total_filtered = total_raw - total_clean

print("Data Quality Summary:")
print(f"   - Total Raw Records: {total_raw}")
print(f"   - Clean Records: {total_clean}")
print(f"   - Filtered Out (Bad Data): {total_filtered}")
print(f"   - Data Quality Rate: {(total_clean/total_raw*100):.2f}%")

# Check 2: Count Stability
pre_transform_count = employee_clean.count()
post_transform_count = employee_staging.count()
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
    "wwi_employee_id", "employee", "preferred_name", "is_salesperson",
    "photo", "business_month", "created_timestamp",
    "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = employee_staging.columns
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
employee_staging = employee_staging.dropDuplicates(["wwi_employee_id"])

# Create temp view for MERGE source
employee_staging.createOrReplaceTempView("employee_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.employee_staging (
        wwi_employee_id INT,
        employee STRING,
        preferred_name STRING,
        is_salesperson BOOLEAN,
        photo STRING,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.employee_staging AS target
    USING employee_staging_temp AS source
    ON target.wwi_employee_id = source.wwi_employee_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.employee_staging").count()
print(f" SUCCESS: wwi.silver.employee_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_employee_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")