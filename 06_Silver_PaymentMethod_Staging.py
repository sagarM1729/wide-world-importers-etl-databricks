# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 6.2 - 6.4: Setup & Audit Integration

# COMMAND ----------

# Task 6.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 6.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging halted.")

# Task 6.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 6.5 - 6.7: Transformation and Professional DQ

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Source
# =============================================================================
payment_raw = spark.table("wwi.bronze.application_paymentmethods").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE
# =============================================================================
payment_standardized = payment_raw.select(
    col("PaymentMethodID").cast("bigint").alias("wwi_payment_method_id"),
    initcap(trim(col("PaymentMethodName"))).alias("payment_method"),
    to_timestamp(col("ValidFrom"), "dd-MM-yyyy HH:mm:ss").alias("valid_from"),
    to_timestamp(col("ValidTo"), "dd-MM-yyyy HH:mm:ss").alias("valid_to"),
    col("LastEditedBy").cast("bigint").alias("last_edited_by")
)

print("✓ Standardized payment method data")

# =============================================================================
# STEP 2.5: DISPLAY SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample payment method data after standardization:")
payment_standardized.select(
    "wwi_payment_method_id", "payment_method", "valid_from", "valid_to"
).show(5, truncate=False)

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
log_dq_result(payment_standardized, "payment_method_staging", "wwi_payment_method_id", "Completeness", 
              "Payment Method ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_payment_method_id").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(payment_standardized, "payment_method_staging", "payment_method", "Completeness", 
              "Payment Method Name Not Empty", "Critical", "NotNull", "High", 
              (col("payment_method").isNotNull()) & (trim(col("payment_method")) != ""), PIPELINE_RUN_ID)

print("✓ DQ checks logged")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS
# =============================================================================
payment_clean = payment_standardized.filter(
    (col("wwi_payment_method_id").isNotNull()) &
    (col("payment_method").isNotNull()) & (trim(col("payment_method")) != "")
)

bad_count = payment_standardized.count() - payment_clean.count()
print(f"✓ Filtered bad records: {bad_count} rows removed")

# =============================================================================
# STEP 5: ADD AUDIT METADATA
# =============================================================================
payment_method_staging = payment_clean.select(
    col("wwi_payment_method_id"),
    col("payment_method"),
    col("valid_from"),
    col("valid_to"),
    col("last_edited_by"),
    lit(BUSINESS_MONTH).alias("business_month"),
    current_timestamp().alias("created_timestamp"),
    current_timestamp().alias("last_updated_timestamp"),
    lit(PIPELINE_RUN_ID).alias("pipeline_run_id")
)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Data Completeness
total_raw = spark.table("wwi.bronze.application_paymentmethods").filter(col("business_month") == BUSINESS_MONTH).count()
total_clean = payment_clean.count()
total_filtered = total_raw - total_clean

print("Data Quality Summary:")
print(f"   - Total Raw Records: {total_raw}")
print(f"   - Clean Records: {total_clean}")
print(f"   - Filtered Out (Bad Data): {total_filtered}")
print(f"   - Data Quality Rate: {(total_clean/total_raw*100):.2f}%")

# Check 2: Count Stability
pre_transform_count = payment_clean.count()
post_transform_count = payment_method_staging.count()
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
    "wwi_payment_method_id", "payment_method", "valid_from",
    "valid_to", "last_edited_by", "business_month",
    "created_timestamp", "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = payment_method_staging.columns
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
payment_method_staging = payment_method_staging.dropDuplicates(["wwi_payment_method_id"])

# Create temp view for MERGE source
payment_method_staging.createOrReplaceTempView("payment_method_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.payment_method_staging (
        wwi_payment_method_id BIGINT,
        payment_method STRING,
        valid_from TIMESTAMP,
        valid_to TIMESTAMP,
        last_edited_by BIGINT,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.payment_method_staging AS target
    USING payment_method_staging_temp AS source
    ON target.wwi_payment_method_id = source.wwi_payment_method_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.payment_method_staging").count()
print(f" SUCCESS: wwi.silver.payment_method_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_payment_method_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")