# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 13.2 - 13.4: Setup & Audit Integration

# COMMAND ----------

# Task 13.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 13.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging halted.")

# Task 13.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 13.5 - 13.7: Transformation and Professional DQ

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Source
# =============================================================================
trans_type_raw = spark.table("wwi.bronze.application_transactiontypes").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE
# =============================================================================
transaction_type_standardized = trans_type_raw.select(
    col("TransactionTypeID").cast("bigint").alias("transaction_type_id"),
    initcap(trim(col("TransactionTypeName"))).alias("transaction_type_name"),
    coalesce(
        try_to_timestamp(regexp_replace(col("ValidFrom"), "T", " "), lit("yyyy-MM-dd HH:mm:ss")),
        try_to_timestamp(col("ValidFrom"), lit("dd-MM-yyyy HH:mm:ss")),
        try_to_timestamp(col("ValidFrom"), lit("yyyy-MM-dd")),
        try_to_timestamp(col("ValidFrom"), lit("dd-MM-yyyy"))
    ).alias("valid_from"),
    coalesce(
        try_to_timestamp(regexp_replace(col("ValidTo"), "T", " "), lit("yyyy-MM-dd HH:mm:ss")),
        try_to_timestamp(col("ValidTo"), lit("dd-MM-yyyy HH:mm:ss")),
        try_to_timestamp(col("ValidTo"), lit("yyyy-MM-dd")),
        try_to_timestamp(col("ValidTo"), lit("dd-MM-yyyy"))
    ).alias("valid_to")
)

print("✓ Standardized transaction type data")

# =============================================================================
# STEP 2.5: DISPLAY SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample transaction type data after standardization:")
transaction_type_standardized.select(
    "transaction_type_id", "transaction_type_name", "valid_from", "valid_to"
).show(5, truncate=False)

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
log_dq_result(transaction_type_standardized, "transaction_type_staging", "transaction_type_id", "Completeness", 
              "Transaction Type ID Not Null", "Critical", "NotNull", "High", 
              col("transaction_type_id").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(transaction_type_standardized, "transaction_type_staging", "transaction_type_name", "Completeness", 
              "Transaction Type Name Not Empty", "Critical", "NotNull", "High", 
              (col("transaction_type_name").isNotNull()) & (trim(col("transaction_type_name")) != ""), PIPELINE_RUN_ID)

log_dq_result(transaction_type_standardized, "transaction_type_staging", "valid_from", "Completeness", 
              "Valid From Timestamp Parsed Successfully", "Critical", "NotNull", "High", 
              col("valid_from").isNotNull(), PIPELINE_RUN_ID)

print("✓ DQ checks logged")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS
# =============================================================================
transaction_type_clean = transaction_type_standardized.filter(
    (col("transaction_type_id").isNotNull()) &
    (col("transaction_type_name").isNotNull()) & (trim(col("transaction_type_name")) != "") &
    (col("valid_from").isNotNull())
)

bad_count = transaction_type_standardized.count() - transaction_type_clean.count()
print(f"✓ Filtered bad records: {bad_count} rows removed")

# =============================================================================
# STEP 5: ADD AUDIT METADATA
# =============================================================================
transaction_type_staging = transaction_type_clean.select(
    col("transaction_type_id"),
    col("transaction_type_name"),
    col("valid_from"),
    col("valid_to"),
    lit(BUSINESS_MONTH).alias("business_month"),
    current_timestamp().alias("created_timestamp"),
    current_timestamp().alias("last_updated_timestamp"),
    lit(PIPELINE_RUN_ID).alias("pipeline_run_id")
)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Data Completeness
total_raw = spark.table("wwi.bronze.application_transactiontypes").filter(col("business_month") == BUSINESS_MONTH).count()
total_clean = transaction_type_clean.count()
total_filtered = total_raw - total_clean

print("Data Quality Summary:")
print(f"   - Total Raw Records: {total_raw}")
print(f"   - Clean Records: {total_clean}")
print(f"   - Filtered Out (Bad Data): {total_filtered}")
print(f"   - Data Quality Rate: {(total_clean/total_raw*100):.2f}%")

# Check 2: Count Stability
pre_transform_count = transaction_type_clean.count()
post_transform_count = transaction_type_staging.count()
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
    "transaction_type_id", "transaction_type_name", "business_month",
    "valid_from", "valid_to", "created_timestamp",
    "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = transaction_type_staging.columns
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
transaction_type_staging = transaction_type_staging.dropDuplicates(["transaction_type_id"])

# Create temp view for MERGE source
transaction_type_staging.createOrReplaceTempView("transaction_type_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.transaction_type_staging (
        transaction_type_id BIGINT,
        transaction_type_name STRING,
        valid_from TIMESTAMP,
        valid_to TIMESTAMP,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.transaction_type_staging AS target
    USING transaction_type_staging_temp AS source
    ON target.transaction_type_id = source.transaction_type_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.transaction_type_staging").count()
print(f" SUCCESS: wwi.silver.transaction_type_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on transaction_type_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")