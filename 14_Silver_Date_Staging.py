# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 14.2 - 14.4: Setup & Parameters

# COMMAND ----------

# Task 14.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 14.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Generation halted.")

# Task 14.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 14.5 - 14.7: Calendar Generation & Standardization

# COMMAND ----------

# =============================================================================
# STEP 1: Generate Date Range (2010 to 2030)
# =============================================================================
start_date = "2010-01-01"
end_date = "2030-12-31"

date_df = spark.sql(f"SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) as date_value")

print(f"✓ Generated date range from {start_date} to {end_date}")

# =============================================================================
# STEP 2: STANDARDIZE & DERIVE CALENDAR ATTRIBUTES
# =============================================================================
date_standardized = date_df.select(
    (year(col("date_value")) * 10000 + month(col("date_value")) * 100 + dayofmonth(col("date_value"))).alias("id"),
    (year(col("date_value")) * 10000 + month(col("date_value")) * 100 + dayofmonth(col("date_value"))).alias("date_key"),
    col("date_value"),
    dayofmonth(col("date_value")).alias("day_number"),
    dayofyear(col("date_value")).alias("day_of_year"),
    dayofmonth(col("date_value")).alias("day_of_month"),
    date_format(col("date_value"), "EEEE").alias("day"),
    date_format(col("date_value"), "MMMM").alias("month_name"),
    month(col("date_value")).alias("month"),
    date_format(col("date_value"), "MMM").alias("short_month"),
    month(col("date_value")).alias("calendar_month_number"),
    concat(lit("CY"), date_format(col("date_value"), "yyyy-MM")).alias("calendar_month_label"),
    year(col("date_value")).alias("calendar_year"),
    concat(lit("CY"), year(col("date_value"))).alias("calendar_year_label"),
    # Fiscal Logic (July start)
    (when(month(col("date_value")) >= 7, month(col("date_value")) - 6)
     .otherwise(month(col("date_value")) + 6)).alias("fiscal_month_number"),
    concat(lit("FM-"), month(col("date_value"))).alias("fiscal_month_label"),
    (when(month(col("date_value")) >= 7, year(col("date_value")))
     .otherwise(year(col("date_value")) - 1)).alias("fiscal_year"),
    concat(lit("FY"), year(col("date_value"))).alias("fiscal_year_label"),
    when(date_format(col("date_value"), "E").isin("Sat", "Sun"), "Weekend").otherwise("Weekday").alias("is_weekend"),
    weekofyear(col("date_value")).alias("iso_week_number")
)

print("✓ Derived calendar attributes (day, month, year, fiscal, weekend)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
log_dq_result(date_standardized, "date_staging", "date_value", "Completeness", 
              "Date Value Generated Successfully", "Critical", "NotNull", "High", 
              col("date_value").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(date_standardized, "date_staging", "date_key", "Completeness", 
              "Date Key (YYYYMMDD) Generated Successfully", "Critical", "NotNull", "High", 
              col("date_key").isNotNull(), PIPELINE_RUN_ID)

print("✓ DQ checks logged")

# =============================================================================
# STEP 2.5: DISPLAY SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample date dimension data:")
date_standardized.select(
    "date_key", "date_value", "day", "month_name", 
    "calendar_year", "fiscal_year", "is_weekend"
).show(5, truncate=False)

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS (Though unlikely for generated data)
# =============================================================================
date_clean = date_standardized.filter(
    (col("date_value").isNotNull()) &
    (col("date_key").isNotNull())
)

bad_count = date_standardized.count() - date_clean.count()
print(f"✓ Filtered bad records: {bad_count} rows removed (should be 0 for generated data)")

# =============================================================================
# STEP 5: ADD AUDIT METADATA
# =============================================================================
date_staging = date_clean.select(
    col("id"),
    col("date_key"),
    col("date_value"),
    col("day_number"),
    col("day_of_year"),
    col("day_of_month"),
    col("day"),
    col("month_name"),
    col("month"),
    col("short_month"),
    col("calendar_month_number"),
    col("calendar_month_label"),
    col("calendar_year"),
    col("calendar_year_label"),
    col("fiscal_month_number"),
    col("fiscal_month_label"),
    col("fiscal_year"),
    col("fiscal_year_label"),
    col("is_weekend"),
    col("iso_week_number"),
    lit(BUSINESS_MONTH).alias("business_month"),
    current_timestamp().alias("created_timestamp"),
    current_timestamp().alias("last_updated_timestamp"),
    lit(PIPELINE_RUN_ID).alias("pipeline_run_id")
)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Data Completeness (Generated Dimension)
total_generated = date_staging.count()

print("Data Quality Summary:")
print(f"   - Total Generated Date Records: {total_generated}")
print(f"   - Date Range: {start_date} to {end_date}")
print(f"   - All records are system-generated and validated")

# Check 2: Count Stability
expected_count = 7670  # Days between 2010-01-01 and 2030-12-31
actual_count = date_staging.count()
row_difference = actual_count - expected_count

print("Post-Generation Count Stability Check:")
print(f"   - Expected Records: {expected_count}")
print(f"   - Actual Records: {actual_count}")
print(f"   - Row Difference: {row_difference}")

if row_difference != 0:
    print(f"   - WARNING: Generated count differs by {row_difference}")
else:
    print("   - PASS: Correct number of dates generated")

# Check 3: Schema Validation
expected_columns = [
    "id", "date_key", "date_value", "day_number", "day_of_year",
    "day_of_month", "day", "month_name", "month", "short_month",
    "calendar_month_number", "calendar_month_label", "calendar_year",
    "calendar_year_label", "fiscal_month_number", "fiscal_month_label",
    "fiscal_year", "fiscal_year_label", "is_weekend", "iso_week_number",
    "business_month", "created_timestamp", "last_updated_timestamp",
    "pipeline_run_id"
]

actual_columns = date_staging.columns
missing_cols = set(expected_columns) - set(actual_columns)
extra_cols = set(actual_columns) - set(expected_columns)

print("Post-Generation Schema Validation:")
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
date_staging = date_staging.dropDuplicates(["date_key"])

# Create temp view for MERGE source
date_staging.createOrReplaceTempView("date_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.date_staging (a
        id INT,
        date_key INT,
        date_value DATE,
        day_number INT,
        day_of_year INT,
        day_of_month INT,
        day STRING,
        month_name STRING,
        month INT,
        short_month STRING,
        calendar_month_number INT,
        calendar_month_label STRING,
        calendar_year INT,
        calendar_year_label STRING,
        fiscal_month_number INT,
        fiscal_month_label STRING,
        fiscal_year INT,
        fiscal_year_label STRING,
        is_weekend STRING,
        iso_week_number INT,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.date_staging AS target
    USING date_staging_temp AS source
    ON target.date_key = source.date_key
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.date_staging").count()
print(f" SUCCESS: wwi.silver.date_staging merged with {final_count} CLEAN date records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on date_key")
print(f" Date range: {start_date} to {end_date}")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")


# COMMAND ----------

# MAGIC %md
# MAGIC Check month

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check customer_staging for available months
# MAGIC SELECT DISTINCT business_month, COUNT(*) as record_count
# MAGIC FROM wwi.silver.customer_staging
# MAGIC GROUP BY business_month
# MAGIC ORDER BY business_month;