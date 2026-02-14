# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 2.2 - 2.4: Setup & Audit Integration

# COMMAND ----------

# Task 2.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 2.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory.")

# Task 2.4: Generate Unique Run ID for this month's load
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 2.5 - 2.7: Multi-Table Join & Standardization

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Sources (Filtered by Business Month)
# =============================================================================
cust_raw = spark.table("wwi.bronze.sales_customers").filter(col("business_month") == BUSINESS_MONTH)
cat_raw = spark.table("wwi.bronze.sales_customercategories").filter(col("business_month") == BUSINESS_MONTH)
groups_raw = spark.table("wwi.bronze.sales_buyinggroups").filter(col("business_month") == BUSINESS_MONTH)
cities_raw = spark.table("wwi.bronze.application_cities").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE FIRST (In-Memory, Before Joins)
# =============================================================================
# Standardize main customer table
cust_standardized = cust_raw.select(
    col("CustomerID").cast("int").alias("wwi_customer_id"),
    initcap(trim(col("CustomerName"))).alias("customer"),
    col("BillToCustomerID").cast("int").alias("bill_to_customer"),
    col("CustomerCategoryID").cast("int").alias("category_id"),
    col("BuyingGroupID").cast("int").alias("buying_group_id"),
    col("DeliveryCityID").cast("int").alias("city_id"),
    col("PrimaryContactPersonID").cast("int").alias("primary_contact"),
    col("DeliveryPostalCode").cast("int").alias("postal_code")
)

# Standardize lookup tables
cat_standardized = cat_raw.select(
    col("CustomerCategoryID").cast("int").alias("category_id"),
    trim(col("CustomerCategoryName")).alias("category")
)

groups_standardized = groups_raw.select(
    col("BuyingGroupID").cast("int").alias("buying_group_id"),
    trim(col("BuyingGroupName")).alias("buying_group")
)

cities_standardized = cities_raw.select(
    col("CityID").cast("int").alias("city_id"),
    trim(col("CityName")).alias("city")
)

print("✓ Standardized all tables (cast types, trimmed, renamed)")

# =============================================================================
# STEP 2.5: REMOVE DUPLICATES FROM LOOKUPS (Task 1.8)
# =============================================================================
cat_standardized = cat_standardized.dropDuplicates(["category_id"])
groups_standardized = groups_standardized.dropDuplicates(["buying_group_id"])
cities_standardized = cities_standardized.dropDuplicates(["city_id"])

print("✓ Removed duplicates from lookup tables (categories, groups, cities)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA (Before Joins)
# =============================================================================
# DQ Check 1: Primary Key Not Null
log_dq_result(cust_standardized, "customer_staging", "wwi_customer_id", "Completeness", 
              "Primary Key Not Null", "Critical", "NotNull", "High", 
              col("wwi_customer_id").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 2: Customer Name Not Null/Empty
log_dq_result(cust_standardized, "customer_staging", "customer", "Completeness", 
              "Customer Name Not Empty", "Critical", "NotNull", "High", 
              (col("customer").isNotNull()) & (trim(col("customer")) != ""), PIPELINE_RUN_ID)

# DQ Check 3: Postal Code Validity (5-digit range for example)
log_dq_result(cust_standardized, "customer_staging", "postal_code", "Validity", 
              "Postal Code Range Check", "Standard", "Range", "Medium", 
              (col("postal_code") >= 0) & (col("postal_code") <= 999999), PIPELINE_RUN_ID)

print("✓ DQ checks logged (metadata only, no bad data stored)")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS (In-Memory Only)
# =============================================================================
# Define all DQ rules that must pass
cust_clean = cust_standardized.filter(
    (col("wwi_customer_id").isNotNull()) &
    (col("customer").isNotNull()) & (trim(col("customer")) != "") &
    (col("postal_code").isNotNull()) & (col("postal_code") >= 0) & (col("postal_code") <= 999999)
)

bad_count = cust_standardized.count() - cust_clean.count()
print(f"✓ Filtered bad records: {bad_count} rows removed (not stored, in-memory only)")
print(f"✓ Clean records: {cust_clean.count()} rows ready for joins")

# =============================================================================
# STEP 5: PERFORM JOINS ON CLEAN DATA ONLY
# =============================================================================
customer_staging = (cust_clean.alias("c")
    .join(cat_standardized.alias("cat"), col("c.category_id") == col("cat.category_id"), "left")
    .join(groups_standardized.alias("g"), col("c.buying_group_id") == col("g.buying_group_id"), "left")
    .join(cities_standardized.alias("ci"), col("c.city_id") == col("ci.city_id"), "left")
    .select(
        col("c.wwi_customer_id"),
        col("c.customer"),
        col("c.bill_to_customer"),
        coalesce(col("cat.category"), lit("Unknown")).alias("category"),  # Handle null joins gracefully
        coalesce(col("g.buying_group"), lit("Unknown")).alias("buying_group"),
        coalesce(col("ci.city"), lit("Unknown")).alias("city"),
        col("c.primary_contact"),
        col("c.postal_code"),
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
print("Sample joined data (customer + lookups):")
customer_staging.select(
    "wwi_customer_id", "customer", "category", 
    "buying_group", "city", "postal_code"
).show(5, truncate=False)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Orphan Detection (Referential Integrity)
# Purpose: Identify records that didn't match during joins
orphan_checks = customer_staging.alias("cs").join(
    cust_clean.alias("c"), col("cs.wwi_customer_id") == col("c.wwi_customer_id")
).join(
    cat_standardized.alias("cat"), col("c.category_id") == col("cat.category_id"), "left"
).join(
    groups_standardized.alias("g"), col("c.buying_group_id") == col("g.buying_group_id"), "left"
).join(
    cities_standardized.alias("ci"), col("c.city_id") == col("ci.city_id"), "left"
)

orphan_category = orphan_checks.filter(col("cat.category").isNull()).count()
orphan_group = orphan_checks.filter(col("g.buying_group").isNull()).count()
orphan_city = orphan_checks.filter(col("ci.city").isNull()).count()

print("Post-Join Orphan Check:")
print(f"   - Missing Category: {orphan_category} records")
print(f"   - Missing Buying Group: {orphan_group} records")
print(f"   - Missing City: {orphan_city} records")
print(f"   - Note: These were filled with 'Unknown' via coalesce()")

# Log orphan checks to DQ metadata
if orphan_category > 0:
    log_dq_result(customer_staging, "customer_staging", "category", "Referential Integrity",
                  "Post-Join Orphan Check - Category", "Warning", "OrphanCheck", "Medium",
                  col("category") != "Unknown", PIPELINE_RUN_ID)

if orphan_city > 0:
    log_dq_result(customer_staging, "customer_staging", "city", "Referential Integrity",
                  "Post-Join Orphan Check - City", "Warning", "OrphanCheck", "Medium",
                  col("city") != "Unknown", PIPELINE_RUN_ID)

# Check 2: Count Stability (Fan-Out Detection)
# Purpose: Ensure join didn't multiply rows
pre_join_count = cust_clean.count()
post_join_count = customer_staging.count()
row_difference = post_join_count - pre_join_count

print("Post-Join Count Stability Check:")
print(f"   - Records Before Join: {pre_join_count}")
print(f"   - Records After Join: {post_join_count}")
print(f"   - Row Difference: {row_difference}")

if row_difference > 0:
    print(f"   - WARNING: Join created {row_difference} additional rows (fan-out detected)")
elif row_difference < 0:
    print(f"   - WARNING: Join lost {abs(row_difference)} rows")
else:
    print("   - PASS: No row multiplication or loss")

# Check 3: Schema Validation
# Purpose: Verify final columns match expected schema
expected_columns = [
    "wwi_customer_id", "customer", "bill_to_customer",
    "category", "buying_group", "city", "primary_contact",
    "postal_code", "business_month", "created_timestamp",
    "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = customer_staging.columns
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
customer_staging = customer_staging.dropDuplicates(["wwi_customer_id"])

# Create temp view for MERGE source
customer_staging.createOrReplaceTempView("customer_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.customer_staging (
        wwi_customer_id INT,
        customer STRING,
        bill_to_customer INT,
        category STRING,
        buying_group STRING,
        city STRING,
        primary_contact INT,
        postal_code INT,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.customer_staging AS target
    USING customer_staging_temp AS source
    ON target.wwi_customer_id = source.wwi_customer_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.customer_staging").count()
print(f" SUCCESS: wwi.silver.customer_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_customer_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")