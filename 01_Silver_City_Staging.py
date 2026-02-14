# Databricks notebook source
# MAGIC
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 1.1 - 1.4: Setup & Audit Integration

# COMMAND ----------



# Task 1.2: Environment Setup
dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 1.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory.")

PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 1.5 - 1.7: Multi-Table Join & Standardization

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Sources (Filtered by Business Month)
# =============================================================================
cities_raw = spark.table("wwi.bronze.application_cities").filter(col("business_month") == BUSINESS_MONTH)
states_raw = spark.table("wwi.bronze.application_stateprovinces").filter(col("business_month") == BUSINESS_MONTH)
countries_raw = spark.table("wwi.bronze.application_countries").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE FIRST (In-Memory, Before Joins)
# =============================================================================
# Standardize cities
cities_standardized = cities_raw.select(
    col("CityID").cast("bigint").alias("wwi_city_id"),
    initcap(trim(col("CityName"))).alias("city"),
    col("StateProvinceID").cast("bigint").alias("state_province_id"),
    col("Location").cast("string").alias("location"),
    col("LatestRecordedPopulation").cast("bigint").alias("latest_recorded_population")
)

# Standardize states
states_standardized = states_raw.select(
    col("StateProvinceID").cast("bigint").alias("state_province_id"),
    initcap(trim(col("StateProvinceName"))).alias("state_province"),
    col("CountryID").cast("bigint").alias("country_id"),
    trim(col("SalesTerritory")).alias("sales_territory")
)

# Standardize countries
countries_standardized = countries_raw.select(
    col("CountryID").cast("bigint").alias("country_id"),
    initcap(trim(col("CountryName"))).alias("country"),
    trim(col("Continent")).alias("continent"),
    trim(col("Region")).alias("region"),
    trim(col("Subregion")).alias("subregion")
)

print("✓ Standardized all tables (cast types, trimmed, capitalized)")

# =============================================================================
# STEP 2.5: REMOVE DUPLICATES FROM LOOKUPS (Task 1.8)
# =============================================================================
states_standardized = states_standardized.dropDuplicates(["state_province_id"])
countries_standardized = countries_standardized.dropDuplicates(["country_id"])

print("✓ Removed duplicates from lookup tables (states, countries)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA (Before Joins)
# =============================================================================
# DQ Check 1: City ID Not Null
log_dq_result(cities_standardized, "city_staging", "wwi_city_id", "Completeness", 
              "City ID Not Null", "Critical", "NotNull", "High", 
              col("wwi_city_id").isNotNull(), PIPELINE_RUN_ID)

# DQ Check 2: City Name Not Empty
log_dq_result(cities_standardized, "city_staging", "city", "Completeness", 
              "City Name Not Empty", "Critical", "NotNull", "High", 
              (col("city").isNotNull()) & (trim(col("city")) != ""), PIPELINE_RUN_ID)

# DQ Check 3: Population Non-Negative
log_dq_result(cities_standardized, "city_staging", "latest_recorded_population", "Validity", 
              "Population Must Be Non-Negative", "Standard", "RangeCheck", "Medium", 
              (col("latest_recorded_population").isNull()) | (col("latest_recorded_population") >= 0), PIPELINE_RUN_ID)

# DQ Check 4: State Province Not Null (from states table)
log_dq_result(states_standardized, "city_staging", "state_province", "Completeness", 
              "State Province Not Null", "Critical", "NotNull", "High", 
              col("state_province").isNotNull(), PIPELINE_RUN_ID)

print("✓ DQ checks logged (metadata only, no bad data stored)")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS (In-Memory Only)
# =============================================================================
# Filter cities
cities_clean = cities_standardized.filter(
    (col("wwi_city_id").isNotNull()) &
    (col("city").isNotNull()) & (trim(col("city")) != "") &
    ((col("latest_recorded_population").isNull()) | (col("latest_recorded_population") >= 0))
)

# Filter states
states_clean = states_standardized.filter(
    (col("state_province_id").isNotNull()) &
    (col("state_province").isNotNull())
)

# Filter countries
countries_clean = countries_standardized.filter(
    col("country_id").isNotNull()
)

bad_cities = cities_standardized.count() - cities_clean.count()
bad_states = states_standardized.count() - states_clean.count()
bad_countries = countries_standardized.count() - countries_clean.count()
print(f"✓ Filtered bad cities: {bad_cities} rows removed")
print(f"✓ Filtered bad states: {bad_states} rows removed")
print(f"✓ Filtered bad countries: {bad_countries} rows removed")

# =============================================================================
# STEP 5: PERFORM JOINS ON CLEAN DATA ONLY
# =============================================================================
city_staging = (cities_clean.alias("ci")
    .join(states_clean.alias("st"), col("ci.state_province_id") == col("st.state_province_id"), "inner")
    .join(countries_clean.alias("co"), col("st.country_id") == col("co.country_id"), "inner")
    .select(
        col("ci.wwi_city_id"),
        col("ci.city"),
        col("st.state_province"),
        col("co.country"),
        col("co.continent"),
        col("st.sales_territory"),
        col("co.region"),
        col("co.subregion"),
        col("ci.location"),
        col("ci.latest_recorded_population"),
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
print("Sample joined data (city + state + country):")
city_staging.select(
    "wwi_city_id", "city", "state_province", "country", 
    "continent", "sales_territory", "latest_recorded_population"
).show(5, truncate=False)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Data Completeness (No Joins - Simple Lookup Table)
total_raw = spark.table("wwi.bronze.application_cities").filter(col("business_month") == BUSINESS_MONTH).count()
total_clean = cities_clean.count()
total_filtered = total_raw - total_clean

print("Data Quality Summary:")
print(f"   - Total Raw Records: {total_raw}")
print(f"   - Clean Records: {total_clean}")
print(f"   - Filtered Out (Bad Data): {total_filtered}")
print(f"   - Data Quality Rate: {(total_clean/total_raw*100):.2f}%")

# Check 2: Count Stability
pre_transform_count = cities_clean.count()
post_transform_count = city_staging.count()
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
    "wwi_city_id", "city", "state_province", "country",
    "continent", "sales_territory", "region", "subregion",
    "location", "latest_recorded_population", "business_month",
    "created_timestamp", "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = city_staging.columns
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
city_staging = city_staging.dropDuplicates(["wwi_city_id"])

# Create temp view for MERGE source
city_staging.createOrReplaceTempView("city_staging_temp")

# Ensure target table exists
spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.city_staging (
        wwi_city_id BIGINT,
        city STRING,
        state_province STRING,
        country STRING,
        continent STRING,
        sales_territory STRING,
        region STRING,
        subregion STRING,
        location STRING,
        latest_recorded_population BIGINT,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

# Perform Delta MERGE 
spark.sql(f"""
    MERGE INTO wwi.silver.city_staging AS target
    USING city_staging_temp AS source
    ON target.wwi_city_id = source.wwi_city_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.city_staging").count()
print(f" SUCCESS: wwi.silver.city_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on wwi_city_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")