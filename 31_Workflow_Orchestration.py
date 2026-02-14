# Databricks notebook source
import time
from datetime import datetime

# Set pipeline parameters
# HARDCODED FOR AUGUST RUN - Change this value to run different months
BUSINESS_MONTH = "August 2016"

# Optional: Keep widget for reference but don't use it
try:
    dbutils.widgets.text("business_month", BUSINESS_MONTH, "Business Month")
except:
    pass

print("=" * 80)
print(" WWI ETL PIPELINE - MASTER ORCHESTRATION")
print("=" * 80)
print(f"Business Month: {BUSINESS_MONTH}")
print(f"Start Time: {datetime.now()}")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC Stage 1: Bronze Layer - Initial Data Ingestion

# COMMAND ----------

# Stage 1: Bronze Layer - Initial Data Ingestion
print("\n STAGE 1: BRONZE LAYER INGESTION")
print("-" * 80)

# The entry point for all raw data 
notebooks_bronze = [
    "01_Setup_and_Bronze_Ingestion"
]

for notebook in notebooks_bronze:
    print(f"▶ Running: {notebook}")
    try:
        # Pass the July business month widget value to the ingestion logic 
        # Increase timeout to 1800s (30 mins) to prevent premature timeouts on large files
        result = dbutils.notebook.run(notebook, timeout_seconds=1800, arguments={"business_month": BUSINESS_MONTH})
        
        # Check for explicit failure message from notebook
        if result and result.startswith("FAILURE:"):
            raise Exception(f"Notebook reported failure: {result}")
            
        print(f"✓ Success (Result: {result})\n")
    except Exception as e:
        # If ingestion fails, we crash immediately 
        print(f"✗ FAILED: {notebook}")
        print(f"Error Detail: {str(e)}")
        # Try to print cleaner error if available from Databricks exception
        if hasattr(e, 'error_info'):
             print(f"Notebook Log Snippet: {e.error_info}")
        raise

print(" Bronze layer complete!\n")

# COMMAND ----------

# MAGIC %md
# MAGIC Stage 2: Silver Layer - Data Staging & Transformation

# COMMAND ----------

print("\n STAGE 2: SILVER LAYER STAGING")
print("-" * 80)

# Cleaning and filtering notebooks 
notebooks_silver = [
    "01_Silver_City_Staging",
    "02_Silver_Customer_Staging",
    "03_Silver_Employee_Staging",
    "04_Silver_Movement_Staging",
    "05_Silver_Order_Staging",
    "06_Silver_PaymentMethod_Staging",
    "07_Silver_Purchase_Staging",
    "08_Silver_Sale_Staging",
    "09_Silver_StockHolding_Staging",
    "10_Silver_StockItem_Staging",
    "11_Silver_Supplier_Staging",
    "12_Silver_Transaction_Staging",
    "13_Silver_TransactionType_Staging",
    "14_Silver_Date_Staging"
]

for notebook in notebooks_silver:
    print(f"▶ Running: {notebook}")
    try:
        # Running cleaning logic for the selected month 
        dbutils.notebook.run(notebook, timeout_seconds=600, arguments={"business_month": BUSINESS_MONTH})
        print(f"✓ Success\n")
    except Exception as e:
        # If the staging fails, we stop. We don't want half-cleaned data in Gold 
        print(f"✗ FAILED: {notebook}")
        print(f"Error: {str(e)}")
        raise

print(" Silver layer complete!\n")

# COMMAND ----------

# MAGIC %md
# MAGIC Stage 3: Gold Layer - Dimensions (SCD Type 2)

# COMMAND ----------

print("\n STAGE 3: GOLD DIMENSIONS")
print("-" * 80)

# List of notebooks in dependency order 
notebooks_dimensions = [
    "17_Gold_Dim_Date",               # Static lookup
    "15_Gold_Dim_City",               # Independent
    "19_Gold_Dim_PaymentMethod",      # Independent
    "22_Gold_Dim_TransactionType",    # Independent
    "16_Gold_Dim_Customer",           # Dependency: City 
    "18_Gold_Dim_Employee",           # Independent
    "20_Gold_Dim_StockItem",          # Independent
    "21_Gold_Dim_Supplier"            # Independent
]

for notebook in notebooks_dimensions:
    print(f"▶ Running: {notebook}")
    try:
        # Pass the business_month widget value to each notebook 
        dbutils.notebook.run(notebook, timeout_seconds=600, arguments={"business_month": BUSINESS_MONTH})
        print(f"✓ Success\n")
    except Exception as e:
        # If the notebook fails because the data is already there, don't kill the whole pipeline 
        if "already exists" in str(e).lower() or "duplicate" in str(e).lower():
            print(f"⚠ Warning: Notebook {notebook} reported existing data. Moving on...\n")
        else:
            # If it's a real coding error, crash it so we can fix the 'trash' 
            print(f"✗ FAILED: {notebook}")
            print(f"Error Detail: {str(e)}")
            raise

print("All Dimensions processed successfully!\n")

# COMMAND ----------

# MAGIC %md
# MAGIC Stage 4: Gold Layer - Fact Tables

# COMMAND ----------

print("\n STAGE 4: GOLD FACT TABLES")
print("-" * 80)

# The core transaction tables that form the star schema 
notebooks_facts = [
    "23_Gold_Fact_Movement",          # Tracks inventory changes 
    "24_Gold_Fact_Order",             # Tracks customer orders 
    "25_Gold_Fact_Purchase",          # Tracks supplier procurement 
    "26_Gold_Fact_Sale",              # Tracks final revenue/sales 
    "27_Gold_Fact_StockHolding",      # Tracks current inventory levels 
    "28_Gold_Fact_Transaction"        # Tracks financial cash flow
]

for notebook in notebooks_facts:
    print(f"▶ Running: {notebook}")
    try:
        # Executing business logic for the specified month 
        dbutils.notebook.run(notebook, timeout_seconds=600, arguments={"business_month": BUSINESS_MONTH})
        print(f"✓ Success\n")
    except Exception as e:
        # If a fact load fails, we must stop the pipeline to prevent partial data 
        print(f"✗ CRITICAL FAILURE: {notebook}")
        print(f"Reason: {str(e)}")
        raise 

print(" Fact tables complete!\n")

# COMMAND ----------

# MAGIC %md
# MAGIC Stage 5: Gold Layer - Aggregates & Analytics

# COMMAND ----------

print("\n STAGE 5: GOLD AGGREGATES")
print("-" * 80)

# The heavy-lifter that pre-calculates your business KPIs 
notebooks_aggregates = [
    "29_Gold_Sales_Summary_Rollup"    # Aggregates fact_sale and dim_date
]

for notebook in notebooks_aggregates:
    print(f"▶ Running: {notebook}")
    try:
        # No arguments needed here as the rollup processed the entire table 
        dbutils.notebook.run(notebook, timeout_seconds=600, arguments={})
        print(f"✓ Success\n")
    except Exception as e:
        # If the rollup fails, the executive dashboard won't update 
        print(f"✗ FAILED: {notebook}")
        print(f"Error Detail: {str(e)}")
        raise

print(" Aggregates complete!\n")

# COMMAND ----------

# MAGIC %md
# MAGIC Stage 6: Gold Layer - Views & Optimization

# COMMAND ----------

print("\n STAGE 6: OPTIMIZATION & VIEWS")
print("-" * 80)

# The final polish: Building views and physical data tuning [cite: 2025-01-14]
notebooks_optimization = [
    "30_Gold_Views_and_Optimization"  # Needs: all fact and dimension tables [cite: 2025-01-14]
]

for notebook in notebooks_optimization:
    print(f"▶ Running: {notebook}")
    try:
        # No arguments needed; this notebook optimizes the entire Gold schema [cite: 2025-09-20]
        # 30-minute timeout to allow for heavy ZORDER operations on large Fact tables [cite: 2025-09-20]
        dbutils.notebook.run(notebook, timeout_seconds=1800, arguments={})
        print(f"✓ Success\n")
    except Exception as e:
        # If optimization fails, the data is still there, but performance will be 'trash' [cite: 2025-09-20]
        print(f"✗ FAILED: {notebook}")
        print(f"Error Detail: {str(e)}")
        raise

print(" Optimization complete! Pipeline finished successfully.\n")

# COMMAND ----------

# MAGIC %md
# MAGIC Validation Queries - Quick sanity checks

# COMMAND ----------

print("\n� VALIDATION CHECKS")
print("-" * 80)

# Check if all tables exist
tables_to_check = [
    "wwi.gold.dim_date",
    "wwi.gold.dim_customer",
    "wwi.gold.dim_stock_item",
    "wwi.gold.fact_sale",
    "wwi.gold.fact_order",
    "wwi.gold.sales_summary_rollup",
    "wwi.gold.vw_sales_analysis"
]

for table in tables_to_check:
    if spark.catalog.tableExists(table):
        count = spark.table(table).count()
        print(f"✓ {table}: {count:,} records")
    else:
        print(f"✗ {table}: MISSING!")

print("\n" + "=" * 80)


# COMMAND ----------

# MAGIC %md
# MAGIC Verify all layers

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline Verification Script
# MAGIC Checks record counts by Month across Bronze, Silver, and Gold layers.

# COMMAND ----------

from pyspark.sql.functions import col, to_timestamp, date_format, lit, substring, concat

def check_layer(layer_name, table_name, date_col, date_format_str=None):
    print(f"\n🔍 CHECKING {layer_name.upper()} LAYER: {table_name}")
    try:
        if not spark.catalog.tableExists(table_name):
            print(f"   Table {table_name} does not exist.")
            return

        df = spark.table(table_name)
        
        # Handle Bronze - Use business_month metadata column for accurate ingestion tracking
        if layer_name == "Bronze":
             # Bronze tables have a business_month column added during ingestion
             df_grouped = df.groupBy("business_month").count().orderBy("business_month")
        
        # Handle Gold Fact Tables (Integer Date Keys like 20160701)
        elif layer_name == "Gold":
             # Extract YYYY-MM from YYYYMMDD integer
             df_grouped = df.withColumn("date_str", col(date_col).cast("string")) \
                            .withColumn("Business_Month", 
                                        concat(substring(col("date_str"), 1, 4), lit("-"), substring(col("date_str"), 5, 2))) \
                            .groupBy("Business_Month").count().orderBy("Business_Month")

        # Handle Silver (Standard Timestamp/Date format)
        else:
             df_grouped = df.groupBy(
                 date_format(col(date_col), 'yyyy-MM').alias("Business_Month")
             ).count().orderBy("Business_Month")
            
        df_grouped.show()
        
    except Exception as e:
        print(f"  ⚠ Error querying {table_name}: {e}")

# COMMAND ----------

# 1. BRONZE (Raw Invoices) - Uses business_month metadata column
check_layer("Bronze", "wwi.bronze.sales_invoices", None)

# 2. SILVER (Staged Sales)
# Note: Silver is often truncated/overwritten per run, so it might ONLY show July or June depending on last run
check_layer("Silver", "wwi.silver.sale_staging", "invoice_date")

# 3. GOLD (Fact Sales - Should have History)
check_layer("Gold", "wwi.gold.fact_sale", "invoice_date_key")

# 4. GOLD (Fact Orders - Should have History)
check_layer("Gold", "wwi.gold.fact_order", "order_date_key")
