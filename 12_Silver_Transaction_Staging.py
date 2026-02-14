# Databricks notebook source
# MAGIC %run ./00_Common_Utils

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 12.2 - 12.4: Setup & Audit Integration

# COMMAND ----------

# Task 12.2: Environment Setup
import time
from pyspark.sql.functions import *

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

# Task 12.3: Mandatory Guardrail
if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Staging aborted.")

# Task 12.4: Generate Unique Run ID
PIPELINE_RUN_ID = f"RUN_{int(time.time())}"

# COMMAND ----------

# MAGIC %md
# MAGIC Tasks 12.5 - 12.7: Multi-Table Join & Standardization

# COMMAND ----------

# =============================================================================
# STEP 1: Load Bronze Sources
# =============================================================================
cust_trans_raw = spark.table("wwi.bronze.sales_customertransactions").filter(col("business_month") == BUSINESS_MONTH)
supp_trans_raw = spark.table("wwi.bronze.purchasing_suppliertransactions").filter(col("business_month") == BUSINESS_MONTH)
customers_raw = spark.table("wwi.bronze.sales_customers").filter(col("business_month") == BUSINESS_MONTH)

print(f"✓ Loaded Bronze data for {BUSINESS_MONTH}")

# =============================================================================
# STEP 2: STANDARDIZE FIRST
# =============================================================================
cust_trans_standardized = cust_trans_raw.select(
    col("CustomerTransactionID").cast("int").alias("wwi_customer_transaction_id"),
    col("CustomerID").cast("int").alias("wwi_customer_id"),
    col("TransactionTypeID").cast("int").alias("wwi_transaction_type_id"),
    col("InvoiceID").cast("double").alias("wwi_invoice_id"),
    col("PaymentMethodID").cast("int").alias("wwi_payment_method_id"),
    coalesce(
        try_to_timestamp(regexp_replace(col("TransactionDate"), "T", " "), lit("yyyy-MM-dd HH:mm:ss")),
        try_to_timestamp(col("TransactionDate"), lit("dd-MM-yyyy HH:mm:ss")),
        try_to_timestamp(col("TransactionDate"), lit("yyyy-MM-dd")),
        try_to_timestamp(col("TransactionDate"), lit("dd-MM-yyyy"))
    ).alias("transaction_date"),
    col("AmountExcludingTax").cast("decimal(18,2)").alias("total_excluding_tax"),
    col("TaxAmount").cast("decimal(18,2)").alias("tax_amount"),
    col("TransactionAmount").cast("decimal(18,2)").alias("total_including_tax"),
    col("OutstandingBalance").cast("decimal(18,2)").alias("outstanding_balance"),
    col("IsFinalized").cast("boolean").alias("is_finalized")
)

supp_trans_standardized = supp_trans_raw.select(
    col("SupplierTransactionID").cast("int").alias("wwi_supplier_transaction_id"),
    col("SupplierID").cast("int").alias("wwi_supplier_id"),
    col("TransactionTypeID").cast("int").alias("wwi_transaction_type_id"),
    col("PurchaseOrderID").cast("int").alias("wwi_purchase_order_id"),
    col("PaymentMethodID").cast("int").alias("wwi_payment_method_id"),
    col("SupplierInvoiceNumber").cast("string").alias("supplier_invoice_number"),
    coalesce(
        try_to_timestamp(regexp_replace(col("TransactionDate"), "T", " "), lit("yyyy-MM-dd HH:mm:ss")),
        try_to_timestamp(col("TransactionDate"), lit("dd-MM-yyyy HH:mm:ss")),
        try_to_timestamp(col("TransactionDate"), lit("yyyy-MM-dd")),
        try_to_timestamp(col("TransactionDate"), lit("dd-MM-yyyy"))
    ).alias("transaction_date"),
    col("AmountExcludingTax").cast("decimal(18,2)").alias("total_excluding_tax"),
    col("TaxAmount").cast("decimal(18,2)").alias("tax_amount"),
    col("TransactionAmount").cast("decimal(18,2)").alias("total_including_tax"),
    col("OutstandingBalance").cast("decimal(18,2)").alias("outstanding_balance"),
    col("IsFinalized").cast("boolean").alias("is_finalized")
)

customers_standardized = customers_raw.select(
    col("CustomerID").cast("int").alias("wwi_customer_id"),
    col("BillToCustomerID").cast("int").alias("wwi_bill_to_customer_id")
)

print("✓ Standardized all tables")

# =============================================================================
# STEP 2.5: REMOVE DUPLICATES FROM LOOKUPS (Task 1.8)
# =============================================================================
customers_standardized = customers_standardized.dropDuplicates(["wwi_customer_id"])

print("✓ Removed duplicates from lookup tables (customers)")

# =============================================================================
# STEP 3: RUN DQ CHECKS & LOG METADATA
# =============================================================================
log_dq_result(cust_trans_standardized, "transaction_staging", "total_including_tax", "Validity", 
              "Transaction Amount Not Null", "Critical", "NotNull", "High", 
              col("total_including_tax").isNotNull(), PIPELINE_RUN_ID)

log_dq_result(cust_trans_standardized, "transaction_staging", "transaction_date", "Completeness", 
              "Transaction Date Parsed Successfully", "Critical", "NotNull", "High", 
              col("transaction_date").isNotNull(), PIPELINE_RUN_ID)

print("✓ DQ checks logged")

# =============================================================================
# STEP 4: FILTER OUT BAD RECORDS
# =============================================================================
cust_trans_clean = cust_trans_standardized.filter(
    (col("total_including_tax").isNotNull()) &
    (col("transaction_date").isNotNull())
)

supp_trans_clean = supp_trans_standardized.filter(
    col("transaction_date").isNotNull()
)

bad_cust = cust_trans_standardized.count() - cust_trans_clean.count()
bad_supp = supp_trans_standardized.count() - supp_trans_clean.count()
print(f"✓ Filtered bad customer trans: {bad_cust}, supplier trans: {bad_supp}")

# =============================================================================
# STEP 5: PERFORM JOINS ON CLEAN DATA ONLY
# =============================================================================
# Enrich Customer Transactions
cust_enriched = (cust_trans_clean.alias("ct")
    .join(customers_standardized.alias("c"), col("ct.wwi_customer_id") == col("c.wwi_customer_id"), "left")
    .select(
        lit("Customer").alias("transaction_source"),
        col("ct.wwi_customer_transaction_id").alias("wwi_transaction_id"),
        col("ct.wwi_customer_id"),
        col("c.wwi_bill_to_customer_id"),
        col("ct.wwi_transaction_type_id"),
        col("ct.wwi_invoice_id"),
        col("ct.wwi_payment_method_id"),
        col("ct.transaction_date"),
        col("ct.total_excluding_tax"),
        col("ct.tax_amount"),
        col("ct.total_including_tax"),
        col("ct.outstanding_balance"),
        col("ct.is_finalized"),
        lit(None).cast("int").alias("wwi_supplier_id"),
        lit(None).cast("int").alias("wwi_purchase_order_id"),
        lit(None).cast("string").alias("supplier_invoice_number")
    )
)

# Prepare Supplier Transactions
supp_enriched = (supp_trans_clean.alias("st")
    .select(
        lit("Supplier").alias("transaction_source"),
        col("st.wwi_supplier_transaction_id").alias("wwi_transaction_id"),
        lit(None).cast("int").alias("wwi_customer_id"),
        lit(None).cast("int").alias("wwi_bill_to_customer_id"),
        col("st.wwi_transaction_type_id"),
        lit(None).cast("double").alias("wwi_invoice_id"),
        col("st.wwi_payment_method_id"),
        col("st.transaction_date"),
        col("st.total_excluding_tax"),
        col("st.tax_amount"),
        col("st.total_including_tax"),
        col("st.outstanding_balance"),
        col("st.is_finalized"),
        col("st.wwi_supplier_id"),
        col("st.wwi_purchase_order_id"),
        col("st.supplier_invoice_number")
    )
)

# UNION
transaction_staging = (cust_enriched.unionByName(supp_enriched)
    .withColumn("business_month", lit(BUSINESS_MONTH))
    .withColumn("created_timestamp", current_timestamp())
    .withColumn("last_updated_timestamp", current_timestamp())
    .withColumn("pipeline_run_id", lit(PIPELINE_RUN_ID))
)

print("✓ Joins completed on clean data only")

# =============================================================================
# STEP 5.1: DISPLAY JOINED SAMPLE DATA (Task 1.9)
# =============================================================================
print("Sample joined data (customer + supplier transactions):")
transaction_staging.select(
    "transaction_source", "wwi_transaction_id", "wwi_customer_id", 
    "wwi_supplier_id", "total_including_tax", "is_finalized"
).show(5, truncate=False)

# =============================================================================
# STEP 5.5: POST-JOIN DATA QUALITY CHECKS
# =============================================================================

# Check 1: Data Completeness
total_raw_trans = spark.table("wwi.bronze.purchasing_suppliertransactions").filter(col("business_month") == BUSINESS_MONTH).count()
total_raw_cust = spark.table("wwi.bronze.sales_customertransactions").filter(col("business_month") == BUSINESS_MONTH).count()
total_raw = total_raw_trans + total_raw_cust
total_clean = transaction_staging.count()

print("Data Quality Summary:")
print(f"   - Total Raw Supplier Transactions: {total_raw_trans}")
print(f"   - Total Raw Customer Transactions: {total_raw_cust}")
print(f"   - Total Combined Records: {total_raw}")
print(f"   - Clean Records After Union: {total_clean}")

# Check 2: Count Stability
pre_union_count = total_raw
post_union_count = transaction_staging.count()
row_difference = post_union_count - pre_union_count

print("Post-Union Count Stability Check:")
print(f"   - Records Before Union: {pre_union_count}")
print(f"   - Records After Union: {post_union_count}")
print(f"   - Row Difference: {row_difference}")

if row_difference != 0:
    print(f"   - WARNING: Union changed row count by {row_difference}")
else:
    print("   - PASS: No row loss or multiplication")

# Check 3: Schema Validation
expected_columns = [
    "transaction_source", "wwi_transaction_id", "wwi_customer_id",
    "wwi_bill_to_customer_id", "wwi_supplier_id", "wwi_transaction_type_id",
    "wwi_invoice_id", "wwi_purchase_order_id", "wwi_payment_method_id",
    "supplier_invoice_number", "transaction_date", "total_excluding_tax",
    "tax_amount", "total_including_tax", "outstanding_balance",
    "is_finalized", "business_month", "created_timestamp",
    "last_updated_timestamp", "pipeline_run_id"
]

actual_columns = transaction_staging.columns
missing_cols = set(expected_columns) - set(actual_columns)
extra_cols = set(actual_columns) - set(expected_columns)

print("Post-Union Schema Validation:")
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
transaction_staging = transaction_staging.dropDuplicates(["transaction_source", "wwi_transaction_id"])

# Create temp view for MERGE source
transaction_staging.createOrReplaceTempView("transaction_staging_temp")

spark.sql("""
    CREATE TABLE IF NOT EXISTS wwi.silver.transaction_staging (
        transaction_source STRING,
        wwi_transaction_id INT,
        wwi_customer_id INT,
        wwi_bill_to_customer_id INT,
        wwi_supplier_id INT,
        wwi_transaction_type_id INT,
        wwi_invoice_id DOUBLE,
        wwi_purchase_order_id INT,
        wwi_payment_method_id INT,
        supplier_invoice_number STRING,
        transaction_date TIMESTAMP,
        total_excluding_tax DECIMAL(18,2),
        tax_amount DECIMAL(18,2),
        total_including_tax DECIMAL(18,2),
        outstanding_balance DECIMAL(18,2),
        is_finalized BOOLEAN,
        business_month STRING,
        created_timestamp TIMESTAMP,
        last_updated_timestamp TIMESTAMP,
        pipeline_run_id STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO wwi.silver.transaction_staging AS target
    USING transaction_staging_temp AS source
    ON target.transaction_source = source.transaction_source 
       AND target.wwi_transaction_id = source.wwi_transaction_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

final_count = spark.table("wwi.silver.transaction_staging").count()
print(f" SUCCESS: wwi.silver.transaction_staging merged with {final_count} CLEAN records using SCD Type 1")
print(f" MERGE LOGIC: UPDATE existing + INSERT new based on transaction_source + wwi_transaction_id")
print(f" NO BAD DATA STORED - All DQ failures exist only in metadata logs")