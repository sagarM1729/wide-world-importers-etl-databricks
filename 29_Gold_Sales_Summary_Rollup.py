# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# Task 1.1: Source and Target Configuration
SOURCE_FACT = "wwi.gold.fact_sale"
SOURCE_DATE = "wwi.gold.dim_date"
TARGET_ROLLUP = "wwi.gold.sales_summary_rollup"                

print(f"Source Fact: {SOURCE_FACT}")
print(f"Source Date: {SOURCE_DATE}")
print(f"Target: {TARGET_ROLLUP}")


# Task 29.2: Load Fact and Date Dimension Data


# Task 1.2: Load DataFrames
df_fact_sale = spark.table(SOURCE_FACT)
df_dim_date = spark.table(SOURCE_DATE)

print(f"✓ Loaded {df_fact_sale.count()} records from fact_sale")
print(f"✓ Loaded {df_dim_date.count()} records from dim_date")


# COMMAND ----------

# Task 29.3: Create Base Grain Dataset for Aggregation

# Task 1.3: Join fact_sale with dim_date and create temp view
df_sales_base = (df_fact_sale.alias("f")
    .join(df_dim_date.alias("d"), col("f.invoice_date_key") == col("d.date_key"), "inner")
    .select(
        # Date attributes
        col("d.calendar_year"),
        col("d.month").alias("month_number"),
        col("d.month_name").alias("business_month"),
        # Calculate quarter
        ceil(col("d.month") / 3).cast("int").alias("calendar_quarter"),
        # Measures
        col("f.quantity"),
        col("f.total_including_tax"),
        col("f.profit"),
        col("f.wwi_invoice_id"),
        col("f.customer_key")
    )
)

# Create temporary view for reuse
df_sales_base.createOrReplaceTempView("vw_sales_summary_base")

print("✓ Created temporary view: vw_sales_summary_base")



# COMMAND ----------

# Task 29.4: Perform Monthly Sales Aggregation (Base Grain)
# Task 1.4: Monthly Level Aggregation
monthly_rollup = (spark.table("vw_sales_summary_base")
    .groupBy("calendar_year", "calendar_quarter", "business_month")
    .agg(
        sum("quantity").cast("bigint").alias("total_quantity_sold"),
        sum("total_including_tax").cast("decimal(18,2)").alias("total_sales"),
        sum("profit").cast("decimal(18,2)").alias("total_profit"),
        countDistinct("wwi_invoice_id").cast("bigint").alias("number_of_orders"),
        countDistinct("customer_key").cast("bigint").alias("number_of_customers")
    ) 

    # AOV
    .withColumn("avg_order_value", (col("total_sales") / col("number_of_orders")).cast("decimal(18,2)"))
    .withColumn("level", lit("MONTH"))
)

print(f"✓ Monthly aggregation: {monthly_rollup.count()} rows")


# Task 29.5: Generate Sales Rollups (Month → Quarter → Year → Total)


# Task 1.5: QUARTERLY Level Aggregation
quarterly_rollup = (spark.table("vw_sales_summary_base")
    .groupBy("calendar_year", "calendar_quarter")
    .agg(
        sum("quantity").cast("bigint").alias("total_quantity_sold"),
        sum("total_including_tax").cast("decimal(18,2)").alias("total_sales"),
        sum("profit").cast("decimal(18,2)").alias("total_profit"),
        countDistinct("wwi_invoice_id").cast("bigint").alias("number_of_orders"),
        countDistinct("customer_key").cast("bigint").alias("number_of_customers")
    )
    .withColumn("avg_order_value", (col("total_sales") / col("number_of_orders")).cast("decimal(18,2)"))
    .withColumn("business_month", lit(None).cast("string"))
    .withColumn("level", lit("QUARTER"))
)

# Task 1.5: YEARLY Level Aggregation
yearly_rollup = (spark.table("vw_sales_summary_base")
    .groupBy("calendar_year")
    .agg(
        sum("quantity").cast("bigint").alias("total_quantity_sold"),
        sum("total_including_tax").cast("decimal(18,2)").alias("total_sales"),
        sum("profit").cast("decimal(18,2)").alias("total_profit"),
        countDistinct("wwi_invoice_id").cast("bigint").alias("number_of_orders"),
        countDistinct("customer_key").cast("bigint").alias("number_of_customers")
    )
    .withColumn("avg_order_value", (col("total_sales") / col("number_of_orders")).cast("decimal(18,2)"))
    .withColumn("calendar_quarter", lit(None).cast("int"))
    .withColumn("business_month", lit(None).cast("string"))
    .withColumn("level", lit("YEAR"))
)

# Task 1.5: TOTAL Level Aggregation (Grand Total)
total_rollup = (spark.table("vw_sales_summary_base")
    .agg(
        sum("quantity").cast("bigint").alias("total_quantity_sold"),
        sum("total_including_tax").cast("decimal(18,2)").alias("total_sales"),
        sum("profit").cast("decimal(18,2)").alias("total_profit"),
        countDistinct("wwi_invoice_id").cast("bigint").alias("number_of_orders"),
        countDistinct("customer_key").cast("bigint").alias("number_of_customers")
    )
    .withColumn("avg_order_value", (col("total_sales") / col("number_of_orders")).cast("decimal(18,2)"))
    .withColumn("calendar_year", lit(None).cast("int"))
    .withColumn("calendar_quarter", lit(None).cast("int"))
    .withColumn("business_month", lit(None).cast("string"))
    .withColumn("level", lit("TOTAL"))
)

print(f"✓ Quarterly aggregation: {quarterly_rollup.count()} rows")
print(f"✓ Yearly aggregation: {yearly_rollup.count()} rows")
print(f"✓ Total aggregation: {total_rollup.count()} rows")


# COMMAND ----------

# MAGIC %md
# MAGIC Task 29.4: Combine All Rollup Levels

# COMMAND ----------


# Task 29.6: Combine All Rollup Levels

# Task 1.5: Union all rollup levels with consistent schema
columns_order = [
    "calendar_year", "calendar_quarter", "business_month",
    "total_quantity_sold", "total_sales", "total_profit",
    "number_of_orders", "number_of_customers", "avg_order_value", "level"
]

final_rollup = (
    monthly_rollup.select(*columns_order)
    .unionByName(quarterly_rollup.select(*columns_order))
    .unionByName(yearly_rollup.select(*columns_order))
    .unionByName(total_rollup.select(*columns_order))
    .withColumn("created_timestamp", current_timestamp())
    .withColumn("updated_timestamp", current_timestamp())
)

# Create source view for MERGE
final_rollup.createOrReplaceTempView("src_view")

print(f"✓ Combined rollup with {final_rollup.count()} total rows")


# Task 29.7: Load Sales Summary Rollup into Gold Table (MERGE)



# Task 1.6: MERGE into Gold table
target_exists = spark.catalog.tableExists(TARGET_ROLLUP)

if target_exists:
    deltaTable = DeltaTable.forName(spark, TARGET_ROLLUP)
    
    deltaTable.alias("target").merge(
        final_rollup.alias("source"),
        """target.level = source.level 
           AND coalesce(target.calendar_year, -1) = coalesce(source.calendar_year, -1)
           AND coalesce(target.calendar_quarter, -1) = coalesce(source.calendar_quarter, -1)
           AND coalesce(target.business_month, 'NULL') = coalesce(source.business_month, 'NULL')"""
    ).whenMatchedUpdate(set = {
        "total_quantity_sold": "source.total_quantity_sold",
        "total_sales": "source.total_sales",
        "total_profit": "source.total_profit",
        "number_of_orders": "source.number_of_orders",
        "number_of_customers": "source.number_of_customers",
        "avg_order_value": "source.avg_order_value",
        "updated_timestamp": "source.updated_timestamp"
    }).whenNotMatchedInsertAll().execute()
    
    print("✓ MERGE completed")
else:
    final_rollup.write.format("delta").mode("overwrite").saveAsTable(TARGET_ROLLUP)
    print("✓ Initial load completed")


# COMMAND ----------

# Task 29.8: Validation



# Task 1.6: Validation
target_df = spark.table(TARGET_ROLLUP)

print("=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)
print(f"Target Table: {TARGET_ROLLUP}")
print(f"Total Records: {target_df.count()}")
print("-" * 60)
print("Records by Level:")
target_df.groupBy("level").count().orderBy("level").show()
print("=" * 60)
print(" SUCCESS: Sales Summary Rollup table loaded!")

# COMMAND ----------

# MAGIC %md
# MAGIC Task 29.9: Sample Results

# COMMAND ----------

# Display results by level
print("=== TOTAL (Grand Total) ===")
display(spark.table(TARGET_ROLLUP).filter("level = 'TOTAL'"))

# COMMAND ----------

print("=== YEARLY ROLLUP ===")
display(spark.table(TARGET_ROLLUP).filter("level = 'YEAR'").orderBy("calendar_year"))

# COMMAND ----------

print("=== QUARTERLY ROLLUP ===")
display(spark.table(TARGET_ROLLUP).filter("level = 'QUARTER'").orderBy("calendar_year", "calendar_quarter"))

# COMMAND ----------

print("=== MONTHLY ROLLUP ===")
display(spark.table(TARGET_ROLLUP).filter("level = 'MONTH'").orderBy("calendar_year", "calendar_quarter", "business_month"))
