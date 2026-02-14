# Databricks notebook source
# Notebook Name: 00_Common_Utils
import time
import datetime as dt
import pandas as pd
from pyspark.sql.functions import *
from pyspark.sql.types import *

# 1. Professional Schema Definition
LOGGER_TABLE = "wwi.logger.dq_results"
LOGGER_SCHEMA = StructType([
    StructField("dq_id", StringType(), True),
    StructField("pipeline_run_id", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("column_name", StringType(), True),      
    StructField("dq_type", StringType(), True),          
    StructField("dq_description", StringType(), True),   
    StructField("check_category", StringType(), True),  
    StructField("check_name", StringType(), True),
    StructField("severity", StringType(), True),        
    StructField("total_records", LongType(), True),      
    StructField("failed_records", LongType(), True),    
    StructField("issue_percentage", DoubleType(), True),
    StructField("dq_pass_rate", DoubleType(), True),     
    StructField("check_timestamp", TimestampType(), True)
])

# 2. Execution Logic: Create the table in the 'logger' schema
def init_logger():
    if not spark.catalog.tableExists(LOGGER_TABLE):
        print(f"Creating {LOGGER_TABLE}...")
        spark.sql("CREATE SCHEMA IF NOT EXISTS wwi.logger")
        spark.createDataFrame([], LOGGER_SCHEMA).write \
            .format("delta") \
            .mode("overwrite") \
            .saveAsTable(LOGGER_TABLE)
        print("✓ Logger Table Created Successfully.")
    else:
        print("✓ Logger Table already exists.")

# 3. The Professional Logger Function
def log_dq_result(df, table_name, column_name, dq_type, dq_desc, check_cat, check_name, severity, condition, pipeline_id):
    try:
        total_count = df.count()
        failed_count = df.filter(~condition).count()
        
        issue_pct = float(int((failed_count / total_count) * 10000) / 100) if total_count > 0 else 0.0
        pass_rate = float(100.0 - issue_pct)

        log_data = {
            "dq_id": [f"DQ_{int(time.time())}_{table_name}"],
            "pipeline_run_id": [pipeline_id],
            "table_name": [table_name],
            "column_name": [column_name],
            "dq_type": [dq_type],
            "dq_description": [dq_desc],
            "check_category": [check_cat],
            "check_name": [check_name],
            "severity": [severity],
            "total_records": [int(total_count)],
            "failed_records": [int(failed_count)],
            "issue_percentage": [float(issue_pct)],
            "dq_pass_rate": [float(pass_rate)],
            "check_timestamp": [dt.datetime.now()]
        }

        # Force column order to match the 14-column schema
        spark_df = spark.createDataFrame(pd.DataFrame(log_data))
        ordered_df = spark_df.select([f.name for f in LOGGER_SCHEMA.fields])
        
        ordered_df.write.format("delta").mode("append").saveAsTable(LOGGER_TABLE)
        print(f"✓ Audit Logged: {table_name}.{column_name} | {check_name}")
        return failed_count
    except Exception as e:
        print(f"!!! DQ LOGGING FAILED: {str(e)} !!!")
        return 0

# Run initialization immediately when the notebook is called
init_logger()