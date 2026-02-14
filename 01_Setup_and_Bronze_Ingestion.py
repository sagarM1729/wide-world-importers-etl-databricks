import boto3
import os
import shutil
from pyspark.sql.types import StringType
from pyspark.sql.functions import lit, current_timestamp

# ==============================================================================
# 1. SETUP & CONFIGURATION
# ==============================================================================

spark.sql("CREATE CATALOG IF NOT EXISTS wwi")
spark.sql("USE CATALOG wwi")
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

# Create Volume for staging raw CSV files
spark.sql("CREATE VOLUME IF NOT EXISTS wwi.bronze.raw_data")

print("✓ Catalog, Schemas, and Volume verified.")

dbutils.widgets.text("business_month", "June 2016", "Business Month")
BUSINESS_MONTH = dbutils.widgets.get("business_month")

if not BUSINESS_MONTH:
    dbutils.notebook.exit("Error: business_month is mandatory. Ingestion aborted.")

try:
    MONTH_NAME = BUSINESS_MONTH.split()[0]
except Exception as e:
    print(f"Error parsing business month '{BUSINESS_MONTH}': {e}")
    MONTH_NAME = "July"

AWS_REGION = "eu-north-1"
S3_BUCKET = "wwi-pipeline"
S3_PREFIX = f"WWI_Exports_3Months/{MONTH_NAME}/"

TEMP_DIR = f"/tmp/wwi_bronze_{MONTH_NAME.lower()}/"
VOLUME_PATH = "/Volumes/wwi/bronze/raw_data/"

print("✓ Configuration Set:")
print(f"  - Business Month: {BUSINESS_MONTH}")
print(f"  - Month Name: {MONTH_NAME}")
print(f"  - S3 Path (Initial): s3://{S3_BUCKET}/{S3_PREFIX}")
print(f"  - Local Temp: {TEMP_DIR}")
print(f"  - Volume Path: {VOLUME_PATH}")

# Clean staging volume (SAFE – not the Delta tables)
try:
    print(f"Force cleaning volume staging: {VOLUME_PATH}")
    dbutils.fs.rm(VOLUME_PATH, recurse=True)
    dbutils.fs.mkdirs(VOLUME_PATH)
except Exception as e:
    print(f"⚠ Warning during volume cleanup: {e}")

# ==============================================================================
# 2. INITIALIZE S3 CLIENT
# ==============================================================================

s3_client = boto3.client(
    "s3",
    aws_access_key_id= " "
    aws_secret_access_key=" ",
    region_name=AWS_REGION,
)

print("✓ S3 Client initialized.")

try:
    # ==============================================================================
    # 3. LIST FILES FROM S3
    # ==============================================================================
    files = []
    root_prefix = "WWI_Exports_3Months/"
    print(f"Checking folders in {S3_BUCKET}/{root_prefix}...")

    try:
        response = s3_client.list_objects_v2(
            Bucket=S3_BUCKET, Prefix=root_prefix, Delimiter="/"
        )
        available_folders = [p["Prefix"] for p in response.get("CommonPrefixes", [])]
        folder_map = {f.split("/")[-2].lower(): f for f in available_folders}
        target_key = MONTH_NAME.lower()

        if target_key in folder_map:
            S3_PREFIX = folder_map[target_key]
            print(f"✓ Found matching S3 Folder: {S3_PREFIX}")
        else:
            print(f"⚠ Folder for '{MONTH_NAME}' not found. Available: {list(folder_map.keys())}")
    except Exception as e:
        print(f"⚠ Could not list root folders: {e}. Using default prefix.")

    paginator = s3_client.get_paginator("list_objects_v2")

    print(f"Listing files in {S3_BUCKET}/{S3_PREFIX}...")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=S3_PREFIX):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".csv"):
                files.append(key)

    if not files:
        raise ValueError(f"NO FILES FOUND in {S3_PREFIX}.")

    print(f"✓ Found {len(files)} CSV files.")

    # ==============================================================================
    # 4. DOWNLOAD TO TEMP & MOVE TO VOLUME
    # ==============================================================================
    if os.path.exists(TEMP_DIR):
        shutil.rmtree(TEMP_DIR)
    os.makedirs(TEMP_DIR, exist_ok=True)
    print(f"✓ Cleaned local temp dir: {TEMP_DIR}")

    print("Downloading files from S3 to temp...")
    for s3_key in files:
        file_name = os.path.basename(s3_key)
        local_file_path = os.path.join(TEMP_DIR, file_name)
        s3_client.download_file(S3_BUCKET, s3_key, local_file_path)
    print("✓ Download complete.")

    print("Moving files to Volume...")
    for filename in os.listdir(TEMP_DIR):
        if filename.endswith(".csv"):
            shutil.copy2(
                os.path.join(TEMP_DIR, filename),
                os.path.join(VOLUME_PATH, filename),
            )
    print("✓ Files moved to Volume staging.")

    # ==============================================================================
    # 5. INGEST TO BRONZE – ALL STRING, PARTITION OVERWRITE
    # ==============================================================================

    print("\nIngesting to Bronze Delta Tables...")
    volume_files = [f for f in os.listdir(VOLUME_PATH) if f.endswith(".csv")]

    for filename in volume_files:
        raw_name = filename.lower().replace(".csv", "")
        table_name = (
            raw_name.replace("_june", "")
            .replace("_july", "")
            .replace("_august", "")
        )

        file_path = os.path.join(VOLUME_PATH, filename)

        try:
            df = (
                spark.read.format("csv")
                .option("header", "true")
                .option("inferSchema", "false")   # ← no type guessing
                .load(file_path)
            )

            # force all columns to STRING
            for c in df.columns:
                df = df.withColumn(c, df[c].cast(StringType()))

            df_final = (
                df.withColumn("ingestion_timestamp", current_timestamp())
                  .withColumn("business_month", lit(BUSINESS_MONTH))
            )

            # If table does not exist, create as partitioned by business_month
            if not spark.catalog.tableExists(f"wwi.bronze.{table_name}"):
                (df_final
                 .write
                 .format("delta")
                 .mode("overwrite")                      # first time create
                 .partitionBy("business_month")
                 .saveAsTable(f"wwi.bronze.{table_name}"))
                print(f"  ✓ Created new Bronze table: wwi.bronze.{table_name}")
            else:
                # Professional: overwrite only this month's partition
                (df_final
                 .write
                 .format("delta")
                 .mode("overwrite")
                 .option("replaceWhere", f"business_month = '{BUSINESS_MONTH}'")
                 .saveAsTable(f"wwi.bronze.{table_name}"))
                print(f"  ✓ Overwrote partition business_month='{BUSINESS_MONTH}' in wwi.bronze.{table_name}")

        except Exception as e:
            print(f"  ✗ FAILED {table_name}: {e}")
            raise

    print("\n" + "=" * 80)
    print(" BRONZE INGESTION COMPLETE")
    print("=" * 80)

except Exception as fatal_error:
    print(f"\nCRITICAL FAILURE IN BRONZE INGESTION: {fatal_error}")
    import traceback
    traceback.print_exc()
    raise fatal_error

print("\n" + "=" * 80)
print(" BRONZE INGESTION COMPLETE")
print("=" * 80)
