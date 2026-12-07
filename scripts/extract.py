import os
import json
import time
import tempfile
import csv
import boto3
import psycopg2

from datetime import datetime, timezone
from pymongo import MongoClient
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

# S3 configuration
bucket = os.environ["AWS_BUCKET_NAME"]

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["AWS_ENDPOINT_URL"],
    config=Config(s3={"addressing_style": "path"})
)

# Extraction date
date_loaded = os.getenv(
    "DATE_LOADED",
    datetime.now(timezone.utc).strftime("%Y-%m-%d")
)

# Wait for Floci to be ready
for attempt in range(30):
    try:
        buckets = s3.list_buckets()["Buckets"]
        break
    except (BotoCoreError, ClientError):
        if attempt == 29:
            raise
        time.sleep(2)

# Create bucket if it does not exist
if bucket not in [b["Name"] for b in buckets]:
    s3.create_bucket(Bucket=bucket)

print(f"S3 bucket ready: {bucket}")

# Connect to PostgreSQL
conn = psycopg2.connect(
    host="postgres",
    dbname="development",
    user="student",
    password="student"
)

cursor = conn.cursor()

# Connect to MongoDB
client = MongoClient("mongodb://mongo:27017")
db = client["development"]

# Generate extraction manifest
def create_manifest(dataset, source, filename, count):

    manifest = {
        "dataset": dataset,
        "source": source,
        "extraction_timestamp": datetime.now(timezone.utc).isoformat(),
        "date_loaded": date_loaded,
        "filenames": [filename],
        "record_count": count
    }

    key = f"raw/{dataset}/{date_loaded}/manifest.json"

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(manifest, indent=2).encode("utf-8"),
        ContentType="application/json"
    )

    print(f"Manifest created: s3://{bucket}/{key}")

# Extract PostgreSQL tables
def extract_postgres(table, dataset):

    key = f"raw/{dataset}/{date_loaded}/{dataset}.csv"

    with tempfile.TemporaryFile(mode="w+", encoding="utf-8", newline="") as file:

        cursor.copy_expert(
            f"COPY {table} TO STDOUT WITH CSV HEADER",
            file
        )

        file.seek(0)

        reader = csv.reader(file)
        next(reader)
        count = sum(1 for row in reader)

        file.seek(0)

        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=file.read().encode("utf-8")
        )

    print(f"{dataset}: {count:,} rows extracted")
    print(f"Uploaded to s3://{bucket}/{key}")

    return count


# Extract MongoDB documents
def extract_mongo():

    documents = list(db.countries_raw.find())

    key = f"raw/countries/{date_loaded}/countries.json"

    from bson.json_util import dumps

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=dumps(documents).encode("utf-8")
    )

    count = len(documents)

    print(f"countries: {count:,} documents extracted")
    print(f"Uploaded to s3://{bucket}/{key}")

    return count


# Extract all three datasets
print("\nExtracting WDI...")
wdi_count = extract_postgres("wdi_raw", "wdi")

create_manifest(
    "wdi",
    "PostgreSQL: development.wdi_raw",
    "wdi.csv",
    wdi_count
)

print("\nExtracting REST Countries...")
countries_count = extract_mongo()

create_manifest(
    "countries",
    "MongoDB: development.countries_raw",
    "countries.json",
    countries_count
)

print("\nExtracting HDI...")
hdi_count = extract_postgres("hdi_raw", "hdi")

create_manifest(
    "hdi",
    "PostgreSQL: development.hdi_raw",
    "hdi.csv",
    hdi_count
)

# Display extraction counts
print("\n===== EXTRACTION COUNTS =====")
print(f"WDI:            {wdi_count:,} rows")
print(f"REST Countries: {countries_count:,} documents")
print(f"HDI:            {hdi_count:,} rows")
print("=============================")

cursor.close()
conn.close()
client.close()

print("Bronze extraction completed successfully!")