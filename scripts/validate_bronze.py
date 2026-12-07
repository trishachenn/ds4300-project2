import os
import csv
import io
import json
import boto3
import psycopg2

from pymongo import MongoClient
from datetime import datetime, timezone
from botocore.config import Config

# Connect to S3
s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["AWS_ENDPOINT_URL"],
    config=Config(s3={"addressing_style": "path"})
)

bucket = os.environ["AWS_BUCKET_NAME"]
date_loaded = os.getenv(
    "DATE_LOADED",
    datetime.now(timezone.utc).strftime("%Y-%m-%d")
)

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

# Count records in source databases
cursor.execute("SELECT COUNT(*) FROM wdi_raw")
wdi_source = cursor.fetchone()[0]

cursor.execute("SELECT COUNT(*) FROM hdi_raw")
hdi_source = cursor.fetchone()[0]

countries_source = db.countries_raw.count_documents({})


# Count records in S3 CSV files
def count_csv(dataset):

    key = f"raw/{dataset}/{date_loaded}/{dataset}.csv"

    response = s3.get_object(Bucket=bucket, Key=key)

    with io.TextIOWrapper(response["Body"], encoding="utf-8", newline="") as file:
        reader = csv.reader(file)
        next(reader)
        return sum(1 for row in reader)


# Count records in S3 JSON file
def count_json():

    key = f"raw/countries/{date_loaded}/countries.json"

    response = s3.get_object(Bucket=bucket, Key=key)

    documents = json.loads(response["Body"].read())

    return len(documents)


# Read manifest count
def count_manifest(dataset):

    key = f"raw/{dataset}/{date_loaded}/manifest.json"

    response = s3.get_object(Bucket=bucket, Key=key)

    manifest = json.loads(response["Body"].read())

    return manifest["record_count"]


# Compare counts
results = [
    ("WDI", wdi_source, count_csv("wdi"), count_manifest("wdi")),
    ("REST Countries", countries_source, count_json(), count_manifest("countries")),
    ("HDI", hdi_source, count_csv("hdi"), count_manifest("hdi"))
]

print("\n===== BRONZE VALIDATION =====\n")

print(f"{'Dataset':<18}{'Source':>12}{'S3':>12}{'Manifest':>12}{'Status':>10}")
print("-" * 64)

all_passed = True

for name, source, raw, manifest in results:

    passed = source == raw == manifest

    status = "PASS" if passed else "FAIL"

    print(f"{name:<18}{source:>12,}{raw:>12,}{manifest:>12,}{status:>10}")

    if not passed:
        all_passed = False

print("-" * 64)

cursor.close()
conn.close()
client.close()

if all_passed:
    print("\nAll record counts match!")
    print("Bronze validation completed successfully!")
else:
    raise ValueError("Record counts do not match!")
