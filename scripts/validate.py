import os
import json
import boto3

from datetime import datetime, timezone
from spark_config import create_spark
from pyspark.sql import functions as F

spark = create_spark("End-to-End Validation")

s3 = boto3.client("s3")

bucket = os.environ["AWS_BUCKET_NAME"]

date_loaded = os.getenv(
    "DATE_LOADED",
    datetime.now(timezone.utc).strftime("%Y-%m-%d")
)


# ==========================================
# Bronze record counts
# ==========================================

bronze_counts = {}

for dataset in ["wdi", "countries", "hdi"]:

    key = f"raw/{dataset}/{date_loaded}/manifest.json"

    response = s3.get_object(
        Bucket=bucket,
        Key=key
    )

    manifest = json.loads(
        response["Body"].read()
    )

    bronze_counts[dataset] = manifest["record_count"]


# ==========================================
# Silver record counts
# ==========================================

silver_counts = {}

for dataset in ["wdi", "countries", "hdi"]:

    silver_counts[dataset] = spark.table(
        f"lakehouse.silver.{dataset}"
    ).count()


# ==========================================
# Bronze to Silver comparison
# ==========================================

print("\n===== BRONZE TO SILVER COUNT COMPARISON =====")

print(
    f"{'Dataset':<20}"
    f"{'Bronze':>12}"
    f"{'Silver':>12}"
    f"{'Difference':>15}"
)

for dataset in ["wdi", "countries", "hdi"]:

    bronze = bronze_counts[dataset]
    silver = silver_counts[dataset]
    difference = silver - bronze

    print(
        f"{dataset:<20}"
        f"{bronze:>12,}"
        f"{silver:>12,}"
        f"{difference:>15,}"
    )


# ==========================================
# Silver child table counts
# ==========================================

print("\n===== SILVER CHILD TABLE COUNTS =====")

silver_tables = spark.sql(
    "SHOW TABLES IN lakehouse.silver"
).collect()

for table in silver_tables:

    name = table["tableName"]

    if name.startswith("countries_"):

        count = spark.table(
            f"lakehouse.silver.{name}"
        ).count()

        print(f"{name:<35} {count:>10,}")


# ==========================================
# Gold record counts
# ==========================================

gold_counts = {}

gold_names = [
    "country_year_development",
    "gdp_hdi_analysis",
    "regional_internet_hdi"
]

print("\n===== GOLD TABLE COUNTS =====")

for name in gold_names:

    count = spark.table(
        f"lakehouse.gold.{name}"
    ).count()

    gold_counts[name] = count

    print(f"{name:<35} {count:>10,}")


# ==========================================
# Explain record count differences
# ==========================================

print("\n===== RECORD COUNT DIFFERENCES =====")

for dataset in ["wdi", "countries", "hdi"]:

    difference = (
        silver_counts[dataset] -
        bronze_counts[dataset]
    )

    print(f"{dataset}: Bronze to Silver change = {difference:,}")

main_count = gold_counts["country_year_development"]

gdp_count = gold_counts["gdp_hdi_analysis"]

regional_count = gold_counts["regional_internet_hdi"]

print(f"\nFinal integrated country-year records: {main_count:,}")

print(f"GDP-HDI analysis records: {gdp_count:,}")

print(f"Records excluded from GDP-HDI analysis: {main_count - gdp_count:,}")

print(f"Aggregated region-year records: {regional_count:,}")


# ==========================================
# Gold count validation
# ==========================================

main = spark.table(
    "lakehouse.gold.country_year_development"
)

expected_gdp = main.filter(
    F.col("gdp_per_capita").isNotNull() &
    F.col("hdi").isNotNull() &
    F.col("region").isNotNull()
).count()

expected_regional = main.filter(
    F.col("internet_usage").isNotNull() &
    F.col("hdi").isNotNull() &
    F.col("region").isNotNull()
).select(
    "region", "year"
).distinct().count()

assert expected_gdp == gdp_count

assert expected_regional == regional_count

print("\n===== COUNT VALIDATION RESULTS =====")

print("GDP-HDI filtered record count: PASS")
print("Regional aggregation record count: PASS")

print("\nRecord count comparison completed successfully!")

# ==========================================
# Validate Gold table keys
# ==========================================

print("\n===== GOLD KEY VALIDATION =====")

table_keys = {
    "country_year_development": ["country_code", "year"],
    "gdp_hdi_analysis": ["country_code", "year"],
    "regional_internet_hdi": ["region", "year"]
}

all_passed = True

for name, keys in table_keys.items():

    dataframe = spark.table(f"lakehouse.gold.{name}")

    total = dataframe.count()

    # Check for null keys
    null_condition = F.lit(False)

    for key in keys:
        null_condition = null_condition | F.col(key).isNull()

    null_count = dataframe.filter(null_condition).count()

    # Check for duplicate keys
    duplicates = dataframe.groupBy(*keys).count().filter(
        F.col("count") > 1
    )

    duplicate_count = duplicates.count()

    distinct_keys = dataframe.select(*keys).distinct().count()

    passed = (
        total > 0 and
        null_count == 0 and
        duplicate_count == 0 and
        distinct_keys == total
    )

    status = "PASS" if passed else "FAIL"

    print(f"\nTable: {name}")
    print(f"Expected unique keys: {', '.join(keys)}")
    print(f"Total records: {total:,}")
    print(f"Distinct keys: {distinct_keys:,}")
    print(f"Records with null keys: {null_count:,}")
    print(f"Duplicate key groups: {duplicate_count:,}")
    print(f"Validation: {status}")

    if not passed:
        all_passed = False

        if duplicate_count > 0:
            duplicates.show(truncate=False)


print("\n===== GOLD KEY VALIDATION SUMMARY =====")

if not all_passed:
    raise RuntimeError("Gold key validation failed!")

print("All Gold table keys are non-null and unique!")
print("Gold key validation: PASS")

spark.stop()