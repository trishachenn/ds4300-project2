import os

from datetime import datetime, timezone
from spark_config import create_spark
from schemas import wdi_schema, countries_schema, hdi_schema
from pyspark.sql import functions as F

spark = create_spark("Record Tracing")

bucket = os.environ["AWS_BUCKET_NAME"]

date_loaded = os.getenv(
    "DATE_LOADED",
    datetime.now(timezone.utc).strftime("%Y-%m-%d")
)

codes = ["DEU", "IND", "USA"]

indicators = [
    "NY.GDP.PCAP.KD",
    "IT.NET.USER.ZS"
]

# ==========================================
# Read Bronze records
# ==========================================

wdi = spark.read.schema(wdi_schema).option(
    "header", "true"
).option(
    "multiLine", "true"
).csv(
    f"s3a://{bucket}/raw/wdi/{date_loaded}/wdi.csv"
)

hdi = spark.read.schema(hdi_schema).option(
    "header", "true"
).option(
    "multiLine", "true"
).csv(
    f"s3a://{bucket}/raw/hdi/{date_loaded}/hdi.csv"
)

countries = spark.read.schema(countries_schema).option(
    "multiLine", "true"
).json(
    f"s3a://{bucket}/raw/countries/{date_loaded}/countries.json"
)


# ==========================================
# Trace Bronze WDI records
# ==========================================

print("\n===== BRONZE WDI RECORDS =====")

wdi.filter(
    F.col("Country Code").isin(codes) &
    F.col("Indicator Code").isin(indicators)
).select(
    "Country Code",
    "Indicator Code",
    "2023"
).orderBy(
    "Country Code",
    "Indicator Code"
).show(truncate=False)


# ==========================================
# Trace Bronze HDI records
# ==========================================

print("\n===== BRONZE HDI RECORDS =====")

hdi.filter(
    F.col("Code").isin(codes) &
    (F.col("Year") == 2023)
).select(
    "Entity",
    "Code",
    "Year",
    "Human Development Index"
).orderBy(
    "Code"
).show(truncate=False)


# ==========================================
# Trace Bronze REST Countries records
# ==========================================

print("\n===== BRONZE REST COUNTRIES RECORDS =====")

countries.filter(
    F.col("codes.alpha_3").isin(codes)
).select(
    F.col("names.common").alias("country_name"),
    F.col("codes.alpha_3").alias("country_code"),
    "region"
).orderBy(
    "country_code"
).show(truncate=False)

print("\nBronze record tracing completed!")

# ==========================================
# Trace Silver records
# ==========================================

silver_wdi = spark.table("lakehouse.silver.wdi")
silver_hdi = spark.table("lakehouse.silver.hdi")
silver_countries = spark.table("lakehouse.silver.countries")

print("\n===== SILVER WDI RECORDS =====")

silver_wdi.filter(
    F.col("country_code").isin(codes) &
    F.col("indicator_code").isin(indicators)
).select(
    "country_code",
    "indicator_code",
    "2023"
).orderBy(
    "country_code",
    "indicator_code"
).show(truncate=False)


print("\n===== SILVER HDI RECORDS =====")

silver_hdi.filter(
    F.col("country_code").isin(codes) &
    (F.col("year") == 2023)
).select(
    "country_name",
    "country_code",
    "year",
    "hdi"
).orderBy(
    "country_code"
).show(truncate=False)


print("\n===== SILVER REST COUNTRIES RECORDS =====")

silver_countries.filter(
    F.col("country_code").isin(codes)
).select(
    "country_name",
    "country_code",
    "region"
).orderBy(
    "country_code"
).show(truncate=False)


# ==========================================
# Trace Gold records
# ==========================================

gold = spark.table(
    "lakehouse.gold.country_year_development"
)

print("\n===== GOLD INTEGRATED RECORDS =====")

gold.filter(
    F.col("country_code").isin(codes) &
    (F.col("year") == 2023)
).select(
    "country_code",
    "country_name",
    "year",
    "gdp_per_capita",
    "internet_usage",
    "hdi",
    "region"
).orderBy(
    "country_code"
).show(truncate=False)

print("\nRecord tracing completed for all three layers!")

spark.stop()