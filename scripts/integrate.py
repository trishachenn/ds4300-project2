from spark_config import create_spark
from pyspark.sql import functions as F

# Start Spark
spark = create_spark("Gold Integration")

# Read Silver Iceberg tables
wdi = spark.table("lakehouse.silver.wdi")
countries = spark.table("lakehouse.silver.countries")
hdi = spark.table("lakehouse.silver.hdi")

# Display Silver record counts
print("\n===== SILVER INPUT COUNTS =====")

print(f"WDI: {wdi.count():,}")
print(f"REST Countries: {countries.count():,}")
print(f"HDI: {hdi.count():,}")

# Identify required WDI indicators
indicator_codes = [
    "NY.GDP.PCAP.KD",
    "IT.NET.USER.ZS"
]

wdi_selected = wdi.filter(
    F.col("indicator_code").isin(indicator_codes)
)

# Verify indicator names and codes
print("\n===== SELECTED WDI INDICATORS =====")

wdi_selected.select(
    "indicator_code",
    "indicator_name"
).distinct().show(truncate=False)

# Count records for each indicator
print("\n===== WDI INDICATOR COUNTS =====")

wdi_selected.groupBy(
    "indicator_code",
    "indicator_name"
).count().show(truncate=False)

# Check available HDI years
print("\n===== HDI YEAR RANGE =====")

hdi.select(
    F.min("year").alias("earliest_year"),
    F.max("year").alias("latest_year")
).show()

# Display sample WDI values
print("\n===== SELECTED WDI SAMPLE =====")

wdi_selected.select(
    "country_name",
    "country_code",
    "indicator_code",
    "2020",
    "2021",
    "2022",
    "2023"
).show(10, truncate=False)

# ==========================================
# Convert WDI from wide to long format
# ==========================================

# Use the overlapping HDI year range
year_columns = [
    str(year) for year in range(1990, 2024)
]

wdi_long = wdi_selected.unpivot(
    ids=[
        "country_code",
        "country_name",
        "indicator_code"
    ],
    values=year_columns,
    variableColumnName="year",
    valueColumnName="indicator_value"
)

# Convert year from string to integer
wdi_long = wdi_long.withColumn(
    "year",
    F.col("year").cast("integer")
)

print("\n===== WDI LONG FORMAT =====")

print(f"Records: {wdi_long.count():,}")

wdi_long.printSchema()

wdi_long.show(10, truncate=False)


# ==========================================
# Validate missing indicator values
# ==========================================

print("\n===== WDI MISSING VALUES =====")

wdi_long.groupBy("indicator_code").agg(
    F.count("*").alias("total_records"),
    F.count("indicator_value").alias("non_null_values"),
    F.sum(
        F.col("indicator_value").isNull().cast("integer")
    ).alias("missing_values")
).show(truncate=False)


# ==========================================
# Pivot indicators into separate columns
# ==========================================

wdi_prepared = (
    wdi_long
    .groupBy("country_code", "year")
    .pivot("indicator_code", indicator_codes)
    .agg(F.first("indicator_value"))
    .withColumnRenamed(
        "NY.GDP.PCAP.KD", "gdp_per_capita"
    )
    .withColumnRenamed(
        "IT.NET.USER.ZS", "internet_usage"
    )
)

print("\n===== INTEGRATION-READY WDI =====")

print(f"Records: {wdi_prepared.count():,}")

wdi_prepared.printSchema()

wdi_prepared.orderBy(
    "country_code", "year"
).show(10, truncate=False)


# ==========================================
# Validate country-year uniqueness
# ==========================================

wdi_duplicate_keys = (
    wdi_prepared
    .groupBy("country_code", "year")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("\n===== WDI COUNTRY-YEAR VALIDATION =====")

print(f"Duplicate country-year keys: {wdi_duplicate_keys}")

if wdi_duplicate_keys != 0:
    raise RuntimeError("Duplicate WDI country-year keys")


# ==========================================
# Check indicator availability
# ==========================================

print("\n===== WDI INDICATOR AVAILABILITY =====")

wdi_prepared.agg(
    F.count("*").alias("total_records"),
    F.count("gdp_per_capita").alias("gdp_available"),
    F.count("internet_usage").alias("internet_available"),
    F.sum(
        (
            F.col("gdp_per_capita").isNotNull() &
            F.col("internet_usage").isNotNull()
        ).cast("integer")
    ).alias("both_available")
).show(truncate=False)

print("\nWDI preparation completed successfully!")

# ==========================================
# Prepare HDI for integration
# ==========================================

hdi_invalid = hdi.filter(
    F.col("country_code").isNull() |
    ~F.col("country_code").rlike("^[A-Z]{3}$")
)

hdi_prepared = hdi.filter(
    F.col("country_code").rlike("^[A-Z]{3}$")
).select(
    "country_code",
    "year",
    "hdi"
)

print("\n===== HDI PREPARATION =====")

print(f"Original HDI records: {hdi.count():,}")
print(f"Excluded HDI records: {hdi_invalid.count():,}")
print(f"Prepared HDI records: {hdi_prepared.count():,}")

print("\n===== EXCLUDED HDI ENTITIES =====")

hdi_invalid.select(
    "country_name",
    "country_code"
).distinct().show(50, truncate=False)

print("\n===== PREPARED HDI SAMPLE =====")

hdi_prepared.orderBy(
    "country_code", "year"
).show(10, truncate=False)


# ==========================================
# Prepare REST Countries for integration
# ==========================================

countries_invalid = countries.filter(
    F.col("country_code").isNull() |
    ~F.col("country_code").rlike("^[A-Z]{3}$")
)

countries_prepared = countries.filter(
    F.col("country_code").rlike("^[A-Z]{3}$")
).select(
    "country_code",
    "country_name",
    "region",
    "subregion"
)

print("\n===== REST COUNTRIES PREPARATION =====")

print(f"Original country records: {countries.count():,}")
print(f"Excluded country records: {countries_invalid.count():,}")
print(f"Prepared country records: {countries_prepared.count():,}")

print("\n===== EXCLUDED COUNTRIES =====")

countries_invalid.select(
    "country_name",
    "country_code"
).show(truncate=False)

print("\n===== PREPARED COUNTRIES SAMPLE =====")

countries_prepared.orderBy(
    "country_code"
).show(10, truncate=False)


# ==========================================
# Validate integration keys
# ==========================================

hdi_duplicate_keys = (
    hdi_prepared
    .groupBy("country_code", "year")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

countries_duplicate_keys = (
    countries_prepared
    .groupBy("country_code")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("\n===== INTEGRATION KEY VALIDATION =====")

print(f"WDI duplicate keys: {wdi_duplicate_keys}")
print(f"HDI duplicate keys: {hdi_duplicate_keys}")
print(f"REST Countries duplicate keys: {countries_duplicate_keys}")

if (
    wdi_duplicate_keys != 0 or
    hdi_duplicate_keys != 0 or
    countries_duplicate_keys != 0
):
    raise RuntimeError("Duplicate integration keys detected")


# ==========================================
# Display prepared dataset counts
# ==========================================

print("\n===== PREPARED DATASET SUMMARY =====")

print(f"WDI: {wdi_prepared.count():,}")
print(f"HDI: {hdi_prepared.count():,}")
print(f"REST Countries: {countries_prepared.count():,}")

print("\nAll three datasets prepared successfully!")

# ==========================================
# Join 1: WDI and HDI unmatched records
# ==========================================

join_keys = ["country_code", "year"]

wdi_unmatched = wdi_prepared.join(
    hdi_prepared,
    join_keys,
    "left_anti"
)

hdi_unmatched = hdi_prepared.join(
    wdi_prepared,
    join_keys,
    "left_anti"
)

wdi_hdi = wdi_prepared.join(
    hdi_prepared,
    join_keys,
    "inner"
)

print("\n===== JOIN 1: WDI AND HDI =====")

print(f"WDI input records: {wdi_prepared.count():,}")
print(f"HDI input records: {hdi_prepared.count():,}")
print(f"Unmatched WDI records: {wdi_unmatched.count():,}")
print(f"Unmatched HDI records: {hdi_unmatched.count():,}")
print(f"Matched records: {wdi_hdi.count():,}")

print("\n===== UNMATCHED WDI COUNTRY CODES =====")

wdi_unmatched.groupBy(
    "country_code"
).count().orderBy(
    F.desc("count"), "country_code"
).show(50, truncate=False)

print("\n===== UNMATCHED HDI COUNTRY CODES =====")

hdi_unmatched.groupBy(
    "country_code"
).count().orderBy(
    F.desc("count"), "country_code"
).show(50, truncate=False)


# ==========================================
# Join 2: WDI-HDI and REST Countries
# ==========================================

wdi_hdi_unmatched = wdi_hdi.join(
    countries_prepared,
    "country_code",
    "left_anti"
)

countries_unmatched = countries_prepared.join(
    wdi_hdi,
    "country_code",
    "left_anti"
)

integrated = wdi_hdi.join(
    countries_prepared,
    "country_code",
    "inner"
)

print("\n===== JOIN 2: WDI-HDI AND REST COUNTRIES =====")

print(f"WDI-HDI input records: {wdi_hdi.count():,}")
print(f"REST Countries input records: {countries_prepared.count():,}")

print(f"Unmatched WDI-HDI records: {wdi_hdi_unmatched.count():,}")
print(f"Unmatched REST Countries records: {countries_unmatched.count():,}")

print(f"Final matched country-year records: {integrated.count():,}")

print("\n===== UNMATCHED WDI-HDI COUNTRY CODES =====")

wdi_hdi_unmatched.groupBy(
    "country_code"
).count().orderBy(
    F.desc("count"), "country_code"
).show(50, truncate=False)

print("\n===== UNMATCHED REST COUNTRIES =====")

countries_unmatched.select(
    "country_code",
    "country_name",
    "region"
).orderBy(
    "country_code"
).show(100, truncate=False)


# ==========================================
# Validate join record accounting
# ==========================================

assert wdi_prepared.count() == (
    wdi_unmatched.count() + wdi_hdi.count()
)

assert hdi_prepared.count() == (
    hdi_unmatched.count() + wdi_hdi.count()
)

assert wdi_hdi.count() == (
    wdi_hdi_unmatched.count() + integrated.count()
)

matched_countries = integrated.select(
    "country_code"
).distinct().count()

assert countries_prepared.count() == (
    countries_unmatched.count() + matched_countries
)

print("\n===== JOIN ACCOUNTING VALIDATION =====")

print("WDI record accounting: PASS")
print("HDI record accounting: PASS")
print("WDI-HDI record accounting: PASS")
print("REST Countries record accounting: PASS")

print(f"Distinct matched countries: {matched_countries:,}")


# ==========================================
# Display overall integration summary
# ==========================================

print("\n===== OVERALL INTEGRATION SUMMARY =====")

print(f"HDI records excluded before joins: {hdi_invalid.count():,}")
print(f"Country records excluded before joins: {countries_invalid.count():,}")

print(f"WDI records unmatched: {wdi_unmatched.count():,}")
print(f"HDI records unmatched: {hdi_unmatched.count():,}")

print(f"WDI-HDI records unmatched: {wdi_hdi_unmatched.count():,}")
print(f"REST Countries records unmatched: {countries_unmatched.count():,}")

print(f"Final integrated records: {integrated.count():,}")
print(f"Final distinct countries: {matched_countries:,}")

print("\nUnmatched record analysis completed successfully!")

# ==========================================
# Display final integrated dataset
# ==========================================

integrated = integrated.select(
    "country_code",
    "country_name",
    "year",
    "region",
    "subregion",
    "gdp_per_capita",
    "internet_usage",
    "hdi"
)

print("\n===== FINAL JOINED DATASET =====")

print(f"Total joined records: {integrated.count():,}")

print(f"Distinct countries: {matched_countries:,}")

print("WDI-HDI join keys: country_code, year")
print("REST Countries join key: country_code")

integrated.filter(
    F.col("year") == 2023
).orderBy(
    "country_code"
).show(15, truncate=False)

print("\nAll three datasets joined successfully!")

# ==========================================
# Create curated Gold datasets
# ==========================================

country_year_development = integrated

# Business Question 1: GDP and HDI
gdp_hdi_analysis = (
    country_year_development
    .filter(
        F.col("gdp_per_capita").isNotNull() &
        F.col("hdi").isNotNull() &
        F.col("region").isNotNull()
    )
    .select(
        "country_code",
        "country_name",
        "year",
        "region",
        "subregion",
        "gdp_per_capita",
        "hdi"
    )
)

# Business Question 2: Internet usage and HDI
regional_internet_hdi = (
    country_year_development
    .filter(
        F.col("internet_usage").isNotNull() &
        F.col("hdi").isNotNull() &
        F.col("region").isNotNull()
    )
    .groupBy("region", "year")
    .agg(
        F.avg("internet_usage").alias("avg_internet_usage"),
        F.avg("hdi").alias("avg_hdi"),
        F.countDistinct("country_code").alias("country_count")
    )
)


# ==========================================
# Write Gold Iceberg tables
# ==========================================

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

gold_tables = {
    "country_year_development": country_year_development,
    "gdp_hdi_analysis": gdp_hdi_analysis,
    "regional_internet_hdi": regional_internet_hdi
}

for name, dataframe in gold_tables.items():

    table_name = f"lakehouse.gold.{name}"

    print(f"\nWriting {table_name}...")

    dataframe.writeTo(table_name).using(
        "iceberg"
    ).createOrReplace()

    print(f"Successfully wrote {table_name}")


# ==========================================
# Display Gold Iceberg tables
# ==========================================

print("\n===== GOLD ICEBERG TABLES =====")

spark.sql(
    "SHOW TABLES IN lakehouse.gold"
).show(truncate=False)


# ==========================================
# Validate Gold table record counts
# ==========================================

print("\n===== GOLD TABLE COUNT VALIDATION =====")

for name, dataframe in gold_tables.items():

    expected = dataframe.count()

    actual = spark.table(
        f"lakehouse.gold.{name}"
    ).count()

    status = "PASS" if expected == actual else "FAIL"

    print(
        f"{name:<30} "
        f"Expected: {expected:<8,} "
        f"Actual: {actual:<8,} "
        f"{status}"
    )

    if expected != actual:
        raise RuntimeError(
            f"Record count mismatch: {name}"
        )


# ==========================================
# Display curated table samples
# ==========================================

print("\n===== GDP AND HDI ANALYSIS: 2023 =====")

spark.table(
    "lakehouse.gold.gdp_hdi_analysis"
).filter(
    F.col("year") == 2023
).orderBy(
    F.desc("hdi")
).show(10, truncate=False)


print("\n===== REGIONAL INTERNET AND HDI: 2023 =====")

spark.table(
    "lakehouse.gold.regional_internet_hdi"
).filter(
    F.col("year") == 2023
).orderBy(
    "avg_internet_usage"
).show(truncate=False)


print("\nAll Gold Iceberg tables written successfully!")

spark.stop()