import os

from datetime import datetime, timezone
from spark_config import create_spark
from schemas import wdi_schema, countries_schema, hdi_schema
from pyspark.sql import functions as F

# Start Spark
spark = create_spark("Silver Layer")

# Get extraction date
date_loaded = os.getenv(
    "DATE_LOADED",
    datetime.now(timezone.utc).strftime("%Y-%m-%d")
)

bucket = os.environ["AWS_BUCKET_NAME"]

# Bronze file paths
wdi_path = f"s3a://{bucket}/raw/wdi/{date_loaded}/wdi.csv"

countries_path = (
    f"s3a://{bucket}/raw/countries/{date_loaded}/countries.json"
)

hdi_path = f"s3a://{bucket}/raw/hdi/{date_loaded}/hdi.csv"


# Read WDI with explicit schema
print("\nReading WDI from S3...")
print(wdi_path)

wdi = (
    spark.read
    .schema(wdi_schema)
    .option("header", "true")
    .option("multiLine", "true")
    .option("enforceSchema", "false")
    .option("mode", "FAILFAST")
    .csv(wdi_path)
)


# Read REST Countries with explicit schema
print("\nReading REST Countries from S3...")
print(countries_path)

countries = (
    spark.read
    .schema(countries_schema)
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .json(countries_path)
)


# Read HDI with explicit schema
print("\nReading HDI from S3...")
print(hdi_path)

hdi = (
    spark.read
    .schema(hdi_schema)
    .option("header", "true")
    .option("multiLine", "true")
    .option("enforceSchema", "false")
    .option("mode", "FAILFAST")
    .csv(hdi_path)
)


# Display record counts
print("\n===== SPARK BRONZE READ RESULTS =====")
print(f"Extraction date: {date_loaded}")
print(f"WDI:            {wdi.count():,} rows")
print(f"REST Countries: {countries.count():,} documents")
print(f"HDI:            {hdi.count():,} rows")


# Display explicit schemas
print("\n===== WDI EXPLICIT SCHEMA =====")
wdi.printSchema()

print("\n===== REST COUNTRIES EXPLICIT SCHEMA =====")
countries.printSchema()

print("\n===== HDI EXPLICIT SCHEMA =====")
hdi.printSchema()


# Display sample typed data
print("\n===== WDI SAMPLE =====")
wdi.select(
    "Country Name",
    "Country Code",
    "Indicator Code",
    "2020",
    "2021",
    "2022"
).show(5, truncate=False)

print("\n===== REST COUNTRIES SAMPLE =====")
countries.select(
    "names.common",
    "codes.alpha_3",
    "population",
    "area.kilometers",
    "landlocked"
).show(5, truncate=False)

print("\n===== HDI SAMPLE =====")
hdi.show(5, truncate=False)

print("\nExplicit schemas applied to all three datasets!")

# ==========================================
# Step 4D: Flatten nested JSON
# ==========================================

print("\n===== FLATTENING REST COUNTRIES =====")

countries_clean = countries.select(
    F.col("uuid").alias("country_id"),
    F.col("names.common").alias("country_name"),
    F.col("names.official").alias("official_name"),
    F.col("codes.alpha_2").alias("country_code_2"),
    F.col("codes.alpha_3").alias("country_code"),
    F.col("codes.ccn3").alias("numeric_code"),
    F.col("region"),
    F.col("subregion"),
    F.col("population"),
    F.col("area.kilometers").alias("area_km2"),
    F.col("area.miles").alias("area_mi2"),
    F.col("coordinates.lat").alias("latitude"),
    F.col("coordinates.lng").alias("longitude"),
    F.col("landlocked"),
    F.col("government_type"),
    F.col("classification.sovereign").alias("sovereign"),
    F.col("classification.un_member").alias("un_member"),
        F.col("cars.driving_side").alias("driving_side"),

    F.col("_id.$oid").alias("source_document_id"),
    F.col("_meta.lastUpdatedTimestamp").alias("last_updated"),

    F.col("classification.dependency").alias("dependency"),
    F.col("classification.disputed").alias("disputed"),
    F.col("classification.un_observer").alias("un_observer"),
    F.col("classification.dependency_type").alias("dependency_type"),
    F.col("classification.iso_status").alias("iso_status"),

    F.col("codes.cioc").alias("cioc_code"),
    F.col("codes.fifa").alias("fifa_code"),
    F.col("codes.fips").alias("fips_code"),
    F.col("codes.gec").alias("gec_code"),

    F.col("date.academic_year_start.day").alias("academic_year_day"),
    F.col("date.academic_year_start.month").alias("academic_year_month"),

    F.col("date.fiscal_year_start.corporate.basis").alias("corporate_fiscal_basis"),
    F.col("date.fiscal_year_start.corporate.day").alias("corporate_fiscal_day"),
    F.col("date.fiscal_year_start.corporate.month").alias("corporate_fiscal_month"),

    F.col("date.fiscal_year_start.government.day").alias("government_fiscal_day"),
    F.col("date.fiscal_year_start.government.month").alias("government_fiscal_month"),

    F.col("date.fiscal_year_start.personal.day").alias("personal_fiscal_day"),
    F.col("date.fiscal_year_start.personal.month").alias("personal_fiscal_month"),

    F.col("date.start_of_week").alias("start_of_week"),

    F.col("descriptions.long").alias("description_long"),
    F.col("descriptions.short").alias("description_short"),

    F.col("flag.description").alias("flag_description"),
    F.col("flag.emoji").alias("flag_emoji"),
    F.col("flag.html_entity").alias("flag_html_entity"),
    F.col("flag.unicode").alias("flag_unicode"),
    F.col("flag.url_png").alias("flag_png"),
    F.col("flag.url_svg").alias("flag_svg"),

    F.col("flag.colors.dominant").alias("flag_dominant_color"),
    F.col("flag.colors.prominent").alias("flag_prominent_color"),
    F.col("flag.colors.swatches.dark_muted").alias("flag_dark_muted"),
    F.col("flag.colors.swatches.dark_vibrant").alias("flag_dark_vibrant"),
    F.col("flag.colors.swatches.light_muted").alias("flag_light_muted"),
    F.col("flag.colors.swatches.light_vibrant").alias("flag_light_vibrant"),
    F.col("flag.colors.swatches.muted").alias("flag_muted"),
    F.col("flag.colors.swatches.vibrant").alias("flag_vibrant"),

    F.col("links.google_maps").alias("google_maps"),
    F.col("links.official").alias("official_website"),
    F.col("links.open_street_maps").alias("open_street_maps"),
    F.col("links.wikipedia").alias("wikipedia"),

    F.col("memberships.african_union").alias("member_african_union"),
    F.col("memberships.arab_league").alias("member_arab_league"),
    F.col("memberships.asean").alias("member_asean"),
    F.col("memberships.brics").alias("member_brics"),
    F.col("memberships.commonwealth").alias("member_commonwealth"),
    F.col("memberships.eu").alias("member_eu"),
    F.col("memberships.eurozone").alias("member_eurozone"),
    F.col("memberships.g20").alias("member_g20"),
    F.col("memberships.g7").alias("member_g7"),
    F.col("memberships.nato").alias("member_nato"),
    F.col("memberships.oecd").alias("member_oecd"),
    F.col("memberships.opec").alias("member_opec"),
    F.col("memberships.schengen").alias("member_schengen"),
    F.col("memberships.un").alias("member_un"),

    F.col("number_format.decimal_separator").alias("decimal_separator"),
    F.col("number_format.thousands_separator").alias("thousands_separator"),

    F.col("parent.alpha_2").alias("parent_country_code_2"),
    F.col("parent.alpha_3").alias("parent_country_code"),

    F.col("postal_code.format").alias("postal_code_format"),
    F.col("postal_code.regex").alias("postal_code_regex"),

    F.col("units.measurement_system").alias("measurement_system"),
    F.col("units.temperature_scale").alias("temperature_scale")
)

print(f"Original country documents: {countries.count():,}")
print(f"Flattened country records: {countries_clean.count():,}")

print("\n===== FLATTENED COUNTRIES SCHEMA =====")
countries_clean.printSchema()

print("\n===== FLATTENED COUNTRIES SAMPLE =====")

countries_clean.select(
    "country_name",
    "country_code",
    "region",
    "population",
    "area_km2"
).show(10, truncate=False)


# ==========================================
# Step 4D: Explode arrays into child tables
# ==========================================

# Capitals
countries_capitals = countries.select(
    F.col("uuid").alias("country_id"),
    F.col("codes.alpha_3").alias("country_code"),
    F.explode("capitals").alias("capital")
).select(
    "country_id",
    "country_code",
    F.col("capital.name").alias("capital_name"),
    F.col("capital.coordinates.lat").alias("latitude"),
    F.col("capital.coordinates.lng").alias("longitude"),
    F.col("capital.attributes.primary").alias("is_primary"),
    F.col("capital.attributes.administrative").alias("is_administrative"),
    F.col("capital.attributes.constitutional").alias("is_constitutional"),
    F.col("capital.attributes.executive").alias("is_executive"),
    F.col("capital.attributes.judicial").alias("is_judicial"),
    F.col("capital.attributes.legislative").alias("is_legislative")
)


# Languages
countries_languages = countries.select(
    F.col("uuid").alias("country_id"),
    F.col("codes.alpha_3").alias("country_code"),
    F.explode("languages").alias("language")
).select(
    "country_id",
    "country_code",
    F.col("language.name").alias("language_name"),
    F.col("language.native_name").alias("native_name"),
    F.col("language.iso639_3").alias("language_code"),
    F.col("language.bcp47").alias("bcp47"),
    F.col("language.iso639_1").alias("iso639_1"),
    F.col("language.iso639_2b").alias("iso639_2b"),
    F.col("language.iso639_2t").alias("iso639_2t")
)


# Currencies
countries_currencies = countries.select(
    F.col("uuid").alias("country_id"),
    F.col("codes.alpha_3").alias("country_code"),
    F.explode("currencies").alias("currency")
).select(
    "country_id",
    "country_code",
    F.col("currency.code").alias("currency_code"),
    F.col("currency.name").alias("currency_name"),
    F.col("currency.symbol").alias("currency_symbol")
)


# Helper for simple arrays
def explode_array(array_name, column_name):

    return countries.select(
        F.col("uuid").alias("country_id"),
        F.col("codes.alpha_3").alias("country_code"),
        F.explode(array_name).alias(column_name)
    )


# Borders
countries_borders = explode_array(
    "borders", "border_country_code"
)

# Time zones
countries_timezones = explode_array(
    "timezones", "timezone"
)

# Continents
countries_continents = explode_array(
    "continents", "continent"
)

# Calling codes
countries_calling_codes = explode_array(
    "calling_codes", "calling_code"
)

# Top-level domains
countries_tlds = explode_array(
    "tlds", "tld"
)

# ==========================================
# Additional REST Countries child tables
# ==========================================

# Assets
countries_assets = explode_array(
    "assets", "asset"
)

# Driving signs
countries_driving_signs = explode_array(
    "cars.signs", "driving_sign"
)

# Alternate names
countries_alternate_names = explode_array(
    "names.alternates", "alternate_name"
)

# Flag colors
countries_flag_colors = explode_array(
    "flag.colors.palette", "color"
).select(
    "country_id",
    "country_code",
    F.col("color.hex").alias("hex"),
    F.col("color.proportion").alias("proportion")
)

# Leaders
countries_leaders = explode_array(
    "leaders", "leader"
).select(
    "country_id",
    "country_code",
    F.col("leader.message").alias("message"),
    F.col("leader.sample").alias("sample")
)


# Helper for exploding maps
def explode_map(map_name, key_name, value_name):

    return countries.select(
        F.col("uuid").alias("country_id"),
        F.col("codes.alpha_3").alias("country_code"),
        F.explode(map_name).alias(key_name, value_name)
    )


# Native country names
countries_native_names = explode_map(
    "names.native", "language_code", "name"
).select(
    "country_id",
    "country_code",
    "language_code",
    F.col("name.common").alias("common_name"),
    F.col("name.official").alias("official_name")
)

# Country name translations
countries_translations = explode_map(
    "names.translations", "language_code", "name"
).select(
    "country_id",
    "country_code",
    "language_code",
    F.col("name.common").alias("common_name"),
    F.col("name.official").alias("official_name")
)

# Demonyms
countries_demonyms = explode_map(
    "demonyms", "language_code", "demonym"
).select(
    "country_id",
    "country_code",
    "language_code",
    F.col("demonym.f").alias("female_demonym"),
    F.col("demonym.m").alias("male_demonym")
)

# Historical Gini coefficients
countries_gini = explode_map(
    "economy.gini_coefficient", "year", "gini"
).withColumn(
    "year", F.col("year").cast("integer")
)


# Store additional child DataFrames
additional_children = {
    "countries_assets": countries_assets,
    "countries_driving_signs": countries_driving_signs,
    "countries_flag_colors": countries_flag_colors,
    "countries_leaders": countries_leaders,
    "countries_alternate_names": countries_alternate_names,
    "countries_native_names": countries_native_names,
    "countries_translations": countries_translations,
    "countries_demonyms": countries_demonyms,
    "countries_gini": countries_gini
}

# ==========================================
# Display transformation results
# ==========================================

child_tables = {
    "Capitals": countries_capitals,
    "Languages": countries_languages,
    "Currencies": countries_currencies,
    "Borders": countries_borders,
    "Time zones": countries_timezones,
    "Continents": countries_continents,
    "Calling codes": countries_calling_codes,
    "Top-level domains": countries_tlds
}

print("\n===== EXPLODED CHILD TABLE COUNTS =====")

for name, dataframe in child_tables.items():
    print(f"{name:<22}: {dataframe.count():,} rows")


print("\n===== CAPITALS CHILD TABLE SAMPLE =====")

countries_capitals.select(
    "country_code",
    "capital_name",
    "latitude",
    "longitude"
).show(10, truncate=False)


print("\n===== LANGUAGES CHILD TABLE SAMPLE =====")

countries_languages.select(
    "country_code",
    "language_name",
    "language_code"
).show(10, truncate=False)


print("\n===== CURRENCIES CHILD TABLE SAMPLE =====")

countries_currencies.select(
    "country_code",
    "currency_code",
    "currency_name"
).show(10, truncate=False)


print("\n===== BORDERS CHILD TABLE SAMPLE =====")

countries_borders.select(
    "country_code",
    "border_country_code"
).show(10, truncate=False)

print("\n===== ADDITIONAL CHILD TABLE COUNTS =====")

for name, dataframe in additional_children.items():
    print(f"{name:<30}: {dataframe.count():,} rows")

print("\n===== EXPANDED COUNTRY SCHEMA =====")

countries_clean.printSchema()

print("\n===== COUNTRY TRANSLATIONS SAMPLE =====")

countries_translations.show(5, truncate=False)

print("\n===== COUNTRY GINI SAMPLE =====")

countries_gini.show(5, truncate=False)

print("\nFlattening and array explosion completed successfully!")

# ==========================================
# Step 4E: Normalize join keys
# ==========================================

print("\n===== NORMALIZING JOIN KEYS =====")


# Reusable country code normalization function
def normalize_code(column):

    cleaned = F.upper(F.trim(column))

    return F.when(
        cleaned == "", None
    ).otherwise(cleaned)


# Normalize WDI country codes
wdi_clean = (
    wdi
    .withColumnRenamed("Country Code", "country_code")
    .withColumnRenamed("Country Name", "country_name")
    .withColumnRenamed("Indicator Code", "indicator_code")
    .withColumnRenamed("Indicator Name", "indicator_name")
    .withColumn(
        "country_code",
        normalize_code(F.col("country_code"))
    )
)


# Normalize REST Countries country codes
countries_clean = countries_clean.withColumn(
    "country_code",
    normalize_code(F.col("country_code"))
)


# Normalize HDI country codes
hdi_clean = (
    hdi
    .withColumnRenamed("Code", "country_code")
    .withColumnRenamed("Entity", "country_name")
    .withColumnRenamed("Year", "year")
    .withColumnRenamed("Human Development Index", "hdi")
    .withColumnRenamed(
        "World region according to OWID",
        "world_region"
    )
    .withColumn(
        "country_code",
        normalize_code(F.col("country_code"))
    )
)


# Normalize country codes in child tables
countries_capitals = countries_capitals.withColumn(
    "country_code", normalize_code(F.col("country_code"))
)

countries_languages = countries_languages.withColumn(
    "country_code", normalize_code(F.col("country_code"))
)

countries_currencies = countries_currencies.withColumn(
    "country_code", normalize_code(F.col("country_code"))
)

countries_borders = (
    countries_borders
    .withColumn(
        "country_code",
        normalize_code(F.col("country_code"))
    )
    .withColumn(
        "border_country_code",
        normalize_code(F.col("border_country_code"))
    )
)

countries_timezones = countries_timezones.withColumn(
    "country_code", normalize_code(F.col("country_code"))
)

countries_continents = countries_continents.withColumn(
    "country_code", normalize_code(F.col("country_code"))
)

countries_calling_codes = countries_calling_codes.withColumn(
    "country_code", normalize_code(F.col("country_code"))
)

countries_tlds = countries_tlds.withColumn(
    "country_code", normalize_code(F.col("country_code"))
)

# Normalize additional child table country codes

for name, dataframe in additional_children.items():

    additional_children[name] = dataframe.withColumn(
        "country_code",
        normalize_code(F.col("country_code"))
    )

# Normalize additional country identifiers

countries_clean = (
    countries_clean
    .withColumn(
        "country_code_2",
        normalize_code(F.col("country_code_2"))
    )
    .withColumn(
        "parent_country_code",
        normalize_code(F.col("parent_country_code"))
    )
    .withColumn(
        "parent_country_code_2",
        normalize_code(F.col("parent_country_code_2"))
    )
)

# ==========================================
# Validate normalized join keys
# ==========================================

datasets = {
    "WDI": wdi_clean,
    "REST Countries": countries_clean,
    "HDI": hdi_clean
}

print("\n===== JOIN KEY VALIDATION =====")

print(
    f"{'Dataset':<18}"
    f"{'Total':>12}"
    f"{'Missing':>12}"
    f"{'Nonstandard':>14}"
    f"{'Valid format':>14}"
)

print("-" * 70)

for name, dataframe in datasets.items():

    total = dataframe.count()

    missing = dataframe.filter(
        F.col("country_code").isNull()
    ).count()

    nonstandard = dataframe.filter(
        F.col("country_code").isNotNull() &
        ~F.col("country_code").rlike("^[A-Z]{3}$")
    ).count()

    valid = total - missing - nonstandard

    print(
        f"{name:<18}"
        f"{total:>12,}"
        f"{missing:>12,}"
        f"{nonstandard:>14,}"
        f"{valid:>14,}"
    )

print("-" * 70)


# Display normalized country codes
print("\n===== WDI NORMALIZED KEYS =====")

wdi_clean.select(
    "country_name",
    "country_code"
).distinct().show(10, truncate=False)


print("\n===== REST COUNTRIES NORMALIZED KEYS =====")

countries_clean.select(
    "country_name",
    "country_code"
).show(10, truncate=False)


print("\n===== HDI NORMALIZED KEYS =====")

hdi_clean.select(
    "country_name",
    "country_code",
    "year"
).show(10, truncate=False)


# Display missing and nonstandard join keys
for name, dataframe in datasets.items():

    print(f"\n===== {name.upper()} JOIN KEY ISSUES =====")

    dataframe.filter(
        F.col("country_code").isNull() |
        ~F.col("country_code").rlike("^[A-Z]{3}$")
    ).select(
        "country_name",
        "country_code"
    ).distinct().show(30, truncate=False)


print("\nJoin key normalization completed successfully!")

# ==========================================
# Step 4F: Identify and handle duplicates
# ==========================================

print("\n===== DUPLICATE DETECTION =====")

duplicate_results = []


# Remove exact duplicates and flag conflicting keys
def handle_duplicates(name, dataframe, keys):

    before = dataframe.count()

    # Remove completely identical rows
    cleaned = dataframe.dropDuplicates()

    after = cleaned.count()

    removed = before - after

    # Identify repeated expected unique keys
    duplicate_keys = (
        cleaned.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
    )

    conflicts = duplicate_keys.count()

    # Flag records with conflicting keys
    duplicate_keys = duplicate_keys.select(
        *keys,
        F.lit(True).alias("duplicate_key")
    )

    cleaned = (
        cleaned.join(duplicate_keys, keys, "left")
        .withColumn(
            "duplicate_key",
            F.coalesce(
                F.col("duplicate_key"),
                F.lit(False)
            )
        )
    )

    duplicate_results.append(
        (name, before, removed, after, conflicts)
    )

    return cleaned


# WDI duplicates
wdi_clean = handle_duplicates(
    "WDI",
    wdi_clean,
    ["country_code", "indicator_code"]
)


# REST Countries duplicates
countries_clean = handle_duplicates(
    "REST Countries",
    countries_clean,
    ["country_id"]
)


# HDI duplicates
hdi_clean = handle_duplicates(
    "HDI",
    hdi_clean,
    ["country_name", "year"]
)


# ==========================================
# Remove exact duplicates from child tables
# ==========================================

def clean_child(name, dataframe):

    before = dataframe.count()

    cleaned = dataframe.dropDuplicates()

    after = cleaned.count()

    duplicate_results.append(
        (name, before, before - after, after, None)
    )

    return cleaned


countries_capitals = clean_child(
    "Capitals", countries_capitals
)

countries_languages = clean_child(
    "Languages", countries_languages
)

countries_currencies = clean_child(
    "Currencies", countries_currencies
)

countries_borders = clean_child(
    "Borders", countries_borders
)

countries_timezones = clean_child(
    "Time zones", countries_timezones
)

countries_continents = clean_child(
    "Continents", countries_continents
)

countries_calling_codes = clean_child(
    "Calling codes", countries_calling_codes
)

countries_tlds = clean_child(
    "Top-level domains", countries_tlds
)

# Handle duplicates in additional child tables

for name, dataframe in additional_children.items():

    additional_children[name] = clean_child(
        name, dataframe
    )

# ==========================================
# Display duplicate removal results
# ==========================================

print("\n===== DUPLICATE HANDLING RESULTS =====")

print(
    f"{'Dataset':<20}"
    f"{'Before':>12}"
    f"{'Removed':>12}"
    f"{'After':>12}"
    f"{'Conflicts':>12}"
)

print("-" * 68)

for name, before, removed, after, conflicts in duplicate_results:

    conflict_text = (
        "N/A" if conflicts is None else f"{conflicts:,}"
    )

    print(
        f"{name:<20}"
        f"{before:>12,}"
        f"{removed:>12,}"
        f"{after:>12,}"
        f"{conflict_text:>12}"
    )

print("-" * 68)


# ==========================================
# Display conflicting records
# ==========================================

print("\n===== WDI CONFLICTING KEYS =====")

wdi_clean.filter(
    F.col("duplicate_key")
).select(
    "country_code",
    "indicator_code"
).show(20, truncate=False)


print("\n===== REST COUNTRIES CONFLICTING KEYS =====")

countries_clean.filter(
    F.col("duplicate_key")
).select(
    "country_id",
    "country_name",
    "country_code"
).show(20, truncate=False)


print("\n===== HDI CONFLICTING KEYS =====")

hdi_clean.filter(
    F.col("duplicate_key")
).select(
    "country_name",
    "country_code",
    "year",
    "hdi"
).show(20, truncate=False)


# ==========================================
# Verify country identifier uniqueness
# ==========================================

print("\n===== COUNTRY IDENTIFIER VALIDATION =====")

print(
    "Missing country IDs:",
    countries_clean.filter(
        F.col("country_id").isNull() |
        (F.trim(F.col("country_id")) == "")
    ).count()
)

print(
    "Distinct country IDs:",
    countries_clean.select("country_id").distinct().count()
)

print(
    "Total country records:",
    countries_clean.count()
)

print("\nDuplicate handling completed successfully!")

# ==========================================
# Step 4G: Write Silver Iceberg tables
# ==========================================

print("\n===== CREATING SILVER NAMESPACE =====")

spark.sql(
    "CREATE NAMESPACE IF NOT EXISTS lakehouse.silver"
)

print("Silver namespace ready!")


# Map table names to cleaned DataFrames
silver_tables = {
    "wdi": wdi_clean,
    "countries": countries_clean,
    "hdi": hdi_clean,
    "countries_capitals": countries_capitals,
    "countries_languages": countries_languages,
    "countries_currencies": countries_currencies,
    "countries_borders": countries_borders,
    "countries_timezones": countries_timezones,
    "countries_continents": countries_continents,
    "countries_calling_codes": countries_calling_codes,
    "countries_tlds": countries_tlds
}

# Include additional child tables in Silver

silver_tables.update(additional_children)

# Write each DataFrame as an Iceberg table
print("\n===== WRITING SILVER ICEBERG TABLES =====")

for name, dataframe in silver_tables.items():

    table_name = f"lakehouse.silver.{name}"

    print(f"\nWriting {table_name}...")

    (
        dataframe.writeTo(table_name)
        .using("iceberg")
        .createOrReplace()
    )

    print(f"Successfully wrote {table_name}")


# ==========================================
# Verify stored Iceberg tables
# ==========================================

print("\n===== SILVER ICEBERG TABLES =====")

spark.sql(
    "SHOW TABLES IN lakehouse.silver"
).show(30, truncate=False)


print("\n===== SILVER TABLE COUNT VALIDATION =====")

print(
    f"{'Table':<30}"
    f"{'Expected':>12}"
    f"{'Actual':>12}"
    f"{'Status':>10}"
)

print("-" * 64)

all_passed = True

for name, dataframe in silver_tables.items():

    expected = dataframe.count()

    actual = spark.table(
        f"lakehouse.silver.{name}"
    ).count()

    status = "PASS" if expected == actual else "FAIL"

    if expected != actual:
        all_passed = False

    print(
        f"{name:<30}"
        f"{expected:>12,}"
        f"{actual:>12,}"
        f"{status:>10}"
    )

print("-" * 64)


# ==========================================
# Display samples from stored Iceberg tables
# ==========================================

print("\n===== SILVER WDI SAMPLE =====")

spark.sql("""
    SELECT country_name,
           country_code,
           indicator_code,
           `2020`,
           `2021`,
           `2022`
    FROM lakehouse.silver.wdi
    LIMIT 5
""").show(truncate=False)


print("\n===== SILVER COUNTRIES SAMPLE =====")

spark.sql("""
    SELECT country_name,
           country_code,
           region,
           population
    FROM lakehouse.silver.countries
    LIMIT 5
""").show(truncate=False)


print("\n===== SILVER HDI SAMPLE =====")

spark.sql("""
    SELECT country_name,
           country_code,
           year,
           hdi
    FROM lakehouse.silver.hdi
    LIMIT 5
""").show(truncate=False)


# Confirm Iceberg table format
print("\n===== ICEBERG TABLE METADATA =====")

spark.sql("""
    DESCRIBE TABLE EXTENDED lakehouse.silver.countries
""").show(100, truncate=False)


if not all_passed:
    raise RuntimeError("Silver table validation failed")


print("\nAll Silver Iceberg tables written successfully!")
print("All Silver table record counts validated!")

spark.stop()