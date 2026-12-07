from spark_config import create_spark
from pyspark.sql import functions as F

spark = create_spark("Silver Validation")

wdi = spark.table("lakehouse.silver.wdi")
countries = spark.table("lakehouse.silver.countries")
hdi = spark.table("lakehouse.silver.hdi")


# ==========================================
# Validate integration key uniqueness
# ==========================================

print("\n===== INTEGRATION KEY VALIDATION =====")


def check_keys(name, dataframe, keys):

    duplicates = (
        dataframe.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
    )

    count = duplicates.count()

    print(f"{name}: {count} duplicate key groups")

    if count > 0:
        duplicates.show(truncate=False)

    return count


wdi_duplicates = check_keys(
    "WDI",
    wdi,
    ["country_code", "indicator_code"]
)

countries_duplicates = check_keys(
    "REST Countries",
    countries.filter(F.col("country_code").isNotNull()),
    ["country_code"]
)

hdi_duplicates = check_keys(
    "HDI",
    hdi.filter(F.col("country_code").rlike("^[A-Z]{3}$")),
    ["country_code", "year"]
)


# ==========================================
# Validate parent-child relationships
# ==========================================

print("\n===== PARENT-CHILD VALIDATION =====")

child_tables = [
    "countries_capitals",
    "countries_languages",
    "countries_currencies",
    "countries_borders",
    "countries_timezones",
    "countries_continents",
    "countries_calling_codes",
    "countries_tlds",
    "countries_assets",
    "countries_driving_signs",
    "countries_flag_colors",
    "countries_leaders",
    "countries_alternate_names",
    "countries_native_names",
    "countries_translations",
    "countries_demonyms",
    "countries_gini"
]

parent_ids = countries.select("country_id")

print(
    f"{'Child table':<30}"
    f"{'Records':>12}"
    f"{'Orphans':>12}"
    f"{'Status':>10}"
)

print("-" * 64)

total_orphans = 0

for name in child_tables:

    child = spark.table(f"lakehouse.silver.{name}")

    records = child.count()

    orphans = child.join(
        parent_ids,
        "country_id",
        "left_anti"
    ).count()

    total_orphans += orphans

    status = "PASS" if orphans == 0 else "FAIL"

    print(
        f"{name:<30}"
        f"{records:>12,}"
        f"{orphans:>12,}"
        f"{status:>10}"
    )

print("-" * 64)


# ==========================================
# Final validation
# ==========================================

print("\n===== SILVER VALIDATION SUMMARY =====")

print("WDI duplicate integration keys:", wdi_duplicates)
print("Countries duplicate integration keys:", countries_duplicates)
print("HDI duplicate integration keys:", hdi_duplicates)
print("Total orphan child records:", total_orphans)

if (
    wdi_duplicates == 0
    and countries_duplicates == 0
    and hdi_duplicates == 0
    and total_orphans == 0
):
    print("\nAll Silver validation checks passed!")
else:
    raise RuntimeError("Silver validation failed")

spark.stop()