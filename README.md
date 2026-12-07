# ds4300-project2
Development Economics ELT Pipeline using Docker, PostgreSQL, MongoDB, Spark, Iceberg, and AWS.

## Step 1: Dataset Selection and Pipeline Planning

### Dataset Selection

Option 10 was selected for this project, combining the World Development Indicators (WDI) dataset and the REST Countries API. The Human Development Index (HDI) dataset was selected as the third publicly available dataset.

The three datasets provide complementary information about economic development, human development, and geographic characteristics.

| Dataset | Source | Format | Join Key |
|---|---|---|---|
| World Development Indicators (WDI) | World Bank | CSV | Country Code |
| REST Countries | REST Countries API | JSON | codes.alpha_3 |
| Human Development Index (HDI) | Our World in Data | CSV | Code |

### Data Sources

- WDI: https://databank.worldbank.org/data/download/WDI_CSV.zip
- REST Countries: https://restcountries.com/
- HDI: https://ourworldindata.org/grapher/human-development-index.csv

### Dataset Integration

The three datasets are integrated using three-character country codes. WDI and HDI also share a year attribute, allowing economic and human development indicators to be compared over time.

REST Countries provides geographic information, including country names, regions, and subregions, which supports regional analysis.

### Business Questions

1. How does GDP per capita relate to the Human Development Index across different geographic regions, and which countries achieve relatively high HDI despite having lower GDP per capita?

2. Which geographic regions have both low internet access and low Human Development Index scores?

Both questions require information from all three datasets:

- WDI provides economic indicators and internet usage statistics.
- HDI provides human development scores.
- REST Countries provides geographic classifications for regional comparisons.

### Initial Pipeline Configuration

| Component | Technology | Purpose |
|---|---|---|
| Container orchestration | Docker Compose | Automate pipeline execution |
| Relational source database | PostgreSQL | Store WDI and HDI datasets |
| Document source database | MongoDB | Store REST Countries JSON documents |
| Object storage | Amazon S3 through Floci | Store Bronze data and Iceberg files |
| Data processing | Apache Spark | Transform, clean, and integrate datasets |
| Table format | Apache Iceberg | Store Silver and Gold tables |
| Data catalog | AWS Glue | Register curated tables |
| Query engine | Amazon Athena | Query curated datasets and answer business questions |

### Pipeline Architecture

Internet Data Sources → PostgreSQL and MongoDB → Bronze S3 → Spark Transformation → Silver Iceberg → Gold Iceberg → AWS Glue and Athena

The pipeline is designed to execute automatically using Docker Compose. Source datasets are downloaded programmatically rather than committed to GitHub, allowing the project to be reproduced without including large data files in the repository.

## Step 2: Set Up the Source Systems

### Database Selection

**World Development Indicators (WDI) — PostgreSQL**

WDI was loaded into PostgreSQL because it contains
structured tabular data with consistent columns.
PostgreSQL supports efficient bulk loading of large
CSV files using the COPY command.

**REST Countries — MongoDB**

REST Countries was loaded into MongoDB because the
API returns semi-structured JSON documents containing
nested objects and arrays. MongoDB allows us to
preserve the original document structure.

**Human Development Index (HDI) — PostgreSQL**

HDI was loaded into PostgreSQL because it contains
structured tabular data organized by country and year.
Reusing PostgreSQL avoids introducing an unnecessary
additional database system.

### Baseline Counts

| Dataset | Source System | Table/Collection | Count |
|---|---|---|---:|
| WDI | PostgreSQL | wdi_raw | 398,468 |
| REST Countries | MongoDB | countries_raw | 254 |
| HDI | PostgreSQL | hdi_raw | 6,604 |

### Automated Source Setup

Docker Compose automatically starts PostgreSQL,
MongoDB, and the Python pipeline.

The download_data.py script retrieves all three
datasets from the internet.

The bootstrap.py script loads the datasets into
their respective source databases and records
baseline counts in outputs/baseline_counts.json.

Existing source records are replaced during
subsequent runs to prevent duplicate accumulation.

Downloaded datasets are excluded from GitHub
using .gitignore.

## Step 3: Extract and Load (Bronze Layer)

### Extraction Process

A repeatable Python extraction script (`scripts/extract.py`) extracts data from the source databases and loads it into S3 using Floci.

- WDI: Extracted from PostgreSQL as CSV.
- REST Countries: Extracted from MongoDB as JSON.
- HDI: Extracted from PostgreSQL as CSV.

No data transformations are performed during extraction.

### S3 Storage Structure

Raw datasets are stored in the `warehouse` bucket using the following structure:

`raw/<dataset>/<date_loaded>/`

Each dataset folder contains the extracted data file and an extraction manifest (`manifest.json`).

### Extraction Manifests

Each manifest records the dataset name, source system, extraction timestamp, extraction date, filenames, and record count.

### Record Count Validation

The `scripts/validate_bronze.py` script independently compares record counts from the source databases, extracted S3 files, and extraction manifests.

| Dataset | Source Count | S3 Count | Manifest Count | Status |
|---|---:|---:|---:|---|
| WDI | 398,468 | 398,468 | 398,468 | PASS |
| REST Countries | 254 | 254 | 254 | PASS |
| HDI | 6,604 | 6,604 | 6,604 | PASS |

All three datasets passed record count validation.

### Idempotency

The extraction process uses deterministic, date-based S3 object keys. Running the extraction multiple times on the same UTC date overwrites existing objects instead of creating additional files.

Same-day repeatability was tested by comparing S3 object counts before and after rerunning extraction and validating the extracted record counts again.

### Automation

The extraction and validation scripts are included in `scripts/run_pipeline.sh`, allowing both operations to execute automatically through Docker Compose.

## Step 4: Transform and Clean (Silver Layer)

### Reading Bronze Data

Apache Spark reads the three Bronze datasets directly from the S3 warehouse bucket. The extraction date is shared across pipeline scripts to ensure that each transformation uses the correct Bronze data.

The `scripts/spark_config.py` script configures Spark, Apache Iceberg, and connectivity to S3 through Floci.

### Explicit Data Schemas

Explicit schemas are defined in `scripts/schemas.py` and applied when reading each dataset.

- WDI: Country and indicator identifiers are stored as strings, while annual indicator values from 1960 through 2025 are stored as doubles.
- REST Countries: Explicit schemas define strings, integers, long integers, doubles, booleans, nested structures, arrays, and maps.
- HDI: Country identifiers and regions are stored as strings, years as integers, and HDI values as doubles.

Explicit schemas provide consistent data types and avoid relying on automatic schema inference during pipeline execution.

### Nested JSON Transformation

The REST Countries dataset contains nested JSON structures, arrays, and maps.

Nested scalar attributes are flattened into individual columns in the primary countries table. Arrays and maps are exploded into separate child tables to maintain one record per country in the primary table.

Each child table retains the unique country identifier (`country_id`) and normalized country code.

The transformation preserves all 254 primary country records.

### Join Key Normalization

Country codes are standardized across all three datasets by:

- Removing leading and trailing whitespace.
- Converting characters to uppercase.
- Replacing empty strings with null values.
- Identifying codes that do not follow the three-letter format.

| Dataset | Total Records | Missing Codes | Nonstandard Codes | Valid Format |
|---|---:|---:|---:|---:|
| WDI | 398,468 | 0 | 0 | 398,468 |
| REST Countries | 254 | 4 | 0 | 250 |
| HDI | 6,604 | 340 | 324 | 5,940 |

Missing and nonstandard country codes are retained in the Silver layer and will be accounted for during Gold integration.

A valid three-letter format does not necessarily indicate a valid individual country. WDI also contains regional and economic aggregate codes.

### Duplicate Handling

Exact duplicate records are removed using Spark's `dropDuplicates()` operation. Conflicting expected unique keys are identified and flagged.

The expected unique keys for the primary datasets are:

| Dataset | Expected Unique Key |
|---|---|
| WDI | country_code, indicator_code |
| REST Countries | country_id |
| HDI | country_name, year |

No duplicate records were removed from the three primary datasets.

During the initial expanded transformation, 32 duplicate flattened flag color records were identified and removed.

### Silver Iceberg Tables

Cleaned datasets are written as Apache Iceberg tables in the `lakehouse.silver` namespace using Parquet storage.

The Silver layer contains three primary tables and seventeen child tables.

| Table | Record Count |
|---|---:|
| wdi | 398,468 |
| countries | 254 |
| hdi | 6,604 |
| countries_capitals | 254 |
| countries_languages | 425 |
| countries_currencies | 272 |
| countries_borders | 656 |
| countries_timezones | 344 |
| countries_continents | 257 |
| countries_calling_codes | 254 |
| countries_tlds | 283 |
| countries_assets | 0 |
| countries_driving_signs | 238 |
| countries_flag_colors | 1,945 |
| countries_leaders | 254 |
| countries_alternate_names | 295 |
| countries_native_names | 416 |
| countries_translations | 6,548 |
| countries_demonyms | 491 |
| countries_gini | 735 |

The assets table is intentionally empty because none of the 254 source country documents contain populated assets.

### Silver Validation

The `scripts/validate_silver.py` script independently reads the stored Iceberg tables and validates integration keys and parent-child relationships.

The initial expanded Silver validation produced the following results:

| Validation Check | Result |
|---|---|
| Primary Iceberg tables | 3 |
| Child Iceberg tables | 17 |
| Total Iceberg tables | 20 |
| WDI duplicate integration key groups | 0 |
| REST Countries duplicate integration key groups | 0 |
| HDI duplicate integration key groups | 0 |
| Missing unique country identifiers | 0 |
| Orphan child records | 0 |
| Iceberg record count validation | All PASS |

Iceberg table persistence was verified by reading stored tables from an independent Spark session.

An additional source-to-Silver check confirmed that dominant and prominent flag colors were correctly extracted from their original JSON structure.

### Automation

The `scripts/clean.py` and `scripts/validate_silver.py` scripts are included in `scripts/run_pipeline.sh`.

This allows the Silver transformation and validation processes to execute automatically after Bronze extraction and validation through Docker Compose.

## Step 5: Integrate Datasets (Gold Layer)

### Dataset Preparation

The `scripts/integrate.py` script reads the three primary Silver Iceberg tables and prepares them for integration.

Two WDI indicators were selected to answer the business questions:

| Indicator | Indicator Code |
|---|---|
| GDP per capita (constant 2015 US$) | NY.GDP.PCAP.KD |
| Individuals using the Internet (% of population) | IT.NET.USER.ZS |

WDI was converted from wide format to long format by unpivoting annual columns into individual country-year records. The analysis was restricted to 1990–2023, corresponding to the available HDI year range.

The indicators were then pivoted into separate GDP per capita and internet usage columns.

| Transformation | Record Count |
|---|---:|
| Selected WDI indicator records | 532 |
| WDI long-format records | 18,088 |
| Integration-ready WDI records | 9,044 |
| Records with available GDP per capita | 8,537 |
| Records with available internet usage | 6,640 |
| Records with both indicators available | 6,481 |

Missing indicator values were retained as null values rather than replaced with zeros.

### Integration Key Preparation

HDI and REST Countries records with missing or nonstandard country codes were excluded from the integration-ready datasets but retained in the Silver layer.

| Dataset | Original Records | Excluded Records | Prepared Records |
|---|---:|---:|---:|
| HDI | 6,604 | 664 | 5,940 |
| REST Countries | 254 | 4 | 250 |

The integration keys were validated to ensure uniqueness before joining the datasets.

### Dataset Integration

The three datasets were integrated using two inner joins:

1. WDI and HDI were joined using normalized `country_code` and `year`.
2. The resulting dataset was joined with REST Countries using normalized `country_code`.

The final integrated dataset contains 5,940 country-year records representing 193 distinct countries and territories.

### Unmatched Record Analysis

Left anti-joins were performed in both directions to identify records that failed to match during each integration stage.

**Join 1: WDI and HDI**

| Metric | Record Count |
|---|---:|
| WDI input records | 9,044 |
| HDI input records | 5,940 |
| Unmatched WDI records | 3,104 |
| Unmatched HDI records | 0 |
| Matched records | 5,940 |

Approximately 34.3% of prepared WDI records did not have corresponding HDI records.

**Hypothesized reasons:**

- WDI includes regional aggregates such as Africa Eastern and Southern (AFE), Africa Western and Central (AFW), Arab World (ARB), and the European Union (EUU).
- WDI includes economic classifications such as high-income countries (HIC), low-income countries (LIC), and middle-income countries (MIC).
- Some territories and smaller geographic