# ds4300-project2

Development Economics ELT Pipeline using Docker, PostgreSQL, MongoDB, Spark, Iceberg, and AWS.

## Dataset Access and Reproducibility

The original dataset snapshots are stored externally, following the instructor's approval on December 3, 2026. No personal API credentials are required when the supplied files are present.

[Download the three datasets from OneDrive](https://northeastern-my.sharepoint.com/:f:/g/personal/chennuru_tr_northeastern_edu/IgDlx1KdCPNIRpw_IpRe82zJAfnMUGwQ3weyfJuhQoziKXI?e=RsmYht)

Download and place the files in the `data/` directory at the repository root:

```text
ds4300-project2/
├── data/
│   ├── WDICSV.csv
│   ├── countries.json
│   └── hdi.csv
├── scripts/
├── sql/
├── compose.yaml
├── Dockerfile
├── requirements.txt
└── README.md
```

The original WDI ZIP archive is not required. The `data/` directory and personal configuration files are excluded from Git tracking.

### Running the Pipeline

With Docker Desktop running, execute the following command from the repository root after placing all three datasets in `data/`:

```bash
docker compose up
```

Docker Compose starts PostgreSQL, MongoDB, Floci, and the pipeline container. The pipeline prepares the datasets, bootstraps the source systems, extracts Bronze data, creates Silver and Gold Iceberg tables, and runs validation and record tracing.

Internet access is required for Docker images and dependencies if they are not already cached.

The supplied snapshots should be used together to reproduce the documented results. The download script retains optional download functionality for missing files, but REST Countries requires an API key if its snapshot is missing.

Dataset preparation was successfully tested with an empty REST Countries API key. All three existing datasets were located without requiring additional downloads or personal credentials.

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

Provided Dataset Snapshots → PostgreSQL and MongoDB → Bronze S3 → Spark Transformation → Silver Iceberg → Gold Iceberg → AWS Glue and Athena

The pipeline is designed to execute automatically using Docker Compose. Source dataset snapshots are provided through OneDrive rather than committed to GitHub, allowing the project to be reproduced without personal API credentials.

## Step 2: Set Up the Source Systems

### Database Selection

**World Development Indicators (WDI) — PostgreSQL**

WDI was loaded into PostgreSQL because it contains structured tabular data with consistent columns. PostgreSQL supports efficient bulk loading of large CSV files using the COPY command.

**REST Countries — MongoDB**

REST Countries was loaded into MongoDB because the API returns semi-structured JSON documents containing nested objects and arrays. MongoDB allows us to preserve the original document structure.

**Human Development Index (HDI) — PostgreSQL**

HDI was loaded into PostgreSQL because it contains structured tabular data organized by country and year. Reusing PostgreSQL avoids introducing an unnecessary additional database system.

### Baseline Counts

| Dataset | Source System | Table/Collection | Count |
|---|---|---|---:|
| WDI | PostgreSQL | wdi_raw | 398,468 |
| REST Countries | MongoDB | countries_raw | 254 |
| HDI | PostgreSQL | hdi_raw | 6,604 |

### Automated Source Setup

Docker Compose automatically starts PostgreSQL, MongoDB, Floci, and the Python pipeline.

The `scripts/download_data.py` script reuses the supplied dataset snapshots when present and supports optional downloads for missing files.

The `scripts/bootstrap.py` script loads the datasets into their respective source databases and records baseline counts in `outputs/baseline_counts.json`.

Existing source records are replaced during subsequent runs to prevent duplicate accumulation.

Downloaded datasets are excluded from GitHub using `.gitignore`.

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
- Some territories and smaller geographic entities may lack HDI coverage or use different classifications.

**Join 2: WDI-HDI and REST Countries**

| Metric | Record Count |
|---|---:|
| WDI-HDI input records | 5,940 |
| REST Countries input records | 250 |
| Unmatched WDI-HDI records | 0 |
| Unmatched REST Countries records | 57 |
| Final matched country-year records | 5,940 |

Approximately 22.8% of prepared REST Countries records did not match the integrated WDI-HDI dataset.

**Hypothesized reasons:**

- REST Countries includes territories and dependencies that may not have independent economic and human development measurements.
- The datasets have different geographic coverage and reporting requirements.
- Some geographic entities may be represented differently across the original data sources.

The WDI-HDI dataset contains country-year records, while REST Countries contains country-level records. Therefore, the input row counts are not directly additive.

### Curated Gold Iceberg Tables

Three curated Iceberg tables were created in the `lakehouse.gold` namespace.

| Table | Record Count | Grain |
|---|---:|---|
| country_year_development | 5,940 | One record per country code and year |
| gdp_hdi_analysis | 5,863 | One record per country code and year with non-null GDP, HDI, and region |
| regional_internet_hdi | 170 | One record per geographic region and year |

**country_year_development**

The primary integrated table combines information from all three datasets, including:

- Country code
- Country name
- Year
- Region
- Subregion
- GDP per capita
- Internet usage
- Human Development Index

Missing indicator values are retained to preserve the available information.

**gdp_hdi_analysis**

This table supports the first business question by retaining country-year records with available GDP per capita, HDI, and geographic region.

**regional_internet_hdi**

This table supports the second business question by calculating average internet usage, average HDI, and the number of distinct countries for each region and year.

Only records with available internet usage, HDI, and region are included in the aggregation.

Regional averages are calculated as unweighted averages across eligible countries rather than population-weighted averages.

### Gold Validation

All three Gold tables were independently read after being written to Iceberg.

| Table | Expected Records | Actual Records | Status |
|---|---:|---:|---|
| country_year_development | 5,940 | 5,940 | PASS |
| gdp_hdi_analysis | 5,863 | 5,863 | PASS |
| regional_internet_hdi | 170 | 170 | PASS |

### Automation

The `scripts/integrate.py` script is included in `scripts/run_pipeline.sh`, allowing the Gold integration process to execute automatically after the Silver transformation and validation processes.

## Step 6: Validate the Pipeline

### Record Count Comparison

The `scripts/validate.py` script compares Bronze manifest counts with stored Silver and Gold Iceberg table counts.

Bronze manifest counts were independently validated against source database and raw S3 file counts in Step 3.

**Bronze to Silver Comparison**

| Dataset | Bronze Records | Silver Records | Difference |
|---|---:|---:|---:|
| WDI | 398,468 | 398,468 | 0 |
| REST Countries | 254 | 254 | 0 |
| HDI | 6,604 | 6,604 | 0 |

No primary records were removed during cleaning. The transformation standardized data types, normalized country codes, and flattened nested structures without reducing the number of primary records.

The seventeen REST Countries child tables contain additional records because nested arrays and maps were exploded into separate tables.

**Gold Record Counts**

| Table | Record Count |
|---|---:|
| country_year_development | 5,940 |
| gdp_hdi_analysis | 5,863 |
| regional_internet_hdi | 170 |

The differences between Silver and Gold record counts are explained by the following transformations:

- WDI was restricted to two relevant economic and development indicators.
- Annual WDI columns were converted into country-year records.
- HDI records with missing or nonstandard country codes were excluded from integration.
- REST Countries records with missing country codes were excluded from integration.
- Inner joins retained records that matched across all three datasets.
- The GDP-HDI table excluded 77 integrated records that did not meet its non-null requirements.
- The regional internet-HDI table aggregated eligible country-year records into 170 distinct region-year groups.

Both Gold record count validation checks passed.

### Curated Key Validation

The validation script checks that each Gold table is nonempty, its composite keys are non-null, and no duplicate key groups exist.

The composite keys correspond to the grain of each curated table. The December 8, 2026 end-to-end run produced the following results:

| Table | Composite Key | Total Records | Distinct Keys | Null Keys | Duplicate Key Groups | Status |
|---|---|---:|---:|---:|---:|---|
| country_year_development | country_code, year | 5,940 | 5,940 | 0 | 0 | PASS |
| gdp_hdi_analysis | country_code, year | 5,863 | 5,863 | 0 | 0 | PASS |
| regional_internet_hdi | region, year | 170 | 170 | 0 | 0 | PASS |

All three Gold tables passed key validation. The validation script raises an error if any table fails these checks.

### Manual Record Tracing

Three countries were selected for the year 2023 to represent different geographic regions:

- Germany (DEU) — Europe
- India (IND) — Asia
- United States (USA) — Americas

The original GDP per capita, internet usage, and HDI measurements were retrieved directly from PostgreSQL. Country names, country codes, and geographic regions were retrieved directly from MongoDB.

The `scripts/trace_records.py` script retrieves the corresponding records from the Bronze, Silver, and Gold layers for manual comparison.

| Country | Code | Year | GDP per capita (constant 2015 US$) | Internet Usage (%) | HDI | Region |
|---|---|---:|---:|---:|---:|---|
| Germany | DEU | 2023 | 44368.99200748806 | 92.4763763 | 0.959 | Europe |
| India | IND | 2023 | 2229.71491223037 | 60.25230026 | 0.685 | Asia |
| United States | USA | 2023 | 65667.28158046801 | 93.52559662 | 0.938 | Americas |

All selected source, Bronze, Silver, and Gold values matched exactly during manual comparison.

The Silver transformation standardizes column names and data types while preserving the original measurements. The Gold integration combines the measurements and geographic attributes into a single country-year record.

Manual record tracing passed for all three selected country-year records.

### End-to-End Automation

The entire pipeline through Step 6 is configured to execute automatically through `scripts/run_pipeline.sh`.

The execution order is:

1. Prepare the source datasets.
2. Bootstrap PostgreSQL and MongoDB.
3. Extract source data into the Bronze layer.
4. Validate Bronze record counts.
5. Transform Bronze data into Silver Iceberg tables.
6. Validate Silver Iceberg tables.
7. Integrate the datasets into Gold Iceberg tables.
8. Validate record counts and curated table keys.
9. Trace sample records through the pipeline.

A shared UTC extraction date is established at the beginning of each pipeline execution to ensure consistency across scripts.

The shell script uses `set -e` to stop execution if any script fails.

### Docker Compose Execution

After placing the three datasets in the `data/` directory, the pipeline can be started using:

```bash
docker compose up
```

A successful execution should display:

```text
ALL PIPELINE STEPS COMPLETED SUCCESSFULLY!
```

The pipeline container should exit with code 0. PostgreSQL, MongoDB, and Floci may continue running until the services are stopped.

The dataset preparation script was successfully tested without personal API credentials. On December 8, 2026, the end-to-end Docker Compose run through Step 6 reached the successful completion message, with Gold key validation and manual record tracing passing. The container exit code can be checked using `docker compose ps -a`. Step 7 (Glue and Athena) is not yet implemented.

### Stopping the Pipeline

To stop the running services, execute:

```bash
docker compose down
```

The original datasets remain available in the local `data/` directory for subsequent pipeline executions.