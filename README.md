# DS4300 Project 2 — ELT Time

## Project Overview

This project implements an automated Extract, Load, and Transform (ELT)
pipeline that integrates three international development datasets to analyze
the relationships between economic development, human development, and
internet usage across geographic regions.

The pipeline uses PostgreSQL and MongoDB as source databases, Amazon S3
for raw data storage, Apache Spark for data transformation and integration,
Apache Iceberg for analytical tables, AWS Glue for metadata registration,
and Amazon Athena for analytical queries.

AWS services are provided locally through Floci.

The complete pipeline is automated using Docker Compose.

---

## How to Run the Project

### Prerequisites

- Docker Desktop installed and running
- Docker Compose
- The three original dataset files listed below
- Internet access for downloading Docker images, Python dependencies,
  and Spark dependencies
- Sufficient available memory and disk space for Docker

No personal AWS credentials or REST Countries API key are required
when the supplied dataset files are present.

### Step 1: Download the datasets

The original dataset snapshots are available in the following shared
OneDrive folder (MUST USE NORTHEASTERN CREDENTIALS/LOGIN):

[Download Project 2 Datasets](https://northeastern-my.sharepoint.com/:f:/g/personal/chennuru_tr_northeastern_edu/IgDlx1KdCPNIRpw_IpRe82zJAfnMUGwQ3weyfJuhQoziKXI?e=6NfSdT)

Download the following three files:

- WDICSV.csv
- countries.json --> this is the file/data that required an API key
- hdi.csv

Create a directory named `data` in the root of the repository and place
all three files directly inside it.

The expected directory structure is:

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

The original datasets are excluded from Git because of their size.
The original WDI ZIP archive is not required.

### Step 2: Start the pipeline

Open a terminal in the root of the repository.

Run:

```bash
docker compose up
```

Docker Compose initializes PostgreSQL, MongoDB, Floci, and the pipeline
container.

The pipeline automatically performs:

1. Dataset preparation
2. Source database initialization
3. Bronze extraction and validation
4. Silver transformation and validation
5. Gold integration
6. Pipeline validation and record tracing
7. Glue registration and Athena query execution

No additional scripts need to be executed manually.

### Step 3: Verify successful completion

The pipeline should finish with:

```text
ALL PIPELINE STEPS COMPLETED SUCCESSFULLY!
```

The pipeline container should exit with code 0.

In a separate terminal, run:

```bash
docker compose ps -a
```

PostgreSQL, MongoDB, and Floci should remain running, while the
pipeline container should display `Exited (0)`.

### Step 4: View analytical results

The Athena query results are automatically exported to:

```text
outputs/athena/query1_results.csv
outputs/athena/query2_results.csv
outputs/athena/query3_results.csv
```

To save the complete pipeline logs:

```bash
docker compose logs --no-color pipeline > outputs/final_pipeline_results.txt
```

### Stopping the project

To stop the Docker Compose services:

```bash
docker compose down
```

The original dataset files and exported local results remain available
in the data and outputs directories.

Floci uses local emulated AWS services. Its service state may be lost
when its container is removed. Running the pipeline again regenerates
the required S3 objects, Iceberg tables, Glue catalog entries, and
Athena saved queries.

---

## Project Architecture

```text
Original Dataset Snapshots
           |
           v
PostgreSQL + MongoDB
           |
           v
Bronze Layer: Raw S3 Objects
           |
           v
Apache Spark
           |
           v
Silver Layer: Cleaned Iceberg Tables
           |
           v
Gold Layer: Integrated Iceberg Tables
           |
           v
AWS Glue Data Catalog
           |
           v
Amazon Athena
           |
           v
Analytical Results and CSV Exports
```

### Technology Stack

| Technology | Purpose |
|---|---|
| PostgreSQL 16 | Relational source database |
| MongoDB 7 | Document-oriented source database |
| Python | Dataset preparation, extraction, validation, and serving |
| Apache Spark 3.5.3 | Data transformation and integration |
| Apache Iceberg 1.7.1 | Analytical table storage |
| Amazon S3 | Bronze, Silver, and Gold storage |
| AWS Glue | Gold table metadata catalog |
| Amazon Athena | Analytical SQL queries |
| Floci | Local AWS service emulation |
| Docker Compose | Automated service and pipeline orchestration |

---

## Step 1: Dataset Selection and Pipeline Configuration

### Selected Datasets

The project uses the World Development Indicators and REST Countries
dataset pair, along with Human Development Index data as the third
publicly available dataset.

| Dataset | Source | Join Key |
|---|---|---|
| World Development Indicators (WDI) | World Bank | Country Code |
| REST Countries | REST Countries API | codes.alpha_3 |
| Human Development Index (HDI) | Our World in Data | Code |

### Dataset Sources

World Development Indicators:

https://databank.worldbank.org/source/world-development-indicators

REST Countries:

https://restcountries.com/

Human Development Index:

https://ourworldindata.org/grapher/human-development-index

The supplied dataset snapshots are used to ensure reproducibility
and avoid repeatedly requesting data from external sources.

### Business Questions

1. How does GDP per capita relate to HDI across different geographic
   regions, and which countries achieve relatively high HDI despite
   having lower GDP per capita?

2. Which geographic regions have both low internet access and low
   Human Development Index scores?

All three datasets contribute to answering these questions:

- WDI provides GDP per capita and internet usage indicators.
- HDI provides human development scores.
- REST Countries provides geographic region and country information.

### Initial Pipeline Configuration

The pipeline uses a Docker Compose configuration containing four
primary services:

- PostgreSQL
- MongoDB
- Floci
- Pipeline

The pipeline container contains the Python and Spark dependencies
required to execute the complete workflow.

The local S3 bucket is named `warehouse`.

---

## Step 2: Source Database Setup

The original datasets are loaded into their respective source databases
before extraction.

### Database Selection

PostgreSQL is used for WDI and HDI because both datasets contain
structured tabular records with consistent columns.

MongoDB is used for REST Countries because the dataset contains
nested JSON documents, arrays, and country-specific attributes.

### Source Record Counts

| Dataset | Database | Table or Collection | Records |
|---|---|---|---:|
| WDI | PostgreSQL | wdi_raw | 398,468 |
| REST Countries | MongoDB | countries_raw | 254 |
| HDI | PostgreSQL | hdi_raw | 6,604 |

Source database initialization is automated through
`scripts/bootstrap.py`.

---

## Step 3: Bronze Extraction

The Bronze layer contains raw extracts from the source databases
without analytical transformations.

The extraction process is implemented in `scripts/extract.py`.

### Bronze Storage Structure

```text
warehouse/
└── raw/
    ├── wdi/
    │   └── YYYY-MM-DD/
    │       ├── wdi.csv
    │       └── manifest.json
    ├── countries/
    │   └── YYYY-MM-DD/
    │       ├── countries.json
    │       └── manifest.json
    └── hdi/
        └── YYYY-MM-DD/
            ├── hdi.csv
            └── manifest.json
```

The extraction date is generated in UTC and shared across pipeline
scripts through the DATE_LOADED environment variable.

### Extraction Manifests

Each dataset includes a JSON manifest containing:

- Dataset name
- Source database information
- Extraction timestamp
- Extraction date
- Extracted filenames
- Record count

### Bronze Record Count Validation

| Dataset | Source Count | Bronze Count | Status |
|---|---:|---:|---|
| WDI | 398,468 | 398,468 | PASS |
| REST Countries | 254 | 254 | PASS |
| HDI | 6,604 | 6,604 | PASS |

The validation script independently counts source records and raw
extracted records and compares them against the manifest counts.

### Repeatability

The extraction process uses deterministic S3 object paths.

Running the extraction multiple times on the same UTC date overwrites
the existing objects instead of creating duplicate raw files.

Same-day extraction repeatability was tested successfully.

---

## Step 4: Silver Transformation

The Silver layer contains cleaned, typed, and structured datasets
stored as Apache Iceberg tables.

The transformation is implemented in `scripts/clean.py`.

Explicit Spark schemas are defined in `scripts/schemas.py`.

### Explicit Data Types

The WDI dataset contains four descriptive string columns and
66 numeric year columns covering 1960 through 2025.

The HDI dataset contains country identifiers, country names,
integer years, numeric HDI values, and geographic classifications.

REST Countries uses an explicit nested schema containing structures,
arrays, maps, strings, numeric values, and Boolean values.

### Flattening Nested JSON

The REST Countries dataset is transformed into a primary country
table and 17 child tables.

Nested country attributes are flattened into individual columns.

Arrays and maps are expanded into child tables using Spark
transformations.

The child tables retain country identifiers to preserve their
relationship with the primary country table.

### Join Key Normalization

Country codes are normalized by:

- Removing leading and trailing whitespace
- Converting codes to uppercase
- Converting empty strings to null
- Checking whether codes follow the three-letter uppercase format

The format check does not independently verify ISO membership.

| Dataset | Total Records | Missing Codes | Nonstandard Codes |
|---|---:|---:|---:|
| WDI | 398,468 | 0 | 0 |
| REST Countries | 254 | 4 | 0 |
| HDI | 6,604 | 340 | 324 |

Records with missing or nonstandard codes are retained in Silver
for transparency and excluded from relevant Gold joins.

### Duplicate Handling

Exact duplicate records are removed, and duplicate logical keys
are checked separately.

No duplicate records or conflicting logical keys were detected in
the three primary datasets.

Thirty-two duplicate flattened flag color records were removed
from the REST Countries flag colors child table.

### Silver Iceberg Tables

The three primary Silver tables are:

| Table | Records |
|---|---:|
| lakehouse.silver.wdi | 398,468 |
| lakehouse.silver.countries | 254 |
| lakehouse.silver.hdi | 6,604 |

The REST Countries child tables are:

| Table | Records |
|---|---:|
| countries_demonyms | 491 |
| countries_driving_signs | 238 |
| countries_leaders | 254 |
| countries_flag_colors | 1,945 |
| countries_borders | 656 |
| countries_timezones | 344 |
| countries_continents | 257 |
| countries_tlds | 283 |
| countries_native_names | 416 |
| countries_capitals | 254 |
| countries_translations | 6,548 |
| countries_assets | 0 |
| countries_currencies | 272 |
| countries_gini | 735 |
| countries_languages | 425 |
| countries_alternate_names | 295 |
| countries_calling_codes | 254 |

The assets child table contains zero records because the corresponding
arrays in the supplied dataset snapshot are empty.

A total of 20 Silver Iceberg tables are created.

### Silver Validation

The Silver validation process checks:

- Primary dataset record counts
- Logical key uniqueness
- Country identifier completeness
- Child table referential integrity
- Successful Iceberg table creation

All Silver validation checks passed.

---

## Step 5: Gold Integration

The Gold layer integrates the three Silver datasets into curated
analytical Iceberg tables.

The integration process is implemented in `scripts/integrate.py`.

### Selected WDI Indicators

| Indicator Code | Description |
|---|---|
| NY.GDP.PCAP.KD | GDP per capita, constant 2015 US dollars |
| IT.NET.USER.ZS | Individuals using the Internet, percentage of population |

The integration uses the HDI coverage period of 1990 through 2023.

The selected WDI indicators are transformed from wide year columns
into country-year records.

The resulting WDI dataset contains 9,044 country-year records.

### Join Strategy

The first join integrates WDI and HDI using:

- country_code
- year

The second join integrates the resulting dataset with REST Countries
using:

- country_code

Both integrations use inner joins.

### Join 1: WDI and HDI

| Metric | Records |
|---|---:|
| WDI input records | 9,044 |
| Eligible HDI input records | 5,940 |
| Unmatched WDI records | 3,104 |
| Unmatched HDI records | 0 |
| Matched records | 5,940 |

Before joining, 664 HDI records with missing or nonstandard country
codes were excluded.

Approximately 34.3% of WDI country-year records did not match an
eligible HDI record.

Possible explanations include regional aggregates, economic
classifications, territories, and differences in dataset coverage.

### Join 2: WDI-HDI and REST Countries

| Metric | Records |
|---|---:|
| WDI-HDI input records | 5,940 |
| Eligible REST Countries records | 250 |
| Unmatched WDI-HDI records | 0 |
| Unmatched REST Countries records | 57 |
| Final matched country-year records | 5,940 |

Four REST Countries records with missing country codes were excluded
before the join.

Approximately 22.8% of eligible REST Countries records did not match
the integrated WDI-HDI dataset.

Possible explanations include territories and geographic entities
that are not independently represented in the development datasets.

The final integrated dataset contains 193 distinct countries or
country-level geographic entities.

### Curated Gold Tables

| Table | Grain | Records |
|---|---|---:|
| country_year_development | One record per country and year | 5,940 |
| gdp_hdi_analysis | One eligible record per country and year | 5,863 |
| regional_internet_hdi | One record per region and year | 170 |

#### country_year_development

Contains integrated country-year observations, including country
information, geographic region, GDP per capita, internet usage,
and HDI.

#### gdp_hdi_analysis

Contains country-year observations with non-null GDP per capita,
HDI, and region values.

This table supports Business Question 1.

#### regional_internet_hdi

Contains regional average internet usage, average HDI, and the
number of eligible countries for each region and year.

Only observations with non-null internet usage, HDI, and region
values contribute to the regional averages.

This table supports Business Question 2.

Regional averages are unweighted, meaning each eligible country
contributes equally.

---

## Step 6: Pipeline Validation

Pipeline validation is implemented in:

- scripts/validate_bronze.py
- scripts/validate_silver.py
- scripts/validate.py
- scripts/trace_records.py

### Bronze and Silver Record Counts

| Dataset | Bronze | Silver | Status |
|---|---:|---:|---|
| WDI | 398,468 | 398,468 | PASS |
| REST Countries | 254 | 254 | PASS |
| HDI | 6,604 | 6,604 | PASS |

The primary dataset counts remain unchanged between Bronze and Silver.

Nested REST Countries attributes are additionally represented in
17 separate child tables.

### Gold Record Counts

| Table | Records |
|---|---:|
| country_year_development | 5,940 |
| gdp_hdi_analysis | 5,863 |
| regional_internet_hdi | 170 |

The GDP-HDI analysis table contains 77 fewer records than the
integrated country-year table because observations missing required
analytical values are excluded.

The regional internet-HDI table aggregates eligible country-year
observations into region-year records.

### Gold Key Validation

| Table | Logical Key | Null Keys | Duplicate Keys | Status |
|---|---|---:|---:|---|
| country_year_development | country_code, year | 0 | 0 | PASS |
| gdp_hdi_analysis | country_code, year | 0 | 0 | PASS |
| regional_internet_hdi | region, year | 0 | 0 | PASS |

All Gold logical keys are non-null and unique at their intended grain.

### Manual Record Tracing

Three country-year observations were traced from the original source
databases through Bronze, Silver, and Gold.

The selected observations were Germany, India, and the United States
for 2023.

| Country | GDP per Capita | Internet Usage | HDI | Region |
|---|---:|---:|---:|---|
| Germany | 44,368.99 | 92.48% | 0.959 | Europe |
| India | 2,229.71 | 60.25% | 0.685 | Asia |
| United States | 65,667.28 | 93.53% | 0.938 | Americas |

The corresponding values matched across all pipeline layers.

Values in the table above are rounded for presentation.

### Docker Compose Automation

The entire pipeline, including source database initialization,
extraction, transformation, integration, validation, and serving,
is executed through:

```bash
docker compose up
```

The final end-to-end execution was successfully tested on
December 8, 2026.

The pipeline completed successfully and exited with code 0.

---

## Step 7: Serving Layer

The serving layer is implemented in `scripts/serve.py`.

It registers the Gold Iceberg tables in AWS Glue, validates that
Athena can query them, creates three saved analytical queries,
executes the queries, and exports their results.

### AWS Glue Data Catalog

The Glue database is named `gold`.

The following Iceberg tables are registered:

- gold.country_year_development
- gold.gdp_hdi_analysis
- gold.regional_internet_hdi

Table schemas are retrieved directly from the Iceberg metadata files.

Each Glue table contains the corresponding Iceberg metadata location
and S3 table location.

Existing Glue registrations are updated when the serving script
is rerun.

### Athena Table Validation

Athena record counts were compared against the previously validated
Spark record counts.

| Table | Spark Count | Athena Count | Status |
|---|---:|---:|---|
| country_year_development | 5,940 | 5,940 | PASS |
| gdp_hdi_analysis | 5,863 | 5,863 | PASS |
| regional_internet_hdi | 170 | 170 | PASS |

All three Gold tables were successfully queried through Athena.

### Athena Saved Queries

| SQL File | Saved Query Name | Business Question |
|---|---|---|
| query1.sql | Regional GDP and HDI Analysis | Question 1 |
| query2.sql | High HDI with Lower GDP per Capita | Question 1 |
| query3.sql | Regional Internet Access and HDI | Question 2 |

All three saved queries were created and independently validated.

The serving script checks for existing saved queries before creating
new ones and is designed to update existing queries on subsequent runs.

### Query 1: Regional GDP and HDI Analysis

The first query compares regional average GDP per capita, average HDI,
and Pearson correlation between GDP per capita and HDI in 2023.

| Region | Countries | Average GDP per Capita | Average HDI | Correlation |
|---|---:|---:|---:|---:|
| Europe | 42 | 32,917.32 | 0.898 | 0.779 |
| Asia | 45 | 13,699.83 | 0.771 | 0.771 |
| Americas | 35 | 13,195.63 | 0.778 | 0.738 |
| Oceania | 14 | 11,626.84 | 0.718 | 0.876 |
| Africa | 52 | 2,547.29 | 0.585 | 0.802 |

GDP per capita is measured in constant 2015 US dollars.

All five geographic regions demonstrate a strong positive
correlation between GDP per capita and HDI.

Oceania has the strongest correlation at 0.876, although its sample
contains only 14 countries.

### Query 2: High HDI with Lower GDP per Capita

The second query identifies countries with:

- HDI greater than or equal to 0.800
- GDP per capita below the average of eligible countries in 2023

The query returned 17 qualifying countries.

| Country | Region | GDP per Capita | HDI |
|---|---|---:|---:|
| Chile | Americas | 14,294.71 | 0.878 |
| Argentina | Americas | 12,993.09 | 0.865 |
| Montenegro | Europe | 8,278.02 | 0.862 |
| Bulgaria | Europe | 9,787.77 | 0.845 |
| Romania | Europe | 12,340.82 | 0.845 |
| Georgia | Asia | 6,180.62 | 0.844 |
| Kazakhstan | Asia | 11,453.40 | 0.837 |
| Serbia | Europe | 8,208.48 | 0.833 |
| Costa Rica | Americas | 14,531.50 | 0.833 |
| Russia | Europe | 10,560.47 | 0.832 |
| Belarus | Europe | 6,497.78 | 0.824 |
| Malaysia | Asia | 11,445.39 | 0.819 |
| North Macedonia | Europe | 6,423.99 | 0.815 |
| Armenia | Asia | 5,197.24 | 0.811 |
| Albania | Europe | 6,204.44 | 0.810 |
| Mauritius | Africa | 11,330.73 | 0.806 |
| Bosnia and Herzegovina | Europe | 6,493.32 | 0.804 |

Chile has the highest HDI among the qualifying countries.

Armenia has the lowest GDP per capita among the qualifying countries.

### Query 3: Regional Internet Access and HDI

The third query compares regional average internet usage and HDI
in 2023.

| Region | Countries | Average Internet Usage | Average HDI |
|---|---:|---:|---:|
| Africa | 49 | 42.84% | 0.580 |
| Oceania | 11 | 66.58% | 0.731 |
| Americas | 35 | 77.06% | 0.778 |
| Asia | 41 | 81.82% | 0.784 |
| Europe | 43 | 90.82% | 0.899 |

Africa has the lowest average internet usage and HDI.

Oceania has the second-lowest average internet usage and HDI.

Europe has the highest values for both measurements.

The internet usage gap between Africa and Europe is 47.98
percentage points.

### Business Question 1: Findings

GDP per capita demonstrates a strong positive relationship with HDI
across all five geographic regions, with correlation coefficients
ranging from 0.738 to 0.876.

Europe has the highest average GDP per capita and HDI, while Africa
has the lowest values for both measurements.

However, 17 countries achieved very high HDI scores despite having
below-average GDP per capita.

For example, Georgia achieved an HDI of 0.844 with GDP per capita
of $6,180.62, while Armenia achieved an HDI of 0.811 with GDP per
capita of $5,197.24.

These findings suggest that economic output alone does not fully
explain human development. Education, healthcare, and living
conditions may also contribute to development outcomes, although
their individual effects were not independently measured.

### Business Question 2: Findings

Africa has the lowest average internet usage and HDI among the
five geographic regions, followed by Oceania.

Africa has average internet usage of 42.84% and average HDI of
0.580, compared with Europe's internet usage of 90.82% and
average HDI of 0.899.

The five regions follow the same ranking for internet usage
and HDI.

Africa and Oceania could therefore be prioritized for further
investigation into digital accessibility, infrastructure, and
human development challenges.

The observed relationship does not establish that increased
internet access directly causes improvements in HDI.

### Serving Layer Validation

| Validation | Status |
|---|---|
| Glue database and table registration | PASS |
| Athena Iceberg record counts | PASS |
| Three saved queries created | PASS |
| Saved query definitions validated | PASS |
| Three analytical queries executed | PASS |
| Three CSV result files exported | PASS |
| End-to-end Docker Compose execution | PASS |

---

## Analysis Limitations

- The analytical queries use 2023 because it is the latest common
  year available for HDI analysis.
- Regional averages are unweighted country averages and do not
  account for differences in population size.
- Countries with missing relevant measurements are excluded from
  the corresponding analytical queries.
- The number of eligible countries differs between the GDP-HDI
  and internet-HDI analyses.
- Country code format validation does not independently establish
  ISO membership.
- Geographic classifications follow the supplied REST Countries
  dataset.
- GDP per capita below the eligible-country average is a project-
  specific definition of relatively lower GDP.
- Low internet usage and HDI are interpreted relative to the other
  geographic regions.
- Correlation does not establish causation.

---

## Repository Structure

```text
ds4300-project2/
├── data/                         # Original datasets, not tracked
├── outputs/                      # Generated results, not tracked
├── scripts/
│   ├── download_data.py          # Dataset preparation
│   ├── bootstrap.py              # Source database initialization
│   ├── extract.py                # Bronze extraction
│   ├── validate_bronze.py        # Bronze validation
│   ├── schemas.py                # Explicit Spark schemas
│   ├── spark_config.py           # Spark and Iceberg configuration
│   ├── clean.py                  # Silver transformation
│   ├── validate_silver.py        # Silver validation
│   ├── integrate.py              # Gold integration
│   ├── validate.py               # Pipeline validation
│   ├── trace_records.py          # Source-to-Gold record tracing
│   ├── serve.py                  # Glue and Athena serving layer
│   └── run_pipeline.sh           # Complete pipeline orchestration
├── sql/
│   ├── query1.sql
│   ├── query2.sql
│   └── query3.sql
├── .dockerignore
├── .gitignore
├── compose.yaml
├── Dockerfile
├── requirements.txt
└── README.md
```

---

## Reproducibility and Security

The original dataset snapshots are provided separately through
OneDrive and are not committed to Git.

Generated outputs are also excluded from Git because they can
be reproduced by executing the pipeline.

The project does not require personal AWS credentials. Floci
uses local test credentials for AWS service emulation.

Boto3 is pinned to version 1.40.0 for compatibility with Floci's
Athena API.

The Floci container uses the Docker socket to initialize its
Athena query engine. This configuration is intended for a trusted
local development environment.

The final end-to-end test successfully initialized the source
databases, generated the Bronze, Silver, and Gold layers, validated
the data, registered the Gold tables, and executed all three
Athena analytical queries.

---

## Final Project Status

| Assignment Step | Status |
|---|---|
| Step 1: Dataset Selection | Complete |
| Step 2: Source Database Setup | Complete |
| Step 3: Bronze Extraction | Complete |
| Step 4: Silver Transformation | Complete |
| Step 5: Gold Integration | Complete |
| Step 6: Pipeline Validation | Complete |
| Step 7: Serving Layer | Complete |

All seven assignment steps have been implemented and successfully
executed through Docker Compose.
