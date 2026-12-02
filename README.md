# ds4300-project2
Development Economics ELT Pipeline using Docker, PostgreSQL, MongoDB, Spark, Iceberg, and AWS.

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
