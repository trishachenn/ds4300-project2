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
