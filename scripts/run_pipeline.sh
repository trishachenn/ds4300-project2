#!/bin/bash

set -e

export DATE_LOADED=$(date -u +%Y-%m-%d)

echo "Pipeline extraction date: $DATE_LOADED"

echo "Preparing datasets..."
python -u scripts/download_data.pydd
echo "Dataset preparation completed!"

echo "Loading source databases..."
python -u scripts/bootstrap.py
echo "Source database setup completed!"

echo "Extracting data to Bronze..."
python -u scripts/extract.py
echo "Bronze extraction completed!"

echo "Validating Bronze record counts..."
python -u scripts/validate_bronze.py
echo "Bronze validation completed!"

echo "Transforming Bronze data into Silver Iceberg tables..."
python -u scripts/clean.py
echo "Silver transformation completed!"

echo "Validating Silver Iceberg tables..."
python -u scripts/validate_silver.py
echo "Silver validation completed!"

echo "Integrating Silver datasets into Gold Iceberg tables..."
python -u scripts/integrate.py
echo "Gold integration completed!"

echo "Validating the complete pipeline..."
python -u scripts/validate.py
echo "Pipeline validation completed!"

echo "Tracing sample records..."
python -u scripts/trace_records.py
echo "Record tracing completed!"

echo "Registering Gold tables in Glue and executing Athena queries..."
python -u scripts/serve.py
echo "Serving layer completed!"

echo "=========================================="
echo "ALL PIPELINE STEPS COMPLETED SUCCESSFULLY!"
echo "=========================================="