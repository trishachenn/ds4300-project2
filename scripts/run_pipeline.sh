#!/bin/bash

set -e

echo "Downloading datasets..."
python -u scripts/download_data.py
echo "Dataset downloads completed!"

echo "Loading source databases..."
python -u scripts/bootstrap.py
echo "Source database setup completed!"

echo "Extracting data to Bronze..."
python -u scripts/extract.py
echo "Bronze extraction completed!"

echo "Validating Bronze record counts..."
python -u scripts/validate_bronze.py
echo "Bronze validation completed!"