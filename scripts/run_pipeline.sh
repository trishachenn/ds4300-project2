#!/bin/bash

set -e

echo "Downloading datasets..."

python -u scripts/download_data.py

echo "Dataset downloads completed!"

echo "Loading source databases..."

python -u scripts/bootstrap.py

echo "Source database setup completed!"