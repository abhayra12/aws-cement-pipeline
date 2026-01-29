# Lambda Layer Build Script
# Run this script to create the Lambda layer package

#!/bin/bash
set -e

LAYER_DIR="python/lib/python3.11/site-packages"

echo "Creating Lambda layer directory structure..."
mkdir -p $LAYER_DIR

echo "Installing dependencies..."
pip install -r requirements.txt -t $LAYER_DIR --upgrade

echo "Creating layer zip..."
zip -r lambda_layer.zip python

echo "Lambda layer created: lambda_layer.zip"
echo "Upload this to AWS Lambda Layers or use with Terraform"
