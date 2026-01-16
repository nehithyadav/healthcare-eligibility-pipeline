# Healthcare Eligibility Ingestion Pipeline

## Overview
This project implements a configuration-driven PySpark pipeline that ingests eligibility files
from multiple healthcare partners with varying formats and produces a unified, standardized dataset.

## Project Structure
- data/        : Sample input files
- config/      : Partner ingestion configurations
- pipeline.py  : Main PySpark pipeline
- README.md    : Instructions and design notes

## How to Run
1. Install Java and Apache Spark
2. Install PySpark:
   pip install pyspark
3. Run the pipeline:
   spark-submit pipeline.py

## Adding a New Partner
1. Add a new entry to config/partners.json with:
   - File path and delimiter
   - Column mappings
   - Date format
   - Partner code
2. No code changes are required.

## Design Notes
- Ingestion and transformations are fully configuration-driven
- Validation ensures required identifiers are present
- Malformed rows are handled gracefully using Spark permissive mode
