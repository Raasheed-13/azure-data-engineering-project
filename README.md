# Incremental Employee ETL Pipeline Using PySpark and Delta Lake

## Project Overview

This project demonstrates a local incremental ETL pipeline
built using Python, Apache Spark, and Delta Lake.

The pipeline processes employee records, identifies new or
modified data using a watermark, removes duplicate records,
and performs incremental updates using Delta Lake MERGE.

## Technologies Used

- Python 3.11
- PySpark 3.5.3
- Delta Lake 3.2.1
- Java 17
- Visual Studio Code

## Pipeline Architecture

CSV Source
    |
    v
PySpark Extraction
    |
    v
Watermark Filtering
    |
    v
Deduplication
    |
    v
Delta Lake MERGE
    |
    v
Target Validation
    |
    v
Watermark Update

## Features

### 1. Incremental Data Extraction

Extracts records modified after the previous
successful watermark.

### 2. Deduplication

Uses ROW_NUMBER with employee ID and last-modified
date to retain the latest employee record.

### 3. Delta Lake MERGE

Updates existing employee records and inserts
new employee records.

### 4. Watermark Management

Stores the last successfully processed date
in a local text file.

### 5. Error Handling

Uses Python logging to capture pipeline errors
and execution information.

### 6. Idempotent Processing

Uses employee IDs and conditional MERGE operations
to avoid duplicate inserts during repeated processing.

## Project Structure

azure-data-engineering-project/
    incremental_etl.py
    employees_initial.csv
    employees_incremental.csv
    README.md
    requirements.txt

Generated locally:
    employee_delta/
    watermark.txt
    pipeline.log

## Setup

Create a Python virtual environment.

Install the dependencies:

pip install -r requirements.txt

Ensure Java 17 is installed and configured.

## Execution

Run:

python incremental_etl.py

## Testing

The following scenarios were tested:

1. Initial employee data loading
2. Incremental employee insertion
3. Employee salary updates
4. Repeated execution without duplicate records
5. Empty incremental batches
6. Missing source file failure
7. Recovery after restoring the source file

## Limitations

This project is a local ETL implementation.

It does not currently include live Azure Data Factory
or Azure Databricks orchestration.

Additional production considerations include:

- Late-arriving records
- Source change tracking
- Invalid-record handling
- Watermark consistency
- Monitoring and alerting
- Concurrent execution control

## Future Improvements

- Integrate with Azure Data Factory
- Read source files directly from ADLS Gen2
- Implement Bronze, Silver, and Gold layers
- Add automated tests
- Implement rejected-record logging
- Add cloud-based orchestration

## Author

Raasheed Abdul
