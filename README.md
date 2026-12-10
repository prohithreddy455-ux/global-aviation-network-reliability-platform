# Global Aviation Network Reliability & Disruption Intelligence Data Platform

An end-to-end Data Engineering project integrating FAA airport operations data and NOAA daily weather observations using Databricks, PySpark and Delta Lake.

The objective is to build a structured and repeatable data pipeline that processes data from multiple sources, applies data-quality checks, integrates datasets and produces analytical outputs.

## Architecture

The platform follows a Medallion Architecture:

Bronze → Silver → Gold

![Global Aviation Data Platform Architecture](aviation_architecture.png.jpeg)

## Technology Stack

- Data Platform: Databricks Free Edition
- Processing: Apache Spark, PySpark
- Storage: Delta Lake
- Programming: Python, SQL
- Version Control: Git, GitHub
- Testing & Automation: pytest, GitHub Actions

## Data Sources

### 1. FAA OPSNET – Airport Operations

Official FAA airport operations data.

- 10 selected US airports
- Calendar year 2024
- 3,660 daily airport-level records
- Itinerant and local operational activity

### 2. NOAA GSOD – Weather Observations

Daily weather observations from NOAA weather stations corresponding to the selected airports.

- 10 weather stations
- Calendar year 2024
- 3,660 daily records
- Temperature, dew point, visibility, wind speed, precipitation and other weather measurements

## Data Engineering Implementation

### 1. Bronze Layer – Raw Data

- Loaded FAA OPSNET and NOAA source datasets into Bronze Delta tables.
- Preserved source-level data for downstream processing.
- Used Databricks Unity Catalog managed tables and volumes.

### 2. Silver Layer – Data Cleaning and Transformation

Implemented PySpark transformations to:

- Standardize date and airport fields.
- Convert FAA operational metrics into numeric data types.
- Handle NOAA missing-value codes.
- Clean and prepare datasets for integration.
- Store transformed datasets as Delta tables.

### 3. Gold Layer – Data Integration

- Integrated FAA airport operations with NOAA daily weather observations.
- Used "date" and "airport" as composite join keys.
- Created an integrated analytical dataset with 3,660 records and 25 columns.

### 4. Analytical Data Models

Created three Gold analytical tables:

Table| Purpose
"gold_aviation_weather"| Integrated airport operations and weather observations
"faa_opsnet_gold_monthly"| Monthly airport operations and month-over-month changes
"faa_opsnet_gold_airport_summary"| Annual operations, average daily activity and airport rankings

## Data Quality and Business-Rule Validation

Implemented PySpark validation checks covering:

- Expected record counts, airport coverage and date coverage.
- Duplicate airport-date combinations.
- Null and negative operational metrics.
- FAA total operations consistency.
- FAA itinerant operations consistency.
- FAA–NOAA join completeness.
- NOAA weather value range checks.

The pipeline raises an error when configured validation checks fail.

## Pipeline Orchestration

Created a Databricks notebook named "AVIATION_PRODUCTION_PIPELINE" and configured it as a Databricks Job.

The notebook:

- Reads existing Bronze Delta tables.
- Rebuilds Silver datasets.
- Integrates data into Gold.
- Refreshes analytical tables.
- Executes data-quality and business-rule validations.

The latest verified Databricks Job execution completed successfully.

## Testing and Version Control

- Developed Python ingestion and validation scripts.
- Added pytest test cases for the FAA processed dataset.
- Configured GitHub Actions to execute FAA validation tests on pushes and pull requests to the "main" branch.
- Maintained pipeline source code, SQL queries, documentation and tests in GitHub.

## Repository Structure

Repository Structure

Data

- "data/raw/" – Original source datasets
- "data/processed/" – Cleaned FAA dataset

Source Code

- "src/ingestion/" – FAA data ingestion script
- "src/validation/" – Data validation script

Databricks Pipeline

- "AVIATION_PRODUCTION_PIPELINE.py" – Main PySpark pipeline

Testing

- "tests/" – Automated data-quality tests
- ".github/workflows/" – GitHub Actions workflow

Documentation and Supporting Files

- "docs/" – Project documentation
- "notebooks/" – Notebook resources
- "sql/" – SQL queries
- "aviation_architecture.png.jpeg" – Pipeline architecture diagram
- "requirements.txt" – Python dependencies
- "README.md" – Project overview and documentation

## Project Scope and Limitations

This project works with airport-level operational activity, not individual flight records.

It does not currently provide individual flight routes, flight-level delays, cancellations or verified disruption causes. Weather comparisons can help explore relationships with airport activity but do not establish causation.

The source datasets are preloaded into Bronze tables. The Databricks notebook handles downstream transformations and analytics. Automated external source ingestion and incremental processing are not implemented.

This is a portfolio-scale Data Engineering implementation, not a deployed enterprise production system.

## Key Outcomes

- Integrated two public datasets from different sources.
- Implemented Bronze, Silver and Gold data layers.
- Built reusable PySpark transformation workflows.
- Created Delta Lake analytical datasets.
- Implemented data-quality and business-rule validation.
- Configured Databricks Job orchestration.
- Automated FAA dataset tests using GitHub Actions.

## Author

Rohith Reddy

Project: Global Aviation Network Reliability & Disruption Intelligence Data Platform

Technologies: Databricks | PySpark | Delta Lake | Python | SQL | GitHub
