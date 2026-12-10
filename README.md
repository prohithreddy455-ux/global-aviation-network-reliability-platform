Global Aviation Network Reliability & Disruption Intelligence Data Platform
## Architecture Diagram

![Global Aviation Data Platform Architecture](aviation_architecture.png.jpeg)

Project Overview

An end-to-end Data Engineering portfolio project that integrates FAA airport operations data with NOAA daily weather observations to build an analytical data platform using Apache Spark and Delta Lake on Databricks.

The platform processes airport-level operational activity, enriches it with weather observations, performs data-quality validation, and generates analytical datasets.

Architecture

Bronze → Silver → Gold

- Bronze: Stores raw FAA OPSNET and NOAA GSOD source data.
- Silver: Cleans, standardizes, validates, and transforms operational and weather data.
- Gold: Integrates FAA and NOAA datasets and generates monthly and airport-level analytical tables.

Technology Stack

- Databricks Free Edition
- Apache Spark / PySpark
- Delta Lake
- Python
- SQL
- GitHub
- FAA OPSNET
- NOAA Global Summary of the Day (GSOD)

Data Sources

1. FAA OPSNET

- Airport-level operations data.
- 10 selected US airports.
- Calendar year 2024.
- 3,660 daily airport records.

2. NOAA GSOD

- Daily weather observations.
- Weather records mapped to the 10 selected airports.
- Calendar year 2024.
- 3,660 daily airport records.

Data Engineering Implementation

- Raw data ingestion into Bronze Delta tables.
- Data cleaning and standardization.
- Date and airport validation.
- Conversion of operational measures to numeric types.
- Handling of NOAA missing-value codes.
- FAA and NOAA integration using date and airport keys.
- Delta Lake table creation and refresh.
- Monthly operational aggregation.
- Month-over-month operational change and growth calculations.
- Annual airport activity summaries and rankings.

Data Quality

Implemented automated checks for:

- Expected record counts.
- Airport and date coverage.
- Duplicate date-airport keys.
- Null key values.
- FAA operational business-rule consistency.
- Weather value ranges.

The pipeline stops when its configured Gold data-quality checks fail.

Gold Analytical Tables

Table| Purpose
gold_aviation_weather| Integrated FAA and NOAA data
faa_opsnet_gold_monthly| Monthly airport operations and growth
faa_opsnet_gold_airport_summary| Annual operations and airport rankings

Pipeline Automation

Created a Databricks notebook named "AVIATION_PRODUCTION_PIPELINE" and configured it as a Databricks Job.

Latest execution status: Succeeded
Latest execution duration: 1 minute 1 second

Project Scope and Limitations

This project analyzes airport-level operations and daily weather observations. It does not contain individual flight records, flight-level delays, cancellations, or verified disruption causes. Weather comparisons identify potential associations, not proven causation.

Outcome

Built a repeatable, validation-driven Databricks transformation workflow using a Bronze-Silver-Gold architecture, Delta Lake storage, integrated data sources, and analytical outputs.
