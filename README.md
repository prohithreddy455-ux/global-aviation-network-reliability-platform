✈️ Global Aviation Network Reliability & Disruption Intelligence Data Platform

A Data Engineering project that works with real-world airport operations data to explore aviation activity and operational reliability.

📌 About the Project

This project uses official FAA OPSNET data for 10 major airports in the United States, covering the year 2024.

The main goal is to build a data pipeline that collects, cleans, validates, and prepares airport operations data for further analysis.

🛠️ Tech Stack

- Python
- Pandas
- SQL
- Git & GitHub
- Pytest
- Azure Data Factory (upcoming)
- Azure Data Lake Storage Gen2 (upcoming)

📂 Data Source

FAA OPSNET – Official airport operations data from the Federal Aviation Administration.

The dataset includes daily counts of:

- Air Carrier
- Air Taxi
- General Aviation
- Military
- Itinerant Operations
- Local Operations
- Total Operations

Note: This dataset contains airport-level operation counts, not individual flight details.

📊 Dataset

Details| Value
Year| 2024
Airports| 10
Records| 3,660
Coverage| 366 days
Data level| Daily airport operations

⚙️ What I've Built So Far

- Collected the original FAA OPSNET report.
- Cleaned and transformed the raw data using Python.
- Generated a structured CSV dataset.
- Added data quality checks.
- Created automated tests using Pytest.

✅ Validation Results

- 10 airports verified
- No duplicate records
- No missing values
- No negative operation values
- Complete 2024 date coverage
- All 10 airports covered daily

Test result: "1 passed"

📁 Repository Structure

data/
 ├── raw/
 └── processed/
src/
 ├── ingestion/
 └── validation/
sql/
notebooks/
tests/
docs/
README.md
requirements.txt

🚀 What's Next?

- Connect Azure Data Lake Storage Gen2.
- Build ingestion pipelines using Azure Data Factory.
- Add SQL transformations and analytics.
- Integrate weather data.
- Develop airport reliability and disruption analysis.

---

Building this project step by step, from raw data to a cloud-based data engineering platform.
