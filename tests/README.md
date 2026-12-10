Testing Guide

1. FAA Dataset Validation

Run the ingestion and validation scripts from the project root:

python src/ingestion/ingest_faa_opsnet.py
python src/validation/validate_faa_opsnet.py

2. Automated Tests

Install dependencies:

pip install -r requirements.txt
pip install pytest

Run tests:

pytest -v tests/test_faa_opsnet.py

3. Expected Validation

- 3,660 records.
- 10 unique airports.
- 366 unique dates.
- No duplicate date-airport keys.
- No missing values in the cleaned FAA dataset.
- No negative numeric values.
- All 10 airports represented on every date.

4. Databricks Pipeline Validation

The production notebook also checks:

- Expected record count.
- Airport coverage.
- Date coverage.
- Duplicate date-airport keys.
- Null date and airport values.

The pipeline stops with an error if its configured data-quality checks fail.
