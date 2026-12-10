Project Scope and Limitations

Data Coverage

- FAA OPSNET data covers 10 selected U.S. airports during 2024.
- NOAA weather data covers the corresponding airport weather stations and dates.
- The integrated dataset contains 3,660 airport-date records.

Current Capabilities

- Airport-level operational analysis.
- Monthly operations and growth calculations.
- Annual airport performance summaries.
- Integration of daily weather observations with airport operations.
- Data quality validation and repeatable Silver-to-Gold transformations.

Limitations

- No individual flight-level records.
- No individual flight departure or arrival delay analysis.
- No flight cancellation analysis.
- No verified disruption-cause classification.
- Weather associations do not establish causation.
- FAA local-operation values in the source report are zero, so meaningful local-operation analysis is not supported.
- Bronze source data is preloaded; the production notebook rebuilds Silver and Gold layers from existing Bronze tables rather than automatically downloading source data.

Deployment Scope

This is a portfolio project implemented using Databricks Free Edition and Delta tables. It demonstrates data engineering concepts but is not a production enterprise deployment.

Future Improvements

- Integrate official flight-level datasets.
- Automate source-data ingestion.
- Add historical incremental processing.
- Add pipeline monitoring and failure notifications.
