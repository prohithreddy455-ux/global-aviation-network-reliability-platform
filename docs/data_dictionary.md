Data Dictionary — Global Aviation Data Platform

1. FAA OPSNET Data

Column| Description
date| Date of airport operations
airport| Three-letter airport code
air_carrier| Air carrier operations
air_taxi| Air taxi operations
general_aviation| General aviation operations
military| Military operations
total_itinerant| Total itinerant operations
local_civil| Local civil operations
local_military| Local military operations
total_local| Total local operations
total_operations| Total airport operations
year| Calendar year
month| Calendar month

2. NOAA Weather Data

Column| Description
TEMP| Mean daily temperature
DEWP| Mean daily dew point
VISIB| Mean daily visibility
WDSP| Mean daily wind speed
GUST| Maximum wind gust
PRCP| Daily precipitation
MAX| Maximum daily temperature
MIN| Minimum daily temperature
FRSHTT| Daily weather event indicators

3. Gold Analytics Tables

Monthly Airport Operations

- monthly_operations: Total operations in a month.
- previous_month_operations: Previous month's operations.
- operation_change: Difference from the previous month.
- growth_percentage: Percentage change from the previous month.

Airport Performance Summary

- annual_operations: Total operations for the year.
- avg_daily_operations: Average daily operations.
- highest_daily_operations: Highest daily operations in one day.
- lowest_daily_operations: Lowest daily operations in one day.
- airport_rank: Ranking based on annual operations.

4. Data Integration

FAA operations and NOAA weather records are joined using:

- date
- airport

Important: The dataset supports airport-level operational analysis and weather association studies. It does not contain individual flight records or prove that weather caused operational changes.
