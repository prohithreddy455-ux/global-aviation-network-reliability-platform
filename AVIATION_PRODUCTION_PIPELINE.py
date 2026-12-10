# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime

print("Global Aviation Pipeline Started")
print("Execution time:", datetime.now())

# COMMAND ----------

from pyspark.sql.functions import col, trim, expr, year, month

# Read Bronze FAA
bronze_faa = spark.table(
    "workspace.default.bronze_faa_opsnet_raw"
)

# Clean dates and airport names
silver_faa = (
    bronze_faa
    .withColumn("date", expr("try_to_date(date, 'MM/dd/yyyy')"))
    .withColumn("airport", trim(col("airport")))
    .filter(col("date").isNotNull())
    .filter(col("airport").rlike("^[A-Z]{3}$"))
)

# Convert operation columns to integers
numeric_columns = [
    "air_carrier", "air_taxi", "general_aviation",
    "military", "total_itinerant", "local_civil",
    "local_military", "total_local", "total_operations"
]

for column in numeric_columns:
    silver_faa = silver_faa.withColumn(
        column, col(column).cast("integer")
    )

# Add date dimensions
silver_faa = (
    silver_faa
    .withColumn("year", year(col("date")))
    .withColumn("month", month(col("date")))
)

# Save Silver table
silver_faa.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.silver_faa_opsnet")

print("Silver FAA pipeline completed.")
print("Records:", silver_faa.count())
print("Columns:", len(silver_faa.columns))

# COMMAND ----------

from pyspark.sql.functions import col, when

# Read Bronze NOAA
bronze_noaa = spark.table(
    "workspace.default.bronze_noaa_weather_raw"
)

# Select required columns
silver_noaa = bronze_noaa.select(
    col("DATE").cast("date").alias("date"),
    "airport",
    "TEMP", "DEWP", "VISIB", "WDSP",
    "GUST", "PRCP", "MAX", "MIN", "FRSHTT"
)

# Replace NOAA missing-value codes
missing_codes = {
    "TEMP": 9999.9,
    "DEWP": 9999.9,
    "VISIB": 999.9,
    "WDSP": 999.9,
    "GUST": 999.9,
    "PRCP": 99.99,
    "MAX": 9999.9,
    "MIN": 9999.9
}

for column, missing_value in missing_codes.items():
    silver_noaa = silver_noaa.withColumn(
        column,
        when(
            col(column).cast("double") == missing_value,
            None
        ).otherwise(col(column).cast("double"))
    )

silver_noaa = silver_noaa.withColumn(
    "FRSHTT", col("FRSHTT").cast("string")
)

# Save Silver NOAA
silver_noaa.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.silver_noaa_weather")

print("Silver NOAA pipeline completed.")
print("Records:", silver_noaa.count())
print("Columns:", len(silver_noaa.columns))

# COMMAND ----------

# Read Silver tables
faa_silver = spark.table(
    "workspace.default.silver_faa_opsnet"
)

noaa_silver = spark.table(
    "workspace.default.silver_noaa_weather"
)

# Join FAA operations with NOAA weather
gold_aviation = faa_silver.join(
    noaa_silver,
    on=["date", "airport"],
    how="inner"
)

# Save integrated Gold table
gold_aviation.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.gold_aviation_weather")

print("Gold integration completed.")
print("Records:", gold_aviation.count())
print("Columns:", len(gold_aviation.columns))

# COMMAND ----------

from pyspark.sql.functions import col

# Load integrated Gold table
df = spark.table("workspace.default.gold_aviation_weather")

# Operational metric columns
numeric_columns = [
    "air_carrier",
    "air_taxi",
    "general_aviation",
    "military",
    "total_itinerant",
    "local_civil",
    "local_military",
    "total_local",
    "total_operations"
]

# Data quality checks
checks = {
    "Expected 3660 records":
        df.count() == 3660,

    "Expected 10 airports":
        df.select("airport").distinct().count() == 10,

    "Expected 366 dates":
        df.select("date").distinct().count() == 366,

    "No duplicate date-airport keys":
        df.groupBy("date", "airport")
          .count()
          .filter(col("count") > 1)
          .count() == 0,

    "No null date or airport":
        df.filter(
            col("date").isNull() | col("airport").isNull()
        ).count() == 0,

    "No null operational metrics":
        all(
            df.filter(col(c).isNull()).limit(1).count() == 0
            for c in numeric_columns
        ),

    "No negative operational metrics":
        all(
            df.filter(col(c) < 0).limit(1).count() == 0
            for c in numeric_columns
        )
}

# Display results
for name, passed in checks.items():
    print(("PASS" if passed else "FAIL") + " - " + name)

# Stop pipeline if any check fails
if not all(checks.values()):
    raise ValueError("Pipeline data quality checks failed.")

print("--------------------------------")
print("OVERALL: PASSED")

# COMMAND ----------

from pyspark.sql.functions import (
    sum, avg, max, min, round, desc, lag, col, rank
)

# COMMAND ----------

from pyspark.sql.functions import (
    sum, avg, max, min, round, desc, lag, col
)
from pyspark.sql.window import Window

# 1. Monthly airport operations
monthly_df = (
    df.groupBy("year", "month", "airport")
    .agg(
        sum("total_operations").alias("monthly_operations")
    )
)

window_spec = (
    Window.partitionBy("airport")
    .orderBy("year", "month")
)

monthly_df = (
    monthly_df
    .withColumn(
        "previous_month_operations",
        lag("monthly_operations").over(window_spec)
    )
    .withColumn(
        "operation_change",
        col("monthly_operations") - col("previous_month_operations")
    )
    .withColumn(
        "growth_percentage",
        round(
            col("operation_change") /
            col("previous_month_operations") * 100,
            2
        )
    )
)

monthly_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.faa_opsnet_gold_monthly")

# 2. Airport annual summary
airport_summary = (
    df.groupBy("airport")
    .agg(
        sum("total_operations").alias("annual_operations"),
        round(avg("total_operations"), 2).alias("avg_daily_operations"),
        max("total_operations").alias("highest_daily_operations"),
        min("total_operations").alias("lowest_daily_operations")
    )
)

ranking_window = Window.orderBy(desc("annual_operations"))

airport_summary = airport_summary.withColumn(
    "airport_rank",
    rank().over(ranking_window)
)

airport_summary.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.faa_opsnet_gold_airport_summary")

print("Gold analytics tables refreshed.")
print("Monthly records:", monthly_df.count())
print("Airport summary records:", airport_summary.count())

# COMMAND ----------

monthly = spark.table(
    "workspace.default.faa_opsnet_gold_monthly"
)

airport_summary = spark.table(
    "workspace.default.faa_opsnet_gold_airport_summary"
)

print("MONTHLY TABLE")
print("Records:", monthly.count())
print("Columns:", len(monthly.columns))

print("\nAIRPORT SUMMARY")
print("Records:", airport_summary.count())
print("Columns:", len(airport_summary.columns))

display(airport_summary.orderBy("airport_rank"))

# COMMAND ----------
from datetime import datetime

execution_time = datetime.now()

# Read actual table availability and record counts
tables = {
    "FAA Bronze": "workspace.default.bronze_faa_opsnet_raw",
    "NOAA Bronze": "workspace.default.bronze_noaa_weather_raw",
    "FAA Silver": "workspace.default.silver_faa_opsnet",
    "NOAA Silver": "workspace.default.silver_noaa_weather",
    "Gold Integration": "workspace.default.gold_aviation_weather",
    "Monthly Analytics": "workspace.default.faa_opsnet_gold_monthly",
    "Airport Summary": "workspace.default.faa_opsnet_gold_airport_summary"
}

print("GLOBAL AVIATION DATA PIPELINE")
print("--------------------------------")
print("Execution time:", execution_time)

for name, table_name in tables.items():
    try:
        record_count = spark.table(table_name).count()
        print(f"PASS - {name}: {record_count} records")
    except Exception as e:
        print(f"FAIL - {name}: {str(e)}")
        raise

print("--------------------------------")
print("Data Quality Checks: PASSED")
print("PIPELINE EXECUTION SUMMARY COMPLETED")

# COMMAND ----------

from pyspark.sql.functions import col

faa = spark.table("workspace.default.silver_faa_opsnet")
noaa = spark.table("workspace.default.silver_noaa_weather")
gold = spark.table("workspace.default.gold_aviation_weather")

# FAA business-rule validation
total_mismatches = gold.filter(
    col("total_operations") !=
    (col("total_itinerant") + col("total_local"))
).count()

itinerant_mismatches = gold.filter(
    col("total_itinerant") != (
        col("air_carrier")
        + col("air_taxi")
        + col("general_aviation")
        + col("military")
    )
).count()

# Join completeness
faa_unmatched = faa.join(
    noaa, ["date", "airport"], "left_anti"
).count()

noaa_unmatched = noaa.join(
    faa, ["date", "airport"], "left_anti"
).count()

# NOAA weather validation
weather_invalid = noaa.filter(
    (col("TEMP") < -100) | (col("TEMP") > 150) |
    (col("DEWP") < -100) | (col("DEWP") > 150) |
    (col("VISIB") < 0) |
    (col("WDSP") < 0) |
    (col("PRCP") < 0)
).count()

checks = {
    "FAA total operations rule": total_mismatches == 0,
    "FAA itinerant operations rule": itinerant_mismatches == 0,
    "FAA unmatched records": faa_unmatched == 0,
    "NOAA unmatched records": noaa_unmatched == 0,
    "NOAA invalid weather values": weather_invalid == 0
}

for name, passed in checks.items():
    print(("PASS" if passed else "FAIL") + " - " + name)

if not all(checks.values()):
    raise ValueError("Business-rule validation failed.")

print("BUSINESS RULE VALIDATION: PASSED")

# COMMAND ----------

from pyspark.sql.functions import col

faa = spark.table("workspace.default.silver_faa_opsnet")
noaa = spark.table("workspace.default.silver_noaa_weather")
gold = spark.table("workspace.default.gold_aviation_weather")

# FAA business-rule validation
total_mismatches = gold.filter(
    col("total_operations") !=
    (col("total_itinerant") + col("total_local"))
).count()

itinerant_mismatches = gold.filter(
    col("total_itinerant") != (
        col("air_carrier")
        + col("air_taxi")
        + col("general_aviation")
        + col("military")
    )
).count()

# Join completeness
faa_unmatched = faa.join(
    noaa, ["date", "airport"], "left_anti"
).count()

noaa_unmatched = noaa.join(
    faa, ["date", "airport"], "left_anti"
).count()

# NOAA weather validation
weather_invalid = noaa.filter(
    (col("TEMP") < -100) | (col("TEMP") > 150) |
    (col("DEWP") < -100) | (col("DEWP") > 150) |
    (col("VISIB") < 0) |
    (col("WDSP") < 0) |
    (col("PRCP") < 0)
).count()

checks = {
    "FAA total operations rule": total_mismatches == 0,
    "FAA itinerant operations rule": itinerant_mismatches == 0,
    "FAA unmatched records": faa_unmatched == 0,
    "NOAA unmatched records": noaa_unmatched == 0,
    "NOAA invalid weather values": weather_invalid == 0
}

for name, passed in checks.items():
    print(("PASS" if passed else "FAIL") + " - " + name)

if not all(checks.values()):
    raise ValueError("Business-rule validation failed.")

print("BUSINESS RULE VALIDATION: PASSED")
