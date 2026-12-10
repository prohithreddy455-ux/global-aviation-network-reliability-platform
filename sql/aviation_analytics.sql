-- Monthly airport operations
SELECT
    airport,
    year,
    month,
    monthly_operations,
    previous_month_operations,
    operation_change,
    growth_percentage
FROM workspace.default.faa_opsnet_gold_monthly
ORDER BY airport, year, month;


-- Annual airport performance
SELECT
    airport,
    annual_operations,
    avg_daily_operations,
    highest_daily_operations,
    lowest_daily_operations,
    airport_rank
FROM workspace.default.faa_opsnet_gold_airport_summary
ORDER BY airport_rank;
