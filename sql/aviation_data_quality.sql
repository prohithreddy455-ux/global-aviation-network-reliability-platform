-- Check duplicate airport-date records
SELECT date, airport, COUNT(*) AS record_count
FROM workspace.default.gold_aviation_weather
GROUP BY date, airport
HAVING COUNT(*) > 1;

-- Check missing dates or airports
SELECT COUNT(*) AS invalid_records
FROM workspace.default.gold_aviation_weather
WHERE date IS NULL OR airport IS NULL;

-- Check airport coverage
SELECT airport, COUNT(*) AS daily_records
FROM workspace.default.gold_aviation_weather
GROUP BY airport
ORDER BY airport;
