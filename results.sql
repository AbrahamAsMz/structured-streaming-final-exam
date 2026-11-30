SELECT 'Spark' AS engine, reading_date, location, reading_count,
       avg_temperature_c, max_temperature_c, avg_humidity_pct
FROM sensor_summary
UNION ALL
SELECT 'Flink', reading_date, location, reading_count,
       avg_temperature_c, max_temperature_c, avg_humidity_pct
FROM sensor_summary_flink
ORDER BY engine, reading_date, location;
