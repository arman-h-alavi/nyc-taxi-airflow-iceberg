SELECT
    CAST(tpep_pickup_datetime AS DATE) AS trip_date,
    COUNT(*)                           AS trip_count,
    ROUND(AVG(duration_minutes), 2)    AS avg_duration_minutes
FROM iceberg.nyc_taxi.yellow_trips
GROUP BY CAST(tpep_pickup_datetime AS DATE)
ORDER BY trip_date
