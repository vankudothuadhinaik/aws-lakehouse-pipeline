SELECT
    event_date,
    COUNT(*) AS current_order_count,
    SUM(amount) AS current_order_value
FROM adhi_lakehouse_lake.current_orders
GROUP BY event_date
ORDER BY event_date;

-- Inspect quality counts written as an Iceberg table by the Glue job.
SELECT *
FROM adhi_lakehouse_lake.quality_report;
