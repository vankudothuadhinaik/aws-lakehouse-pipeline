SELECT
    event_date,
    COUNT(*) AS active_orders_last_changed,
    SUM(amount) AS active_order_value
FROM adhi_lakehouse_lake.current_orders
WHERE event_type <> 'cancelled'
GROUP BY event_date
ORDER BY event_date;

-- Inspect quality counts written as an Iceberg table by the Glue job.
SELECT *
FROM adhi_lakehouse_lake.quality_report;
