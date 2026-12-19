-- Revenue per day. Cancelled orders do not count.
SELECT day, COUNT(*) AS orders, CAST(SUM(amount) AS DECIMAL(18, 2)) AS revenue
FROM {{orders}}
WHERE status <> 'cancelled'
GROUP BY day
