SELECT day, COUNT(*) AS orders, CAST(SUM(amount) AS DECIMAL(18, 2)) AS revenue
FROM {{clean_orders}}
GROUP BY day
