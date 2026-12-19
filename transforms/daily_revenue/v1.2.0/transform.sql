-- Sums the wrong status. No order has it, so revenue is NULL. A gate must stop this.
SELECT day, COUNT(*) AS orders,
       CAST(SUM(CASE WHEN status = 'refunded' THEN amount END) AS DECIMAL(18, 2)) AS revenue
FROM {{orders}}
GROUP BY day
