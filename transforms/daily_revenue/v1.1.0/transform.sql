-- "Simplified" query. The cancelled filter was lost, so revenue is overstated.
-- Every quality gate still passes: this is the bug that needs a rollback.
SELECT day, COUNT(*) AS orders, CAST(SUM(amount) AS DECIMAL(18, 2)) AS revenue
FROM {{orders}}
GROUP BY day
