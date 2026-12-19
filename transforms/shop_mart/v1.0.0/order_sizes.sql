SELECT size, COUNT(*) AS orders, CAST(SUM(amount) AS DECIMAL(18, 2)) AS revenue
FROM (
  SELECT amount, CASE WHEN amount < 50 THEN 'small' WHEN amount < 250 THEN 'medium' ELSE 'large' END AS size
  FROM {{clean_orders}}
) AS sized
GROUP BY size
