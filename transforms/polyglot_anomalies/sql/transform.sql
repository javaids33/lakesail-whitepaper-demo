WITH stats AS (
  SELECT
    sensor,
    AVG(value) AS mean_val,
    SQRT(GREATEST(0.0, AVG(value * value) - AVG(value) * AVG(value))) AS sd_val
  FROM {{readings}}
  GROUP BY sensor
)
SELECT
  r.reading_id,
  r.sensor,
  r.value,
  ROUND(ABS(r.value - s.mean_val) / s.sd_val, 2) AS z_score
FROM {{readings}} r
JOIN stats s ON r.sensor = s.sensor
WHERE s.sd_val > 0.0
  AND ABS(r.value - s.mean_val) / s.sd_val > 2.0
