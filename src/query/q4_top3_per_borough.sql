-- Q4. Top 3 station complexes in each borough by average daily entries (window function).
WITH ranked AS (
  SELECT d.borough, a.complex_id, d.station_names, d.routes, a.avg_daily_entries,
         row_number() OVER (PARTITION BY d.borough ORDER BY a.avg_daily_entries DESC, a.complex_id) AS rank_in_borough
  FROM complex_average a
  JOIN complex_dim d ON d.complex_id = a.complex_id
)
SELECT borough, rank_in_borough, complex_id, station_names, routes,
       CAST(round(avg_daily_entries) AS BIGINT) AS avg_daily_entries
FROM ranked
WHERE rank_in_borough <= 3
ORDER BY borough, rank_in_borough
