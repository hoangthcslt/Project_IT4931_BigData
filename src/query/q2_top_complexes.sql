-- Q2. Top 10 station complexes by average daily entries, January to June 2016.
SELECT row_number() OVER (ORDER BY a.avg_daily_entries DESC, a.complex_id) AS rank,
       a.complex_id, d.station_names, d.routes, d.borough,
       CAST(round(a.avg_daily_entries) AS BIGINT) AS avg_daily_entries,
       a.days
FROM complex_average a
JOIN complex_dim d ON d.complex_id = a.complex_id
ORDER BY rank
LIMIT 10
