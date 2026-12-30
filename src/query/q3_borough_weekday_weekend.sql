-- Q3. Average daily entries per borough, weekday (Mon-Fri, holidays included) against weekend.
WITH borough_daily AS (
  SELECT d.borough, c.service_date, sum(c.entries) AS entries
  FROM complex_daily c
  JOIN complex_dim d ON d.complex_id = c.complex_id
  GROUP BY d.borough, c.service_date
),
typed AS (
  SELECT *, CASE WHEN dayofweek(service_date) IN (1, 7) THEN 'weekend' ELSE 'weekday' END AS day_type
  FROM borough_daily
)
SELECT borough,
       CAST(round(avg(CASE WHEN day_type = 'weekday' THEN entries END)) AS BIGINT) AS weekday_avg_entries,
       CAST(round(avg(CASE WHEN day_type = 'weekend' THEN entries END)) AS BIGINT) AS weekend_avg_entries,
       round(100.0 * avg(CASE WHEN day_type = 'weekend' THEN entries END)
                   / avg(CASE WHEN day_type = 'weekday' THEN entries END), 1) AS weekend_pct_of_weekday,
       count(CASE WHEN day_type = 'weekday' THEN 1 END) AS weekdays,
       count(CASE WHEN day_type = 'weekend' THEN 1 END) AS weekend_days
FROM typed
GROUP BY borough
ORDER BY weekday_avg_entries DESC
