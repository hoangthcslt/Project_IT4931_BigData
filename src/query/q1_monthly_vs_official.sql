-- Q1. Monthly entries against official MTA subway ridership, January to June 2016.
WITH by_midpoint AS (
  SELECT date_format(service_date, 'yyyy-MM') AS month, sum(delta_entries) AS entries
  FROM complete_days
  GROUP BY 1
),
by_reading AS (
  SELECT year_month AS month, sum(delta_entries) AS entries
  FROM turnstile
  WHERE year_month BETWEEN '2016-01' AND '2016-06'
  GROUP BY 1
),
official AS (
  SELECT concat(PERIOD_YEAR, '-', lpad(PERIOD_MONTH, 2, '0')) AS month,
         CAST(CAST(MONTHLY_ACTUAL AS DOUBLE) AS BIGINT) AS ridership
  FROM nyct_performance
  WHERE INDICATOR_NAME = 'Total Ridership - Subways' AND PERIOD_YEAR = '2016'
)
SELECT m.month,
       m.entries AS entries,
       o.ridership AS official_ridership,
       round(100.0 * m.entries / o.ridership, 2) AS pct_of_official,
       r.entries AS entries_by_reading_time,
       m.entries - r.entries AS midpoint_minus_reading,
       round(100.0 * (m.entries - r.entries) / r.entries, 3) AS midpoint_vs_reading_pct
FROM by_midpoint m
JOIN official o ON o.month = m.month
JOIN by_reading r ON r.month = m.month
ORDER BY m.month
