-- Q5. Days whose system-wide entries are unusual for their weekday.
-- Robust z-score = 0.6745 * (day - median) / MAD, flagged when its absolute value exceeds 3.5.
WITH daily AS (
  SELECT service_date, date_format(service_date, 'EEEE') AS weekday, sum(delta_entries) AS entries
  FROM complete_days
  GROUP BY service_date
),
med AS (
  SELECT weekday, percentile(entries, 0.5) AS median_entries, count(*) AS days_compared
  FROM daily
  GROUP BY weekday
),
mad AS (
  SELECT d.weekday, percentile(abs(d.entries - m.median_entries), 0.5) AS mad_entries
  FROM daily d
  JOIN med m ON m.weekday = d.weekday
  GROUP BY d.weekday
)
SELECT d.service_date, d.weekday, d.entries,
       CAST(round(m.median_entries) AS BIGINT) AS weekday_median,
       CAST(round(a.mad_entries) AS BIGINT) AS weekday_mad,
       round(0.6745 * (d.entries - m.median_entries) / a.mad_entries, 2) AS robust_z,
       round(100.0 * (d.entries / m.median_entries - 1), 1) AS pct_vs_median,
       CASE WHEN d.entries > m.median_entries THEN 'high' ELSE 'low' END AS direction
FROM daily d
JOIN med m ON m.weekday = d.weekday
JOIN mad a ON a.weekday = d.weekday
WHERE a.mad_entries > 0 AND abs(0.6745 * (d.entries - m.median_entries) / a.mad_entries) > 3.5
ORDER BY d.service_date
