-- Views shared by the queries. They need tables or views named turnstile and station_reference
-- (Q1 also needs nyct_performance).

-- An interval is assigned to the day of its MIDPOINT: the reading time minus half the interval.
CREATE OR REPLACE TEMP VIEW turnstile_day AS
SELECT *,
       to_date(timestamp_seconds(unix_timestamp(event_timestamp) - CAST(delta_hours * 1800 AS BIGINT)))
         AS service_date
FROM turnstile;

-- Complete days only: 2016-01-01 to 2016-06-30 (December 2015 and July 2016 are partial months,
-- 2015-12-26 and 2016-07-01 are partial days). The year_month filter prunes partitions, it has
-- to include 2016-07 because a reading just after midnight on July 1 belongs to June 30.
CREATE OR REPLACE TEMP VIEW complete_days AS
SELECT * FROM turnstile_day
WHERE year_month BETWEEN '2016-01' AND '2016-07'
  AND service_date BETWEEN DATE '2016-01-01' AND DATE '2016-06-30';

-- Routes come from the official station list, so that a complex shows all its lines even when the
-- turnstile data is mapped to only one of its station records.
CREATE OR REPLACE TEMP VIEW complex_routes AS
SELECT `Complex ID` AS complex_id,
       concat_ws(' ', sort_array(array_distinct(flatten(collect_set(split(`Daytime Routes`, ' ')))))) AS routes
FROM station_reference
GROUP BY `Complex ID`;

CREATE OR REPLACE TEMP VIEW complex_dim AS
SELECT t.complex_id, t.station_names, r.routes,
       CASE t.borough WHEN 'M' THEN 'Manhattan' WHEN 'Bk' THEN 'Brooklyn' WHEN 'Q' THEN 'Queens'
                      WHEN 'Bx' THEN 'Bronx' WHEN 'SI' THEN 'Staten Island' ELSE t.borough END AS borough
FROM (
  SELECT complex_id, concat_ws(' / ', sort_array(collect_set(stop_name))) AS station_names,
         min(borough) AS borough
  FROM turnstile
  GROUP BY complex_id
) t
LEFT JOIN complex_routes r ON r.complex_id = t.complex_id;

CREATE OR REPLACE TEMP VIEW complex_daily AS
SELECT complex_id, service_date, sum(delta_entries) AS entries
FROM complete_days
GROUP BY complex_id, service_date;

-- Daily average = mean of daily totals over distinct dates, never a mean of rows.
CREATE OR REPLACE TEMP VIEW complex_average AS
SELECT complex_id, avg(entries) AS avg_daily_entries, count(*) AS days
FROM complex_daily
GROUP BY complex_id;
