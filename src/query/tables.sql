-- External tables on HDFS. Dropping them does not delete any data.
CREATE TABLE IF NOT EXISTS turnstile (
  station_id STRING, complex_id STRING, gtfs_stop_id STRING, stop_name STRING, borough STRING,
  daytime_routes STRING, latitude DOUBLE, longitude DOUBLE, ca STRING, unit STRING, scp STRING,
  event_timestamp TIMESTAMP, delta_hours DOUBLE, delta_entries BIGINT, delta_exits BIGINT,
  total_flow BIGINT, day_of_week INT, hour_bucket INT, year_month STRING
) USING PARQUET
PARTITIONED BY (year_month)
LOCATION 'hdfs://namenode:9000/mta/curated/turnstile';

MSCK REPAIR TABLE turnstile;

CREATE TABLE IF NOT EXISTS nyct_performance
USING CSV
OPTIONS (header 'true', encoding 'ISO-8859-1', quote '"', escape '"')
LOCATION 'hdfs://namenode:9000/mta/reference/nyct_performance';

CREATE TABLE IF NOT EXISTS station_reference
USING CSV
OPTIONS (header 'true')
LOCATION 'hdfs://namenode:9000/mta/reference/stations';
