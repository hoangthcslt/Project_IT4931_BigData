"""
Run the real .sql files on a tiny fixture. Needs pyspark (runs in the Spark container).
"""

import os
import sys
from datetime import date, datetime, timedelta

import pytest

pytest.importorskip("pyspark")

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

from pyspark.sql import SparkSession  # noqa: E402

from src.query.sql_util import execute_file, query_files, statements  # noqa: E402

SCHEMA = ("complex_id string, stop_name string, borough string, daytime_routes string, "
          "event_timestamp timestamp, delta_hours double, delta_entries bigint, year_month string")


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").appName("test-query-sql")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.ui.enabled", "false").getOrCreate())
    yield session
    session.stop()


def reading(when, entries, complex_id="1", hours=4.0, borough="M"):
    # Naive datetimes are converted with the Python process time zone, UTC in the container.
    return (complex_id, "A St", borough, "1 2", when, hours, entries, when.strftime("%Y-%m"))


def load(spark, rows):
    spark.createDataFrame(rows, SCHEMA).createOrReplaceTempView("turnstile")
    spark.createDataFrame([("1", "1 2"), ("1", "3")], "`Complex ID` string, `Daytime Routes` string") \
        .createOrReplaceTempView("station_reference")
    execute_file(spark, "views.sql")


def run(spark, number):
    return [r.asDict() for r in spark.sql(statements(query_files()[number])[0]).collect()]


def test_day_is_taken_from_the_interval_midpoint(spark):
    load(spark, [
        reading(datetime(2016, 1, 2, 0, 0), 1),   # 20:00-00:00 belongs to January 1
        reading(datetime(2016, 1, 2, 3, 0), 2),   # 23:00-03:00, midpoint 01:00 January 2
        reading(datetime(2016, 7, 1, 1, 0), 4),   # midpoint June 30, stored in partition 2016-07
        reading(datetime(2016, 1, 1, 1, 0), 8),   # midpoint December 31, excluded
    ])
    rows = spark.sql("SELECT service_date, sum(delta_entries) e FROM complete_days GROUP BY 1").collect()
    assert {r["service_date"]: r["e"] for r in rows} == {
        date(2016, 1, 1): 1, date(2016, 1, 2): 2, date(2016, 6, 30): 4}


def test_complex_shows_every_route_of_the_station_list(spark):
    load(spark, [reading(datetime(2016, 1, 4, 12, 0), 10)])
    row = spark.sql("SELECT routes, borough FROM complex_dim").first()
    assert (row["routes"], row["borough"]) == ("1 2 3", "Manhattan")


def test_weekday_weekend_average_uses_daily_totals(spark):
    # Monday 4 January has two rows, Tuesday one, Saturday one.
    load(spark, [
        reading(datetime(2016, 1, 4, 12, 0), 10), reading(datetime(2016, 1, 4, 16, 0), 30),
        reading(datetime(2016, 1, 5, 12, 0), 20), reading(datetime(2016, 1, 9, 12, 0), 15),
    ])
    row = run(spark, "3")[0]
    assert (row["weekday_avg_entries"], row["weekend_avg_entries"]) == (30, 15)  # not 20 = row average
    assert (row["weekdays"], row["weekend_days"], row["weekend_pct_of_weekday"]) == (2, 1, 50.0)


def test_unusual_days_use_median_and_mad_per_weekday(spark):
    mondays = [datetime(2016, 1, 4, 12, 0) + timedelta(weeks=i) for i in range(7)]
    values = [100, 102, 98, 101, 99, 100, 10]
    sundays = [reading(d - timedelta(days=1), 10) for d in mondays]  # low, but normal for a Sunday
    load(spark, [reading(d, v) for d, v in zip(mondays, values)] + sundays)
    flagged = run(spark, "5")
    assert [(r["service_date"], r["direction"]) for r in flagged] == [(date(2016, 2, 15), "low")]
    assert (flagged[0]["weekday_median"], flagged[0]["weekday_mad"]) == (100, 1)
