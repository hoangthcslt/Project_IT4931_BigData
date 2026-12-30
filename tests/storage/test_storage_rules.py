"""Fixture tests for the pure-Python parts of src/storage (no Spark, Kafka or HDFS needed)."""

import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

from src.storage.compare_engines import VARIANTS, walk  # noqa: E402
from src.storage.hdfs_util import parse_offset_log  # noqa: E402

RULES = {name: settings for name, _, settings in VARIANTS}
YM = "2016-01"
H = 3600


def row(seconds, entries, regular=True):
    return (seconds, entries, entries, regular, YM)


def deltas(rows, variant):
    return [de for _, de, _ in walk(rows, **RULES[variant])]


def test_close_audit_reading_dropped_in_both_local_and_spark():
    rows = [row(0, 100), row(60, 101, regular=False), row(4 * H, 200)]
    assert deltas(rows, "local") == [100]
    assert deltas(rows, "spark") == [100]
    assert deltas(rows, "keep_close_audit") == [1, 99]


def test_out_of_order_rows_are_recovered_by_sorting():
    rows = [row(0, 100), row(8 * H, 300), row(4 * H, 200)]  # file order is not time order
    assert deltas(rows, "local") == [200]
    assert deltas(rows, "spark") == [100, 100]


def test_equal_timestamps_keep_the_regular_row_in_spark():
    rows = [row(0, 100), row(4 * H, 150, regular=False), row(4 * H, 200)]
    assert deltas(rows, "sort_by_time") == [50]
    assert deltas(rows, "spark") == [100]


def test_rollover_and_gap_are_dropped_and_move_the_reference():
    rows = [row(0, 1000), row(4 * H, 5), row(8 * H, 25), row(40 * H, 30)]
    assert deltas(rows, "local") == [20]


def test_parse_offset_log():
    text = 'v1\n{"batchWatermarkMs":0}\n{"t":{"0":42}}\n'
    assert parse_offset_log(text, "t") == 42
