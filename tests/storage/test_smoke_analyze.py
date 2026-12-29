"""Fixture tests for scripts/smoke_analyze.py (no Kafka, Spark or Elasticsearch needed)."""

import importlib.util
import os
from datetime import datetime

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
_spec = importlib.util.spec_from_file_location("smoke_analyze", os.path.join(ROOT, "scripts", "smoke_analyze.py"))
smoke = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(smoke)

LOG = """26/01/01 INFO MicroBatchExecution: Streaming query made progress: {
  "batchId" : 0,
  "numInputRows" : 2,
  "eventTime" : { "watermark" : "1970-01-01T00:00:00.000Z" },
  "stateOperators" : [ { "numRowsDroppedByWatermark" : 0 } ],
  "sources" : [ { "startOffset" : null, "endOffset" : { "t" : { "0" : 2 } } } ]
}
26/01/01 WARN other: noise
"""


def test_parse_progress_and_ranges():
    progress = smoke.parse_progress(LOG)
    assert len(progress) == 1
    assert smoke.batch_ranges(progress, "t") == [(0, 0, 2, datetime(1970, 1, 1))]


def test_classify_full_partial_and_on_time():
    mark = datetime(2016, 1, 1, 12, 0)
    events = [
        ("a", datetime(2016, 1, 1, 12, 30)),  # on time: 15 windows
        ("b", datetime(2016, 1, 1, 11, 50)),  # partly late: windows ending 12:01..12:05 survive
        ("c", datetime(2016, 1, 1, 11, 45)),  # fully late: newest window ends exactly at the watermark
    ]
    kept, full, partial = smoke.classify(events, mark)
    assert (full, partial) == (1, 1)
    assert sum(1 for s, _ in kept if s == "a") == 15
    assert sum(1 for s, _ in kept if s == "b") == 5


def test_batch_uses_previous_batch_watermark_for_late_rows():
    def batch(n, rows, start, end, mark):
        return {"batchId": n, "numInputRows": rows, "eventTime": {"watermark": mark},
                "sources": [{"startOffset": {"t": {"0": start}}, "endOffset": {"t": {"0": end}}}]}

    progress = [
        batch(1, 3, 0, 3, "1970-01-01T00:00:00.000Z"),
        batch(2, 4, 3, 7, "2016-01-01T11:15:00.000Z"),
        batch(3, 2, 7, 9, "2016-01-01T22:50:00.000Z"),
    ]
    marks = [r[3] for r in smoke.batch_ranges(progress, "t")]
    assert marks == [datetime(1970, 1, 1), datetime(1970, 1, 1), datetime(2016, 1, 1, 11, 15)]
