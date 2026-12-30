"""
Explains what happened to the smoke-test events between Kafka and Elasticsearch.

Reads the Spark streaming progress log, the Kafka records of this run and the
window documents in Elasticsearch, then prints one JSON summary.

Late events are derived from the watermarks and Kafka offset ranges in that log.
Spark 3.4 filters late rows of micro-batch N with the watermark of batch N-1 (the
watermark reported for batch N is only used to evict state). A 15-minute window
sliding by 1 minute is discarded when window_end <= that late-row watermark.
"""

import argparse
import json
import urllib.request
from datetime import datetime, timedelta, timezone

PROGRESS_MARKER = "Streaming query made progress:"
TS_FORMAT = "%Y-%m-%d %H:%M:%S"


def parse_progress(log_text):
    """Return the progress JSON objects found in a Spark driver log."""
    decoder = json.JSONDecoder()
    found = []
    pos = log_text.find(PROGRESS_MARKER)
    while pos >= 0:
        start = log_text.find("{", pos)
        if start < 0:
            break
        try:
            found.append(decoder.raw_decode(log_text, start)[0])
        except ValueError:
            pass
        pos = log_text.find(PROGRESS_MARKER, pos + len(PROGRESS_MARKER))
    return found


def batch_ranges(progress, topic, partition="0"):
    """[(batch_id, start_offset, end_offset, late-row watermark)] for batches that read rows."""
    ranges = []
    late_mark = datetime(1970, 1, 1)
    for p in progress:
        mark = p.get("eventTime", {}).get("watermark")
        mark_dt = datetime.strptime(mark[:19], "%Y-%m-%dT%H:%M:%S") if mark else late_mark
        if not p.get("numInputRows"):
            # Idle and no-data batches still advance the watermark used by the next batch.
            late_mark = mark_dt
            continue
        src = p["sources"][0]
        start = (src.get("startOffset") or {}).get(topic, {}).get(partition, 0)
        end = src["endOffset"][topic][partition]
        ranges.append((p["batchId"], start, end, late_mark))
        late_mark = mark_dt
    return ranges


def windows_of(ts):
    """Start times of the fifteen 15-minute windows (1-minute slide) that contain ts."""
    base = ts.replace(second=0, microsecond=0)
    return [base - timedelta(minutes=m) for m in range(15)]


def classify(events, watermark):
    """
    events: [(station_id, event datetime)] of one micro-batch.
    Returns (surviving (station, window_start) set, fully dropped count, partly dropped count).
    """
    kept, full, partial = set(), 0, 0
    for station, ts in events:
        starts = windows_of(ts)
        alive = [s for s in starts if s + timedelta(minutes=15) > watermark]
        if not alive:
            full += 1
        elif len(alive) < len(starts):
            partial += 1
        kept.update((station, s) for s in alive)
    return kept, full, partial


def es_windows(es_host, index):
    """All distinct (station_id, window_start) pairs and the document count of an index."""
    keys, after = set(), None
    while True:
        composite = {
            "size": 5000,
            "sources": [
                {"s": {"terms": {"field": "station_id"}}},
                {"w": {"terms": {"field": "window_start"}}},
            ],
        }
        if after:
            composite["after"] = after
        body = json.dumps({"size": 0, "track_total_hits": True,
                           "aggs": {"k": {"composite": composite}}}).encode()
        req = urllib.request.Request(f"{es_host}/{index}/_search", data=body,
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.load(resp)
        agg = data["aggregations"]["k"]
        for b in agg["buckets"]:
            start = datetime.fromtimestamp(b["key"]["w"] / 1000, timezone.utc).replace(tzinfo=None)
            keys.add((b["key"]["s"], start))
        after = agg.get("after_key")
        if not after:
            return keys, data["hits"]["total"]["value"]


def read_events(bootstrap, topic, start, end):
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False,
                             consumer_timeout_ms=15000)
    tp = TopicPartition(topic, 0)
    consumer.assign([tp])
    consumer.seek(tp, start)
    events = {}
    for msg in consumer:
        if msg.offset >= end:
            break
        value = json.loads(msg.value)
        events[msg.offset] = (str(value["station_id"]),
                              datetime.strptime(value["event_timestamp"], TS_FORMAT))
        if msg.offset == end - 1:
            break
    consumer.close()
    return events


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", required=True)
    ap.add_argument("--start-offset", type=int, required=True)
    ap.add_argument("--end-offset", type=int, required=True)
    ap.add_argument("--bootstrap-servers", default="kafka:29092")
    ap.add_argument("--topic", default="mta-turnstile-stream")
    ap.add_argument("--es-host", default="http://elasticsearch:9200")
    ap.add_argument("--index", default="mta-realtime-flow")
    args = ap.parse_args()

    with open(args.log, encoding="utf-8", errors="replace") as f:
        progress = parse_progress(f.read())
    ranges = batch_ranges(progress, args.topic)
    events = read_events(args.bootstrap_servers, args.topic, args.start_offset, args.end_offset)

    expected_all, expected_kept = set(), set()
    full = partial = 0
    batches = []
    for batch_id, start, end, mark in ranges:
        chunk = [events[o] for o in range(start, end) if o in events]
        kept, f_cnt, p_cnt = classify(chunk, mark)
        expected_kept |= kept
        full += f_cnt
        partial += p_cnt
        batches.append({"batch": batch_id, "events": len(chunk), "late_row_watermark": mark.isoformat(),
                        "events_fully_dropped": f_cnt})
    for station, ts in events.values():
        expected_all.update((station, s) for s in windows_of(ts))

    indexed, doc_count = es_windows(args.es_host, args.index)
    state_dropped = sum(op.get("numRowsDroppedByWatermark", 0)
                        for p in progress for op in p.get("stateOperators", []))
    print(json.dumps({
        "kafka_events_in_run": len(events),
        "spark_input_rows": sum(p.get("numInputRows", 0) for p in progress),
        "micro_batches_with_data": len(ranges),
        "spark_metric_numRowsDroppedByWatermark": state_dropped,
        "events_fully_dropped_late": full,
        "events_partly_dropped_late": partial,
        "station_windows_if_nothing_dropped": len(expected_all),
        "station_windows_expected_after_drops": len(expected_kept),
        "station_windows_in_elasticsearch": len(indexed),
        "expected_windows_missing_from_es": len(expected_kept - indexed),
        "es_windows_not_expected": len(indexed - expected_kept),
        "elasticsearch_documents": doc_count,
        "duplicate_documents": doc_count - len(indexed),
        "batches": batches,
    }, indent=2))


if __name__ == "__main__":
    main()
