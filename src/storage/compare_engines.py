"""
Explain, step by step, why the Spark cleaning job and the local engine of clean_turnstile.py
keep different rows. Runs on the host with the standard library only (no Spark needed).

Both engines' row rules are re-implemented here with switches. The result is only trusted if
  * variant "local" reproduces the local engine exactly, and
  * variant "spark" reproduces the Parquet written by the Spark job exactly (--spark-stats).
The intermediate variants switch one rule at a time, so each step quantifies one cause.
"""

import argparse
import calendar
import csv
import glob
import gzip
import json
import os
import sys
import time
from array import array
from collections import defaultdict

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)
from src.batch.clean_turnstile import MAX_RATE_PER_HOUR  # noqa: E402
from src.batch.entity_resolution import StationEntityResolver  # noqa: E402

FIELDS = 4  # epoch, entries, exits, flags (year*1000 + month*10 + is_regular)

# name -> (rule switched relative to the previous variant, settings)
VARIANTS = [
    ("local", "local engine rules", dict(drop_close_audit=True, by_time=False, prefer_regular=False)),
    ("keep_close_audit", "legacy Spark (pre-B8) keeps non-REGULAR readings < 15 min after the previous one",
     dict(drop_close_audit=False, by_time=False, prefer_regular=False)),
    ("sort_by_time", "Spark orders by timestamp and de-duplicates, not by file order",
     dict(drop_close_audit=True, by_time=True, prefer_regular=False)),
    ("spark", "Spark (post-B8) prefers REGULAR on equal timestamps and drops non-REGULAR < 15 min",
     dict(drop_close_audit=True, by_time=True, prefer_regular=True)),
]


def walk(rows, drop_close_audit, by_time, prefer_regular):
    """
    Apply the cleaning rules to one turnstile.
    rows: [(epoch, entries, exits, regular, ym)] in file order.
    Returns [(ym, delta_entries, delta_exits)] of the kept intervals.
    """
    if by_time:
        if prefer_regular:
            rows = sorted(rows, key=lambda r: (r[0], 0 if r[3] else 1))
        else:
            rows = sorted(rows, key=lambda r: r[0])
        unique = []
        for r in rows:
            if not unique or unique[-1][0] != r[0]:
                unique.append(r)
        rows = unique

    out = []
    prev = None
    prev_raw_epoch = None
    for epoch, entries, exits, regular, ym in rows:
        if prev is not None:
            hours = (epoch - prev[0]) / 3600.0
            raw_hours = (epoch - prev_raw_epoch) / 3600.0 if prev_raw_epoch is not None else hours
            if hours <= 0 or (drop_close_audit and not regular and (hours < 0.25 or raw_hours < 0.25)):
                prev_raw_epoch = epoch
                continue  # the previous reading stays the reference
            de, dx = entries - prev[1], exits - prev[2]
            limit = MAX_RATE_PER_HOUR * max(hours, 1.0)
            if 0 <= de <= limit and 0 <= dx <= limit and hours <= 24.0:
                out.append((ym, de, dx))
        prev = (epoch, entries, exits)
        prev_raw_epoch = epoch
    return out


def load(pattern, locations):
    resolver = StationEntityResolver(locations, os.path.join(ROOT, "data/archive/NYC_TransitSubway/stops.txt"))
    turnstiles = defaultdict(lambda: array("q"))
    stamps = {}
    for path in sorted(glob.glob(pattern)):
        with open(path, encoding="utf-8", errors="ignore") as f:
            reader = csv.reader(f)
            next(reader, None)
            for row in reader:
                if len(row) < 11:
                    continue
                station = row[3].strip()
                if resolver.resolve(station, row[4].strip(), row[5].strip()) is None:
                    continue
                try:
                    entries, exits = int(row[9].strip()), int(row[10].strip())
                except ValueError:
                    continue
                key = (row[6].strip(), row[7].strip())
                if key not in stamps:
                    try:
                        t = time.strptime(f"{key[0]} {key[1]}", "%m/%d/%Y %H:%M:%S")
                        stamps[key] = (calendar.timegm(t), t.tm_year * 100 + t.tm_mon)
                    except ValueError:
                        stamps[key] = None
                if stamps[key] is None:
                    continue
                epoch, ym = stamps[key]
                flags = ym * 10 + (1 if row[8].strip() == "REGULAR" else 0)
                turnstiles[(row[0].strip(), row[1].strip(), row[2].strip(), station)].extend(
                    (epoch, entries, exits, flags))
    return turnstiles


def unpack(a):
    for i in range(0, len(a), FIELDS):
        ym = a[i + 3] // 10
        yield a[i], a[i + 1], a[i + 2], bool(a[i + 3] % 10), f"{ym // 100}-{ym % 100:02d}"


def evaluate(turnstiles):
    totals = {name: defaultdict(lambda: [0, 0, 0]) for name, _, _ in VARIANTS}
    dup = {"timestamps_with_several_rows": 0, "with_different_counters": 0,
           "with_different_counters_and_same_DESC_priority": 0}
    for a in turnstiles.values():
        rows = list(unpack(a))
        for name, _, settings in VARIANTS:
            for ym, de, dx in walk(rows, **settings):
                bucket = totals[name][ym]
                bucket[0] += 1
                bucket[1] += de
                bucket[2] += dx
        same = defaultdict(list)
        for r in rows:
            same[r[0]].append(r)
        for group in same.values():
            if len(group) < 2:
                continue
            dup["timestamps_with_several_rows"] += 1
            if len({(r[1], r[2]) for r in group}) > 1:
                dup["with_different_counters"] += 1
                best = [r for r in group if r[3]] or group
                if len({(r[1], r[2]) for r in best}) > 1:
                    dup["with_different_counters_and_same_DESC_priority"] += 1
    return totals, dup


def summarise(monthly):
    return {"rows": sum(v[0] for v in monthly.values()), "entries": sum(v[1] for v in monthly.values()),
            "exits": sum(v[2] for v in monthly.values())}


def local_engine_reference():
    """Row count and monthly entries published by the local engine (committed outputs)."""
    processed = os.path.join(ROOT, "data/processed")
    with open(os.path.join(processed, "clean_turnstile_summary.json"), encoding="utf-8") as f:
        rows = json.load(f)["valid_interval_rows"]
    monthly = defaultdict(int)
    for path in glob.glob(os.path.join(processed, "turnstile_parquet", "*", "*.gz")):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                rec = json.loads(line)
                month, _, year = rec["date_window"].split("_")[0].split("/")
                monthly[f"{year}-{month}"] += rec["entries_4h"]
    with open(os.path.join(processed, "ridership_reconciliation.json"), encoding="utf-8") as f:
        official = {m["year_month"]: m["mta_official_ridership"] for m in json.load(f)["monthly_comparison"]}
    return rows, dict(monthly), official


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=os.path.join(ROOT, "data/archive/TurnstileData/turnstile_*.txt"))
    ap.add_argument("--locations", default=os.path.join(ROOT, "data/archive/MTA_StationLocations.csv"))
    ap.add_argument("--spark-stats", required=True, help="JSON printed by curated.py stats")
    args = ap.parse_args()

    ref_rows, ref_monthly, official = local_engine_reference()
    with open(args.spark_stats, encoding="utf-8-sig") as f:
        spark = json.load(f)

    totals, dup = evaluate(load(args.input, args.locations))
    local, emulated = summarise(totals["local"]), summarise(totals["spark"])

    local_ok = local["rows"] == ref_rows and all(totals["local"][m][1] == v for m, v in ref_monthly.items())
    spark_ok = all(emulated[k] == spark[k] for k in ("rows", "entries", "exits")) and all(
        totals["spark"][m][1] == v["entries"] for m, v in spark["monthly"].items())

    steps, previous = [], None
    for name, text, _ in VARIANTS:
        current = summarise(totals[name])
        if previous:
            steps.append({"cause": text, **{f"delta_{k}": current[k] - previous[k] for k in current}})
        previous = current

    months = sorted(spark["monthly"])
    table = []
    for m in months:
        row = {"month": m, "local_entries": ref_monthly.get(m, 0), "spark_entries": spark["monthly"][m]["entries"]}
        row["spark_minus_local"] = row["spark_entries"] - row["local_entries"]
        if m in official:
            row["official"] = official[m]
            row["local_vs_official_pct"] = round(100.0 * row["local_entries"] / official[m], 2)
            row["spark_vs_official_pct"] = round(100.0 * row["spark_entries"] / official[m], 2)
        table.append(row)

    h1 = [r for r in table if "official" in r]
    result = {
        "local_engine": {"rows": ref_rows, "entries": sum(ref_monthly.values())},
        "spark_job": {k: spark[k] for k in ("rows", "entries", "exits")},
        "emulation_matches_local_engine": local_ok,
        "emulation_matches_spark_parquet": spark_ok,
        "steps_local_to_spark": steps,
        "duplicate_timestamps": dup,
        "monthly": table,
        "h1_2016_avg_coverage_pct": {
            "local": round(sum(r["local_vs_official_pct"] for r in h1) / len(h1), 2),
            "spark": round(sum(r["spark_vs_official_pct"] for r in h1) / len(h1), 2),
        },
    }
    print(json.dumps(result, indent=2))
    sys.exit(0 if local_ok and spark_ok else 1)


if __name__ == "__main__":
    main()
