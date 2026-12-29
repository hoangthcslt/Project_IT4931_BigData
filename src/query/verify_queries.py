"""
Recompute Q1 and Q2 from the raw TXT files with the standard library only (host, no Spark,
no Parquet) and compare with the CSV results. The station resolver is the project's own.
"""

import csv
import glob
import json
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)
from src.batch.entity_resolution import StationEntityResolver  # noqa: E402

RESULTS = os.path.join(ROOT, "docs", "storage", "query_results")
FIRST, LAST = datetime(2016, 1, 1).date(), datetime(2016, 6, 30).date()


def intervals(readings):
    """
    readings of one turnstile: {time: (is_regular, entries, exits, complex_id)}.
    Yields (end_time, hours, entries, complex_id) for the valid intervals.
    """
    times = sorted(readings)
    for before, after in zip(times, times[1:]):
        hours = (after - before).total_seconds() / 3600.0
        entries = readings[after][1] - readings[before][1]
        exits = readings[after][2] - readings[before][2]
        limit = 7200 * max(hours, 1.0)
        if 0 < hours <= 24 and 0 <= entries <= limit and 0 <= exits <= limit:
            yield after, hours, entries, readings[after][3]


def service_date(end_time, hours):
    return (end_time - timedelta(seconds=int(hours * 1800))).date()


def load():
    resolver = StationEntityResolver(os.path.join(ROOT, "data/archive/MTA_StationLocations.csv"),
                                     os.path.join(ROOT, "data/archive/NYC_TransitSubway/stops.txt"))
    turnstiles = defaultdict(dict)
    for path in sorted(glob.glob(os.path.join(ROOT, "data/archive/TurnstileData/turnstile_*.txt"))):
        with open(path, encoding="utf-8", errors="ignore") as f:
            reader = csv.reader(f)
            next(reader, None)
            for row in reader:
                if len(row) < 11:
                    continue
                ca, unit, scp, station, line, division, date, clock, desc = (v.strip() for v in row[:9])
                match = resolver.resolve(station, line, division)
                if match is None:
                    continue
                try:
                    when = datetime.strptime(f"{date} {clock}", "%m/%d/%Y %H:%M:%S")
                    value = (desc == "REGULAR", int(row[9].strip()), int(row[10].strip()), str(match["complex_id"]))
                except ValueError:
                    continue
                readings = turnstiles[(ca, unit, scp, station)]
                if when not in readings or (value[0] and not readings[when][0]):
                    readings[when] = value  # the REGULAR row wins among equal timestamps
    return turnstiles


def read_csv(name):
    with open(os.path.join(RESULTS, name), encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def main():
    total = rows = 0
    by_midpoint, by_reading = defaultdict(int), defaultdict(int)
    daily = defaultdict(int)
    for readings in load().values():
        for end, hours, entries, complex_id in intervals(readings):
            rows += 1
            total += entries
            by_reading[end.strftime("%Y-%m")] += entries
            day = service_date(end, hours)
            if FIRST <= day <= LAST:
                by_midpoint[day.strftime("%Y-%m")] += entries
                daily[(complex_id, day)] += entries

    differences = []
    for r in read_csv("q1_monthly_vs_official.csv"):
        for column, mine in (("entries", by_midpoint[r["month"]]), ("entries_by_reading_time", by_reading[r["month"]])):
            if int(r[column]) != mine:
                differences.append(f"Q1 {r['month']} {column}: sql={r[column]} python={mine}")

    # Official figures: compare with what the teammate's local engine read from the same CSV.
    with open(os.path.join(ROOT, "data/processed/ridership_reconciliation.json"), encoding="utf-8") as f:
        official = {m["year_month"]: m["mta_official_ridership"] for m in json.load(f)["monthly_comparison"]}
    for r in read_csv("q1_monthly_vs_official.csv"):
        if int(r["official_ridership"]) != official[r["month"]]:
            differences.append(f"Q1 {r['month']} official: sql={r['official_ridership']} reference={official[r['month']]}")

    per_complex = defaultdict(list)
    for (complex_id, _), entries in daily.items():
        per_complex[complex_id].append(entries)
    ranking = sorted(((sum(v) / len(v), c, len(v)) for c, v in per_complex.items()), key=lambda x: (-x[0], x[1]))
    top = read_csv("q2_top_complexes.csv")
    for r, (average, complex_id, days) in zip(top, ranking):
        mine = (complex_id, int(average + 0.5), days)
        theirs = (r["complex_id"], int(r["avg_daily_entries"]), int(r["days"]))
        if mine != theirs:
            differences.append(f"Q2 rank {r['rank']}: sql={theirs} python={mine}")

    print(json.dumps({
        "python_rows": rows, "python_total_entries": total,
        "total_matches_904488436": total == 904488436,
        "q1_months_checked": len(read_csv("q1_monthly_vs_official.csv")),
        "q2_ranks_checked": len(top), "differences": differences,
    }, indent=2))
    sys.exit(0 if not differences and total == 904488436 else 1)


if __name__ == "__main__":
    main()
