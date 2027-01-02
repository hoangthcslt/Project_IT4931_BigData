"""
Temporal Split Evaluation (First 20 Weeks Batch Baseline vs. Last 7 Weeks Speed Layer).

Prevents future data leakage when validating real-time overcrowding detection:
  - Batch Layer History (Weeks 1..20: 2015-12-26 to 2016-05-13):
      Cleans raw turnstile intervals and builds per-(station, day_of_week, 4h_bucket)
      historical Baseline (Mean, Std) scaled to 15-minute units (flow_4h / 16.0).
  - Speed Layer Holdout (Weeks 21..27: 2016-05-14 to 2016-07-01):
      Evaluates authentic 4-hour station intervals against:
        (a) Strict out-of-sample 20-week Baseline (no leakage)
        (b) Full 27-week Baseline (in-sample reference showing leakage attenuation)

Also exports `data/processed/station_baseline_20w.json` so `stream_processor.py` can
run on the last 7 weeks strictly against the 20-week Batch Baseline.
"""

import argparse
import csv
import glob
import json
import math
import os
import sys
from collections import defaultdict
from datetime import datetime
from typing import Dict, List, Optional, Tuple

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.batch.clean_turnstile import MAX_RATE_PER_HOUR
from src.batch.entity_resolution import StationEntityResolver


def _compute_baseline_stats(
    grouped_flows_15m: Dict[Tuple[str, int, int], List[float]],
    min_std: float = 5.0,
    use_proportional_floor: bool = True,
) -> Dict[Tuple[str, int, int], Tuple[float, float, int]]:
    """Compute (mean_15m, std_15m, sample_count) per (station_id, day_of_week, hour_bucket)."""
    stats: Dict[Tuple[str, int, int], Tuple[float, float, int]] = {}
    for key, vals in grouped_flows_15m.items():
        n = len(vals)
        if n == 0:
            continue
        mean_val = sum(vals) / n
        if n > 1:
            var = sum((x - mean_val) ** 2 for x in vals) / (n - 1)
            std_val = math.sqrt(var)
        else:
            std_val = 0.0
        if std_val < min_std:
            std_val = max(mean_val * 0.25, min_std) if use_proportional_floor else min_std
        stats[key] = (mean_val, std_val, n)
    return stats


def run_temporal_split_evaluation(
    input_pattern: str = "data/archive/TurnstileData/turnstile_*.txt",
    locations_csv: str = "data/archive/MTA_StationLocations.csv",
    batch_weeks: int = 20,
    z_threshold: float = 3.0,
    output_json: str = "data/processed/temporal_split_20_7.json",
    baseline_20w_output: Optional[str] = None,
) -> Dict[str, object]:
    """
    Run chronological Batch/Speed temporal split (default 20 weeks Batch / 7 weeks Speed)
    using exact B8-parity cleaning rules and B9-audited station entity resolution.
    """
    files = sorted(glob.glob(input_pattern))
    if len(files) <= batch_weeks:
        raise ValueError(
            f"Expected more than {batch_weeks} weekly files matching {input_pattern}, found {len(files)}."
        )

    resolver = StationEntityResolver(locations_csv)
    prev_state: Dict[Tuple[str, str, str, str], Tuple[float, int, int]] = {}
    prev_raw_epoch: Dict[Tuple[str, str, str, str], float] = {}
    ts_cache: Dict[Tuple[str, str], Optional[Tuple[float, int, int, str]]] = {}

    station_meta: Dict[str, Dict[str, object]] = {}

    # Aggregate 4-hour station intervals separately for first `batch_weeks` vs holdout weeks
    win_flow_batch: Dict[Tuple[str, int, int, str], int] = defaultdict(int)
    win_flow_speed: Dict[Tuple[str, int, int, str], int] = defaultdict(int)
    win_entries_batch: Dict[Tuple[str, int, int, str], int] = defaultdict(int)
    win_exits_batch: Dict[Tuple[str, int, int, str], int] = defaultdict(int)

    batch_raw_rows = 0
    speed_raw_rows = 0
    batch_valid_intervals = 0
    speed_valid_intervals = 0
    batch_dates: set = set()
    speed_dates: set = set()

    for file_idx, fpath in enumerate(files):
        is_batch = file_idx < batch_weeks
        with open(fpath, mode="r", encoding="utf-8", errors="ignore") as f:
            reader = csv.reader(f)
            next(reader, None)  # skip header
            for row in reader:
                if len(row) < 11:
                    continue
                if is_batch:
                    batch_raw_rows += 1
                else:
                    speed_raw_rows += 1

                ca = row[0].strip()
                unit = row[1].strip()
                scp = row[2].strip()
                raw_station = row[3].strip()
                raw_linename = row[4].strip()
                raw_division = row[5].strip()
                date_str = row[6].strip()
                time_str = row[7].strip()
                desc_type = row[8].strip()

                resolved = resolver.resolve(raw_station, raw_linename, raw_division)
                if resolved is None:
                    continue

                try:
                    entries = int(row[9].strip())
                    exits = int(row[10].strip())
                except ValueError:
                    continue

                dt_key = (date_str, time_str)
                if dt_key not in ts_cache:
                    try:
                        parsed_dt = datetime.strptime(f"{date_str} {time_str}", "%m/%d/%Y %H:%M:%S")
                        dow_val = (parsed_dt.isoweekday() % 7) + 1  # 1=Sun .. 7=Sat (Spark parity)
                        hb_val = (parsed_dt.hour // 4) * 4
                        iso_date = parsed_dt.strftime("%Y-%m-%d")
                        ts_cache[dt_key] = (parsed_dt.timestamp(), dow_val, hb_val, iso_date)
                    except ValueError:
                        ts_cache[dt_key] = None
                cached_ts = ts_cache[dt_key]
                if cached_ts is None:
                    continue
                ts_epoch, dow, hour_bucket, iso_date = cached_ts

                key = (ca, unit, scp, raw_station)
                raw_dh = ((ts_epoch - prev_raw_epoch[key]) / 3600.0) if key in prev_raw_epoch else None
                if key in prev_state:
                    prev_epoch, prev_entries, prev_exits = prev_state[key]
                    delta_hours = (ts_epoch - prev_epoch) / 3600.0
                    if delta_hours <= 0 or (
                        desc_type != "REGULAR"
                        and (delta_hours < 0.25 or (raw_dh is not None and raw_dh < 0.25))
                    ):
                        prev_raw_epoch[key] = ts_epoch
                        continue

                    d_entries = entries - prev_entries
                    d_exits = exits - prev_exits
                    max_allowed = MAX_RATE_PER_HOUR * max(delta_hours, 1.0)
                    if (
                        0 <= d_entries <= max_allowed
                        and 0 <= d_exits <= max_allowed
                        and delta_hours <= 24.0
                    ):
                        st_id = str(resolved["station_id"])
                        station_meta[st_id] = resolved
                        date_win_key = f"{iso_date}_{hour_bucket:02d}"
                        wkey = (st_id, dow, hour_bucket, date_win_key)
                        flow_val = d_entries + d_exits
                        if is_batch:
                            batch_valid_intervals += 1
                            batch_dates.add(iso_date)
                            win_flow_batch[wkey] += flow_val
                            win_entries_batch[wkey] += d_entries
                            win_exits_batch[wkey] += d_exits
                        else:
                            speed_valid_intervals += 1
                            speed_dates.add(iso_date)
                            win_flow_speed[wkey] += flow_val

                prev_state[key] = (ts_epoch, entries, exits)
                prev_raw_epoch[key] = ts_epoch

    # Build 20-week strict historical Baseline vs 27-week full (in-sample) Baseline
    grouped_20w: Dict[Tuple[str, int, int], List[float]] = defaultdict(list)
    grouped_27w: Dict[Tuple[str, int, int], List[float]] = defaultdict(list)
    grouped_entries_20w: Dict[Tuple[str, int, int], List[float]] = defaultdict(list)
    grouped_exits_20w: Dict[Tuple[str, int, int], List[float]] = defaultdict(list)

    for (st_id, dow, hb, _), f4 in win_flow_batch.items():
        f15 = f4 / 16.0
        grouped_20w[(st_id, dow, hb)].append(f15)
        grouped_27w[(st_id, dow, hb)].append(f15)
        grouped_entries_20w[(st_id, dow, hb)].append(float(win_entries_batch[(st_id, dow, hb, _)]))
        grouped_exits_20w[(st_id, dow, hb)].append(float(win_exits_batch[(st_id, dow, hb, _)]))

    for (st_id, dow, hb, _), f4 in win_flow_speed.items():
        grouped_27w[(st_id, dow, hb)].append(f4 / 16.0)

    stats_20w = _compute_baseline_stats(grouped_20w, min_std=5.0, use_proportional_floor=True)
    stats_27w = _compute_baseline_stats(grouped_27w, min_std=5.0, use_proportional_floor=True)

    # Export 20-week baseline JSON (expanded to 24 hour buckets matching station_baseline.json schema)
    if baseline_20w_output:
        baseline_rows = []
        for (st_id, dow, hb), (mean_15m, std_15m, n) in sorted(stats_20w.items()):
            meta = station_meta[st_id]
            e_list = grouped_entries_20w[(st_id, dow, hb)]
            x_list = grouped_exits_20w[(st_id, dow, hb)]
            mean_e4 = sum(e_list) / len(e_list) if e_list else 0.0
            mean_x4 = sum(x_list) / len(x_list) if x_list else 0.0
            for h_offset in range(4):
                baseline_rows.append(
                    {
                        "station_id": st_id,
                        "complex_id": meta["complex_id"],
                        "stop_name": meta["stop_name"],
                        "borough": meta["borough"],
                        "daytime_routes": meta["daytime_routes"],
                        "latitude": meta["latitude"],
                        "longitude": meta["longitude"],
                        "day_of_week": dow,
                        "hour_bucket": (hb + h_offset) % 24,
                        "mean_flow_15m": round(mean_15m, 2),
                        "std_flow_15m": round(std_15m, 2),
                        "mean_flow_4h": round(mean_15m * 16.0, 2),
                        "mean_entries_4h": round(mean_e4, 2),
                        "mean_exits_4h": round(mean_x4, 2),
                        "sample_count": n,
                    }
                )
        os.makedirs(os.path.dirname(os.path.abspath(baseline_20w_output)), exist_ok=True)
        with open(baseline_20w_output, "w", encoding="utf-8") as bf:
            json.dump(baseline_rows, bf, indent=2)

    # Evaluate authentic last-7-week 4h windows against 20-week Baseline vs 27-week Baseline
    evaluated_windows = 0
    exceed_20w = 0
    exceed_27w = 0
    top_anomalies: List[Dict[str, object]] = []

    for (st_id, dow, hb, date_win_key), f4 in win_flow_speed.items():
        slot_key = (st_id, dow, hb)
        if slot_key not in stats_20w or slot_key not in stats_27w:
            continue
        evaluated_windows += 1
        f15 = f4 / 16.0
        m20, s20, n20 = stats_20w[slot_key]
        m27, s27, _ = stats_27w[slot_key]
        z20 = (f15 - m20) / max(s20, 5.0)
        z27 = (f15 - m27) / max(s27, 5.0)

        if z20 > z_threshold:
            exceed_20w += 1
            meta = station_meta[st_id]
            top_anomalies.append(
                {
                    "station_id": st_id,
                    "stop_name": meta["stop_name"],
                    "borough": meta["borough"],
                    "daytime_routes": meta["daytime_routes"],
                    "date_window": date_win_key,
                    "day_of_week": dow,
                    "hour_bucket": hb,
                    "flow_15m_equiv": round(f15, 2),
                    "baseline_20w_mean_15m": round(m20, 2),
                    "baseline_20w_std_15m": round(s20, 2),
                    "baseline_20w_samples": n20,
                    "z_score_20w": round(z20, 3),
                    "z_score_27w": round(z27, 3),
                }
            )
        if z27 > z_threshold:
            exceed_27w += 1

    top_anomalies.sort(key=lambda x: float(x["z_score_20w"]), reverse=True)

    pct_20w = round((exceed_20w / max(1, evaluated_windows)) * 100.0, 2)
    pct_27w = round((exceed_27w / max(1, evaluated_windows)) * 100.0, 2)

    result = {
        "split_config": {
            "total_weekly_files": len(files),
            "batch_weeks": batch_weeks,
            "speed_weeks": len(files) - batch_weeks,
            "batch_files": [os.path.basename(files[0]), os.path.basename(files[batch_weeks - 1])],
            "speed_files": [os.path.basename(files[batch_weeks]), os.path.basename(files[-1])],
            "z_threshold": z_threshold,
        },
        "batch_20w_summary": {
            "date_range": [min(batch_dates), max(batch_dates)] if batch_dates else [],
            "raw_rows": batch_raw_rows,
            "valid_intervals": batch_valid_intervals,
            "station_4h_windows": len(win_flow_batch),
            "baseline_slots_4h": len(stats_20w),
        },
        "speed_7w_summary": {
            "date_range": [min(speed_dates), max(speed_dates)] if speed_dates else [],
            "raw_rows": speed_raw_rows,
            "valid_intervals": speed_valid_intervals,
            "station_4h_windows": len(win_flow_speed),
            "evaluated_windows_with_20w_baseline": evaluated_windows,
        },
        "leakage_comparison_on_last_7_weeks": {
            "exceed_z_with_20w_baseline_count": exceed_20w,
            "exceed_z_with_20w_baseline_pct": pct_20w,
            "exceed_z_with_27w_baseline_count": exceed_27w,
            "exceed_z_with_27w_baseline_pct": pct_27w,
            "attenuation_ratio": round(exceed_20w / max(1, exceed_27w), 2),
            "interpretation": (
                "Using an in-sample 27-week baseline leaks the last 7 weeks' surges into Mean/Std, "
                "artificially suppressing Z > 3 alerts compared to a strict out-of-sample 20-week baseline."
            ),
        },
        "top_15_authentic_7w_anomalies": top_anomalies[:15],
    }

    os.makedirs(os.path.dirname(os.path.abspath(output_json)), exist_ok=True)
    with open(output_json, "w", encoding="utf-8") as of:
        json.dump(result, of, indent=2)

    print(json.dumps({k: v for k, v in result.items() if k != "top_15_authentic_7w_anomalies"}, indent=2))
    return result


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Chronological 20-Week Batch / 7-Week Speed Temporal Split Evaluation"
    )
    parser.add_argument("--input", default="data/archive/TurnstileData/turnstile_*.txt")
    parser.add_argument("--locations", default="data/archive/MTA_StationLocations.csv")
    parser.add_argument("--batch-weeks", type=int, default=20)
    parser.add_argument("--z-threshold", type=float, default=3.0)
    parser.add_argument("--output", default="data/processed/temporal_split_20_7.json")
    parser.add_argument(
        "--baseline-20w-output",
        default=None,
        help="Optional path to export expanded 20-week baseline JSON (e.g. data/processed/station_baseline_20w.json)",
    )
    args = parser.parse_args()

    run_temporal_split_evaluation(
        input_pattern=args.input,
        locations_csv=args.locations,
        batch_weeks=args.batch_weeks,
        z_threshold=args.z_threshold,
        output_json=args.output,
        baseline_20w_output=args.baseline_20w_output,
    )


if __name__ == "__main__":
    main()
