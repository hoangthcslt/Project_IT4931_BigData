"""
Batch Layer Job 4: GTFS Schedule Supply Analysis, Demand-to-Supply Pressure & Rail Geometry.

Maximizes the remaining 37.6 MB of GTFS data in `data/archive/NYC_TransitSubway/`:
  - `calendar.txt`: Classifies weekday (WKD), Saturday (SAT), and Sunday (SUN) service schedules.
  - `routes.txt`: Extracts official MTA subway route metadata and authentic hex `route_color`.
  - `trips.txt` & `stop_times.txt` (32.14 MB): Computes exact scheduled train supply
    (`weekday_trains_per_day`, `weekday_peak_trains_per_hour`, `scheduled_peak_headway_min`)
    per parent station (`gtfs_stop_id`).
  - `transfers.txt`: Computes inter-line transfer connectivity per station complex.
  - `shapes.txt` (4.07 MB): Extracts simplified authentic MTA rail polylines with official
    line colors for rendering on the Interactive Live Web Dashboard (`docs/live_dashboard.html`).
  - Demand-to-Supply Join: Combines Turnstile passenger demand with GTFS train supply to produce
    the **Congestion Pressure Index (`passengers_per_scheduled_train`)** for every NYC subway station.
"""

import argparse
import csv
import json
import os
import sys
from collections import defaultdict
from typing import Dict, List, Optional, Set, Tuple

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

DEFAULT_ROUTE_COLORS: Dict[str, str] = {
    "FS": "6D6E71",
    "H": "6D6E71",
    "GS": "6D6E71",
    "SI": "0039A6",
}


def load_gtfs_calendar(gtfs_dir: str) -> Dict[str, str]:
    """Map service_id -> 'WKD' | 'SAT' | 'SUN' (skipping redundant single-day special calendars)."""
    cal_map: Dict[str, str] = {}
    path = os.path.join(gtfs_dir, "calendar.txt")
    with open(path, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            sid = row["service_id"].strip()
            if sid.endswith("WKD"):
                cal_map[sid] = "WKD"
            elif sid.endswith("SAT"):
                cal_map[sid] = "SAT"
            elif sid.endswith("SUN"):
                cal_map[sid] = "SUN"
    return cal_map


def load_gtfs_routes(gtfs_dir: str) -> Dict[str, Dict[str, str]]:
    """Load official MTA route short names, long names, and hex colors."""
    routes: Dict[str, Dict[str, str]] = {}
    path = os.path.join(gtfs_dir, "routes.txt")
    with open(path, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            rid = row["route_id"].strip()
            color = row.get("route_color", "").strip() or DEFAULT_ROUTE_COLORS.get(rid, "38BDF8")
            routes[rid] = {
                "route_id": rid,
                "short_name": row.get("route_short_name", rid).strip(),
                "long_name": row.get("route_long_name", "").strip(),
                "color": f"#{color.lstrip('#')}",
            }
    return routes


def load_stop_to_parent(gtfs_dir: str) -> Dict[str, str]:
    """Map every platform stop_id (e.g. '701N', '701S') to its parent station stop_id ('701')."""
    mapping: Dict[str, str] = {}
    path = os.path.join(gtfs_dir, "stops.txt")
    with open(path, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            sid = row["stop_id"].strip()
            parent = row.get("parent_station", "").strip()
            mapping[sid] = parent if parent else sid
    return mapping


def load_transfers_degree(gtfs_dir: str) -> Dict[str, int]:
    """Count distinct transfer connections per parent station from transfers.txt."""
    neighbors: Dict[str, Set[str]] = defaultdict(set)
    path = os.path.join(gtfs_dir, "transfers.txt")
    if not os.path.exists(path):
        return {}
    with open(path, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            a = row.get("from_stop_id", "").strip()
            b = row.get("to_stop_id", "").strip()
            if a and b and a != b:
                neighbors[a].add(b)
    return {k: len(v) for k, v in neighbors.items()}


def extract_subway_shapes(
    gtfs_dir: str,
    routes: Dict[str, Dict[str, str]],
    route_shape_counts: Dict[str, Dict[str, int]],
    output_shapes_json: str,
    stride: int = 3,
) -> Dict[str, object]:
    """
    Extract representative MTA rail polylines from shapes.txt for each subway route,
    downsampling points cleanly (keeping endpoints) so Leaflet renders smoothly.
    """
    # Select top 2 most frequent shapes per route (covers primary trunk + major branch)
    selected_shapes: Dict[str, str] = {}  # shape_id -> route_id
    for rid, shape_freq in route_shape_counts.items():
        if rid.endswith("X"):  # Express variants share physical track geometry with base route
            continue
        top_shapes = sorted(shape_freq.items(), key=lambda kv: kv[1], reverse=True)[:2]
        for sh_id, _ in top_shapes:
            if sh_id and sh_id not in selected_shapes:
                selected_shapes[sh_id] = rid

    raw_coords: Dict[str, List[Tuple[int, float, float]]] = defaultdict(list)
    shapes_path = os.path.join(gtfs_dir, "shapes.txt")
    with open(shapes_path, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            sh_id = row["shape_id"].strip()
            if sh_id not in selected_shapes:
                continue
            try:
                seq = int(row["shape_pt_sequence"])
                lat = round(float(row["shape_pt_lat"]), 5)
                lon = round(float(row["shape_pt_lon"]), 5)
                raw_coords[sh_id].append((seq, lat, lon))
            except ValueError:
                continue

    polylines = []
    total_points = 0
    for sh_id, pts in sorted(raw_coords.items()):
        pts.sort(key=lambda t: t[0])
        # Keep first, every `stride`-th point, and last point
        simplified = []
        for idx, (_, lat, lon) in enumerate(pts):
            if idx == 0 or idx == len(pts) - 1 or idx % stride == 0:
                simplified.append([lat, lon])
        rid = selected_shapes[sh_id]
        r_meta = routes.get(rid, {"short_name": rid, "long_name": rid, "color": "#38BDF8"})
        total_points += len(simplified)
        polylines.append(
            {
                "route_id": rid,
                "short_name": r_meta["short_name"],
                "long_name": r_meta["long_name"],
                "color": r_meta["color"],
                "shape_id": sh_id,
                "coords": simplified,
            }
        )

    os.makedirs(os.path.dirname(os.path.abspath(output_shapes_json)), exist_ok=True)
    with open(output_shapes_json, "w", encoding="utf-8") as f:
        json.dump({"polylines": polylines, "total_routes": len(route_shape_counts)}, f)

    return {"polylines_exported": len(polylines), "total_vertices": total_points}


def run_gtfs_supply_analysis(
    gtfs_dir: str = "data/archive/NYC_TransitSubway",
    locations_csv: str = "data/archive/MTA_StationLocations.csv",
    clusters_json: str = "data/processed/station_clusters.json",
    output_supply_json: str = "data/processed/gtfs_supply_pressure.json",
    output_shapes_json: str = "data/processed/nyc_subway_shapes.json",
) -> Dict[str, object]:
    """Compute scheduled train supply per station and join with Turnstile demand."""
    cal_map = load_gtfs_calendar(gtfs_dir)
    routes = load_gtfs_routes(gtfs_dir)
    stop_to_parent = load_stop_to_parent(gtfs_dir)
    transfer_degrees = load_transfers_degree(gtfs_dir)

    # 1. Read trips.txt
    trip_meta: Dict[str, Tuple[str, str]] = {}  # trip_id -> (route_id, day_type)
    route_shape_counts: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
    trips_path = os.path.join(gtfs_dir, "trips.txt")
    with open(trips_path, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            sid = row["service_id"].strip()
            if sid not in cal_map:
                continue
            day_type = cal_map[sid]
            rid = row["route_id"].strip()
            tid = row["trip_id"].strip()
            sh_id = row.get("shape_id", "").strip()
            trip_meta[tid] = (rid, day_type)
            if day_type == "WKD" and sh_id:
                route_shape_counts[rid][sh_id] += 1

    # 2. Read stop_times.txt (32.14 MB) to count scheduled train stop events per parent station & hour
    wkd_hourly: Dict[str, List[int]] = defaultdict(lambda: [0] * 24)
    sat_total: Dict[str, int] = defaultdict(int)
    sun_total: Dict[str, int] = defaultdict(int)
    station_routes: Dict[str, Set[str]] = defaultdict(set)
    stop_times_rows = 0

    stop_times_path = os.path.join(gtfs_dir, "stop_times.txt")
    with open(stop_times_path, mode="r", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader, None)  # skip header
        for row in reader:
            if len(row) < 4:
                continue
            tid = row[0]
            meta = trip_meta.get(tid)
            if meta is None:
                continue
            stop_times_rows += 1
            rid, day_type = meta
            parent_id = stop_to_parent.get(row[3], row[3])
            station_routes[parent_id].add(rid)

            if day_type == "WKD":
                arr = row[1]
                try:
                    hour = int(arr[:2]) % 24
                except ValueError:
                    hour = 0
                wkd_hourly[parent_id][hour] += 1
            elif day_type == "SAT":
                sat_total[parent_id] += 1
            elif day_type == "SUN":
                sun_total[parent_id] += 1

    # 3. Extract simplified colored rail polylines from shapes.txt
    shapes_summary = extract_subway_shapes(
        gtfs_dir, routes, route_shape_counts, output_shapes_json
    )

    # 4. Load MTA_StationLocations.csv (maps station_id <-> gtfs_stop_id & complex_id)
    loc_by_station_id: Dict[str, Dict[str, str]] = {}
    with open(locations_csv, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            clean = {k.strip(): v.strip() for k, v in row.items() if k}
            loc_by_station_id[clean["Station ID"]] = clean

    # 5. Load Turnstile Demand from station_clusters.json (or baseline)
    demand_by_station: Dict[str, Dict[str, object]] = {}
    if os.path.exists(clusters_json):
        with open(clusters_json, "r", encoding="utf-8") as f:
            for rec in json.load(f):
                demand_by_station[str(rec["station_id"])] = rec

    # 6. Join Supply (GTFS) with Demand (Turnstile)
    station_supply_records = []
    for st_id, loc in loc_by_station_id.items():
        gtfs_id = loc["GTFS Stop ID"]
        hourly = wkd_hourly.get(gtfs_id, [0] * 24)
        wkd_trains_day = sum(hourly)
        if wkd_trains_day == 0:
            continue

        # Peak hours: 07-09 AM (3 hrs) and 17-19 PM (3 hrs) = 6 peak hours (both directions combined)
        peak_trains_total = sum(hourly[7:10]) + sum(hourly[17:20])
        peak_trains_per_hour = peak_trains_total / 6.0
        # Per-direction scheduled headway in minutes during peak
        per_dir_tph = max(0.5, peak_trains_per_hour / 2.0)
        scheduled_peak_headway_min = round(60.0 / per_dir_tph, 2)
        weekend_trains_day = round((sat_total.get(gtfs_id, 0) + sun_total.get(gtfs_id, 0)) / 2.0, 1)

        dem = demand_by_station.get(st_id)
        wkd_daily_flow = float(dem.get("weekday_daily_flow", dem.get("estimated_daily_flow", 0.0))) if dem else 0.0
        pax_per_train = round(wkd_daily_flow / wkd_trains_day, 2) if wkd_trains_day > 0 and wkd_daily_flow > 0 else 0.0

        # Estimate peak hourly passenger demand (~8.5% of daily flow per peak hour on average)
        hourly_prof = dem.get("hourly_profile_24h", []) if dem else []
        if len(hourly_prof) == 24 and wkd_daily_flow > 0:
            peak_share = (sum(hourly_prof[7:10]) + sum(hourly_prof[17:20])) / 6.0
            peak_hourly_pax = wkd_daily_flow * peak_share
        else:
            peak_hourly_pax = wkd_daily_flow * 0.085
        peak_pax_per_train = round(peak_hourly_pax / max(1.0, peak_trains_per_hour), 2) if wkd_daily_flow > 0 else 0.0

        station_supply_records.append(
            {
                "station_id": st_id,
                "complex_id": loc["Complex ID"],
                "gtfs_stop_id": gtfs_id,
                "stop_name": loc["Stop Name"],
                "borough": loc["Borough"],
                "daytime_routes": loc["Daytime Routes"],
                "latitude": float(loc["GTFS Latitude"]),
                "longitude": float(loc["GTFS Longitude"]),
                "transfer_connections": transfer_degrees.get(gtfs_id, 0),
                "weekday_trains_per_day": wkd_trains_day,
                "weekend_trains_per_day": weekend_trains_day,
                "weekday_peak_trains_per_hour": round(peak_trains_per_hour, 1),
                "scheduled_peak_headway_min": scheduled_peak_headway_min,
                "weekday_daily_flow": round(wkd_daily_flow, 1),
                "passengers_per_scheduled_train": pax_per_train,
                "peak_passengers_per_train": peak_pax_per_train,
            }
        )

    # Sort by highest Demand-to-Supply congestion pressure
    with_demand = [r for r in station_supply_records if r["weekday_daily_flow"] > 0]
    with_demand.sort(key=lambda r: r["passengers_per_scheduled_train"], reverse=True)

    avg_pax_per_train = (
        round(sum(r["passengers_per_scheduled_train"] for r in with_demand) / len(with_demand), 2)
        if with_demand
        else 0.0
    )
    avg_headway = (
        round(sum(r["scheduled_peak_headway_min"] for r in with_demand) / len(with_demand), 2)
        if with_demand
        else 0.0
    )

    payload = {
        "summary_metrics": {
            "gtfs_stop_times_parsed": stop_times_rows,
            "gtfs_trips_parsed": len(trip_meta),
            "gtfs_routes_mapped": len(routes),
            "stations_with_supply_schedule": len(station_supply_records),
            "stations_joined_demand_supply": len(with_demand),
            "avg_passengers_per_scheduled_train": avg_pax_per_train,
            "avg_peak_headway_minutes": avg_headway,
            **shapes_summary,
        },
        "top_20_congestion_pressure_stations": with_demand[:20],
        "station_supply_index": {r["station_id"]: r for r in station_supply_records},
    }

    os.makedirs(os.path.dirname(os.path.abspath(output_supply_json)), exist_ok=True)
    with open(output_supply_json, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    print(f"[GTFS Supply & Pressure Summary] {json.dumps(payload['summary_metrics'], indent=2)}")
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(
        description="GTFS Scheduled Train Supply, Demand-to-Supply Pressure & Rail Geometry"
    )
    parser.add_argument("--gtfs-dir", default="data/archive/NYC_TransitSubway")
    parser.add_argument("--locations", default="data/archive/MTA_StationLocations.csv")
    parser.add_argument("--clusters", default="data/processed/station_clusters.json")
    parser.add_argument("--output-supply", default="data/processed/gtfs_supply_pressure.json")
    parser.add_argument("--output-shapes", default="data/processed/nyc_subway_shapes.json")
    args = parser.parse_args()

    run_gtfs_supply_analysis(
        gtfs_dir=args.gtfs_dir,
        locations_csv=args.locations,
        clusters_json=args.clusters,
        output_supply_json=args.output_supply,
        output_shapes_json=args.output_shapes,
    )


if __name__ == "__main__":
    main()
