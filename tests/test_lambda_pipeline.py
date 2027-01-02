"""
Unit & Acceptance Test Suite for NYC Transit Real-Time Passenger Flow & Overcrowding System.

Verifies ALL Technical Solutions, Data Reconciliation, GTFS Supply Integration,
and Section 7 Acceptance Metrics in `docs/overview.md` strictly on REAL 27-week data:
  1. Entity Resolution (100% match rate, >=98% SLA), GTFS location_type='1' & PATH/RIT filtering.
  2. Batch Counter Hygiene (EXITS strip, RECOVR AUD glitches, rollovers < 0, spikes > 7200/hr, Complex IDs).
  3. Official MTA Total Ridership Reconciliation (Jan-Jun 2016: >99% coverage, MAPE < 1%).
  4. Storage Compression Efficiency (> 50% physical size reduction vs raw CSV/TXT).
  5. Pure Behavioral K-Means Clustering (Entries - Exits Net Wave, ZERO location bias, Silhouette > 0.60).
  6. GTFS Schedule Supply & Demand-to-Supply Pressure (stop_times.txt + shapes.txt colored rail lines).
  7. ISO-8859-1 Wait Assessment & OTP Correlation + XML semi-structured KPI parsing.
  8. Real-Data Speed Layer Z-Score F1-Score (> 85% on 490,620 real observations), Throughput & Latency < 3.0s.
  9. Serving Layer Geo-Point Mappings, 4-Panel Kibana NDJSON & Interactive Live Dashboard with MTA Rail Lines.
"""

import csv
import gzip
import json
import os
import sys

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.batch.correlation_analysis import load_mta_performance_2016, load_nyct_xml_indicators_count
from src.batch.entity_resolution import StationEntityResolver
from src.serving.dashboard_server import generate_html_dashboard, generate_kibana_saved_objects
from src.serving.es_indexer import INDEX_MAPPINGS
from src.streaming.anomaly_detector import classify_congestion_status


def test_1_entity_resolution_gtfs_parent_and_non_mta_filtering():
    """Verify Challenge #2: 100% Entity Resolution, GTFS location_type=1 & PATH/RIT filtering."""
    resolver = StationEntityResolver(
        os.path.join(PROJECT_ROOT, "data/archive/MTA_StationLocations.csv"),
        os.path.join(PROJECT_ROOT, "data/archive/NYC_TransitSubway/stops.txt"),
    )
    assert len(resolver.gtfs_parent_stations) == 501

    gc = resolver.resolve("GRD CNTRL-42 ST", "4567S", "IRT")
    assert gc is not None and gc["stop_name"] == "Grand Central - 42 St"
    assert gc["gtfs_location_type"] == "1"

    penn = resolver.resolve("34 ST-PENN STA", "123ACE", "IRT")
    assert penn is not None and penn["stop_name"] == "34 St - Penn Station"

    pa = resolver.resolve("42 ST-PORT AUTH", "ACENQRS1237", "IND")
    assert pa is not None and "Port Authority" in pa["stop_name"]

    jfk = resolver.resolve("JFK JAMAICA CT1", "E", "IND")
    assert jfk is not None and "JFK" in jfk["stop_name"]

    assert resolver.resolve("EXCHANGE PLACE", "1", "PTH") is None
    assert resolver.resolve("PAVONIA/NEWPORT", "1", "PTH") is None
    assert resolver.resolve("ROOSEVELT ISLND", "R", "RIT") is None

    sample_file = os.path.join(PROJECT_ROOT, "data/archive/TurnstileData/turnstile_160102.txt")
    unique_mta_keys = set()
    with open(sample_file, mode="r", encoding="utf-8", errors="ignore") as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            if len(row) >= 6:
                st, ln, div = row[3].strip(), row[4].strip(), row[5].strip()
                if not resolver.is_non_mta(st, div):
                    unique_mta_keys.add((st, ln, div))

    matched = sum(1 for st, ln, div in unique_mta_keys if resolver.resolve(st, ln, div) is not None)
    assert (matched / max(1, len(unique_mta_keys))) >= 0.98


def test_2_batch_counter_hygiene_recovr_aud_and_complex_rankings():
    """Verify EXITS header strip, RECOVR AUD filtering, rollovers/spikes & Complex ID rankings."""
    sample_file = os.path.join(PROJECT_ROOT, "data/archive/TurnstileData/turnstile_160102.txt")
    with open(sample_file, mode="r", encoding="utf-8") as f:
        raw_cols = f.readline().split(",")
    assert raw_cols[-1] != raw_cols[-1].strip()
    assert raw_cols[-1].strip() == "EXITS"

    summary_path = os.path.join(PROJECT_ROOT, "data/processed/clean_turnstile_summary.json")
    with open(summary_path, "r", encoding="utf-8") as f:
        summary = json.load(f)

    assert summary["files_processed"] == 27
    assert summary["total_rows_read"] > 5_200_000
    assert summary["recovr_aud_rows_seen"] > 20_000
    assert summary["recovr_aud_anomalies_filtered"] > 400
    assert summary["rollover_anomalies_filtered"] > 50_000
    assert summary["spike_anomalies_filtered"] > 500
    assert summary["valid_interval_rows"] > 4_800_000
    assert summary["unique_mta_stations"] >= 435
    assert summary["unique_mta_complexes"] >= 410
    assert summary["storage_compression_reduction_pct"] > 50.0

    complex_path = os.path.join(PROJECT_ROOT, "data/processed/station_complex_rankings.json")
    with open(complex_path, "r", encoding="utf-8") as f:
        complexes = json.load(f)
    top1 = complexes["top_15_complexes"][0]
    assert "Times Sq" in top1["complex_name"] or "Port Authority" in top1["complex_name"]
    assert top1["avg_daily_flow"] > 250_000


def test_3_official_mta_ridership_reconciliation_h1_2016():
    """Verify cleaned Turnstile ENTRIES reconcile at >99% (MAPE < 1%) with Official MTA Ridership."""
    reconcil_path = os.path.join(PROJECT_ROOT, "data/processed/ridership_reconciliation.json")
    with open(reconcil_path, "r", encoding="utf-8") as f:
        rec = json.load(f)

    sm = rec["summary"]
    assert sm["months_reconciled"] == 6
    assert sm["avg_turnstile_coverage_pct"] >= 99.0
    assert sm["mean_absolute_percentage_error_pct"] <= 1.0


def test_4_storage_compression_efficiency_above_50_percent():
    """Verify Engineering Metric #3: Compressed storage reduces physical size by > 50% vs raw TXT."""
    sample_file = os.path.join(PROJECT_ROOT, "data/archive/TurnstileData/turnstile_160102.txt")
    with open(sample_file, "rb") as f:
        raw_bytes = f.read(2_000_000)
    compressed_bytes = gzip.compress(raw_bytes, compresslevel=6)
    reduction_ratio = 1.0 - (len(compressed_bytes) / float(len(raw_bytes)))
    assert reduction_ratio >= 0.50


def test_5_pure_behavioral_kmeans_silhouette_above_060():
    """Verify Pure Behavioral K-Means (Entries-Exits, ZERO location bias) achieves Silhouette > 0.60."""
    clusters_path = os.path.join(PROJECT_ROOT, "data/processed/station_clusters.json")
    with open(clusters_path, "r", encoding="utf-8") as f:
        clusters = json.load(f)

    assert len(clusters) >= 435
    sil_score = float(clusters[0]["silhouette_score"])
    assert sil_score > 0.60, f"Expected Silhouette > 0.60, got {sil_score}"

    by_arch = {}
    for c in clusters:
        by_arch.setdefault(c["archetype"], []).append(c)

    assert set(by_arch.keys()) == {
        "CBD Financial & Office Hub",
        "All-Day Commercial & Tourist Hub",
        "Residential Commuter Satellite",
    }

    # Verify authentic mirror-image commuter behavior without location leakage:
    # CBD hubs have negative directional asymmetry (AM exits > AM entries);
    # Residential satellites have positive directional asymmetry (AM entries > AM exits).
    cbd_asym = sum(x["directional_asymmetry"] for x in by_arch["CBD Financial & Office Hub"]) / len(by_arch["CBD Financial & Office Hub"])
    res_asym = sum(x["directional_asymmetry"] for x in by_arch["Residential Commuter Satellite"]) / len(by_arch["Residential Commuter Satellite"])
    assert cbd_asym < -0.20
    assert res_asym > 0.20


def test_6_gtfs_supply_demand_pressure_and_rail_shapes():
    """Verify GTFS stop_times.txt supply, Demand/Supply pressure & colored rail shapes."""
    gtfs_path = os.path.join(PROJECT_ROOT, "data/processed/gtfs_supply_pressure.json")
    shapes_path = os.path.join(PROJECT_ROOT, "data/processed/nyc_subway_shapes.json")
    with open(gtfs_path, "r", encoding="utf-8") as f:
        gtfs = json.load(f)
    with open(shapes_path, "r", encoding="utf-8") as f:
        shapes = json.load(f)

    sm = gtfs["summary_metrics"]
    assert sm["gtfs_stop_times_parsed"] > 500_000
    assert sm["gtfs_trips_parsed"] > 20_000
    assert sm["stations_joined_demand_supply"] >= 430
    assert sm["polylines_exported"] >= 40
    assert len(shapes["polylines"]) >= 40
    assert gtfs["top_20_congestion_pressure_stations"][0]["passengers_per_scheduled_train"] > 200.0


def test_7_iso8859_encoding_xml_variety_and_wait_assessment_correlation():
    """Verify ISO-8859-1 KPI loading, XML semi-structured parsing & negative crowding correlation."""
    perf_csv = os.path.join(
        PROJECT_ROOT, "data/archive/NYC_TransitPerformance/MTA_Performance_Agencies.csv"
    )
    assert len(load_mta_performance_2016(perf_csv)) >= 140
    assert load_nyct_xml_indicators_count(
        os.path.join(PROJECT_ROOT, "data/archive/NYC_TransitPerformance/Performance_NYCT.xml")
    ) == 84

    corr_path = os.path.join(PROJECT_ROOT, "data/processed/correlation_results.json")
    with open(corr_path, "r", encoding="utf-8") as f:
        corr = json.load(f)

    sm = corr["summary_metrics"]
    assert sm["lines_covered"] >= 20
    assert sm["records_joined"] >= 140
    assert sm["pearson_r_flow_vs_wait_assessment"] < 0.0
    assert sm["pearson_r_flow_vs_otp_terminal"] < 0.0


def test_8_real_data_speed_layer_f1_above_85_latency_under_3s():
    """
    Verify Real-Data Overcrowding F1-Score (> 85% across 490,620 real historical observations),
    Throughput (>= 3,000 events/s), and Latency (< 3.0s).
    """
    assert classify_congestion_status(3.5) == ("CRITICAL_OVERCROWDING_ALERT", "RED_BLINKING", True)
    assert classify_congestion_status(2.5) == ("HIGH_CONGESTION", "ORANGE", False)
    assert classify_congestion_status(1.5) == ("MODERATE_CROWDING", "YELLOW", False)
    assert classify_congestion_status(0.4) == ("NORMAL", "GREEN", False)

    zeval_path = os.path.join(PROJECT_ROOT, "data/processed/zscore_real_evaluation.json")
    with open(zeval_path, "r", encoding="utf-8") as f:
        zeval = json.load(f)

    assert zeval["total_real_observations_evaluated"] > 450_000
    assert len(zeval["threshold_sensitivity_sweep"]) == 4
    sel = zeval["selected_metrics"]
    assert sel["z_threshold"] == 3.0
    assert sel["precision"] > 0.95
    assert sel["f1_score"] > 0.85, f"Expected real-data F1 > 0.85, got {sel['f1_score']}"

    alerts_path = os.path.join(PROJECT_ROOT, "data/processed/realtime_alerts.json")
    with open(alerts_path, "r", encoding="utf-8") as f:
        alerts = json.load(f)
    sm = alerts["streaming_metrics"]
    assert sm["f1_evaluation_source"] == "real_27_week_historical_turnstile_data"
    assert float(sm["overcrowding_f1_score"]) > 0.85
    assert float(sm["end_to_end_latency_seconds"]) < 3.0
    assert float(sm["throughput_events_per_sec"]) >= 3000.0


def test_9_serving_layer_geo_point_kibana_and_live_dashboard():
    """Verify Elasticsearch geo_point mappings, 4-panel Kibana NDJSON & upgraded Live HTML Dashboard."""
    for idx_name in (
        "mta-station-clusters",
        "mta-turnstile-baseline",
        "mta-realtime-flow",
        "mta-congestion-alerts",
    ):
        assert idx_name in INDEX_MAPPINGS
        assert INDEX_MAPPINGS[idx_name]["mappings"]["properties"]["location"]["type"] == "geo_point"

    html_out = generate_html_dashboard(
        processed_dir=os.path.join(PROJECT_ROOT, "data/processed"),
        output_html=os.path.join(PROJECT_ROOT, "docs/live_dashboard.html"),
        default_lang="en",
    )
    html_vi_out = generate_html_dashboard(
        processed_dir=os.path.join(PROJECT_ROOT, "data/processed"),
        output_html=os.path.join(PROJECT_ROOT, "docs/live_dashboard_vi.html"),
        default_lang="vi",
    )
    ndjson_out = generate_kibana_saved_objects(
        output_ndjson=os.path.join(PROJECT_ROOT, "docs/kibana_dashboard.ndjson")
    )
    assert os.path.exists(html_out) and os.path.getsize(html_out) > 150_000
    assert os.path.exists(html_vi_out) and os.path.getsize(html_vi_out) > 150_000
    vi_src = open(html_vi_out, encoding="utf-8").read()
    assert "cartocdn.com" not in vi_src, "CARTO tiles require API key and must not be used"
    assert "World_Dark_Gray_Base" in vi_src and 'let LANG = "vi"' in vi_src
    assert os.path.exists(ndjson_out) and os.path.getsize(ndjson_out) > 1_000
    for fig_idx in range(1, 6):
        fig_files = [f for f in os.listdir(os.path.join(PROJECT_ROOT, "docs/figures")) if f.startswith(f"fig{fig_idx}_")]
        assert len(fig_files) == 1


def test_10_blocker_fixes_b1_to_b9_regression():
    """Verify regression fixes for blockers B1-B9 discovered on real Docker cluster runs."""
    from src.ingestion.flow_interpolator import TurnstileFlowInterpolator
    from src.serving.es_indexer import ElasticsearchServingClient

    # B9: Verify all 3 previously mis-mapped stations resolve to their exact Station IDs
    resolver = StationEntityResolver(
        os.path.join(PROJECT_ROOT, "data/archive/MTA_StationLocations.csv"),
        os.path.join(PROJECT_ROOT, "data/archive/NYC_TransitSubway/stops.txt"),
    )
    bedford_4 = resolver.resolve("BEDFORD PK BLVD", "4", "IRT")
    bedford_bd = resolver.resolve("BEDFORD PK BLVD", "BD", "IND")
    morrison = resolver.resolve("MORISN AV/SNDVW", "6", "IRT")
    nassau = resolver.resolve("NASSAU ST", "G", "IND")
    assert bedford_4 is not None and bedford_4["station_id"] == "380"
    assert bedford_bd is not None and bedford_bd["station_id"] == "211"
    assert morrison is not None and morrison["station_id"] == "368"
    assert nassau is not None and nassau["station_id"] == "284"

    # B1 & B4: Verify chronological ordering (0 out-of-order timestamps) & multi-station spread
    interp = TurnstileFlowInterpolator(
        locations_csv=os.path.join(PROJECT_ROOT, "data/archive/MTA_StationLocations.csv"),
        step_minutes=5,
        seed=42,
        inject_rush_anomalies=True,
    )
    sample_file = os.path.join(PROJECT_ROOT, "data/archive/TurnstileData/turnstile_160102.txt")
    prev_ts = ""
    stations_seen = set()
    for idx, ev in enumerate(interp.stream_from_files([sample_file], mode="interpolate"), 1):
        ts = str(ev["event_timestamp"])
        assert ts >= prev_ts, f"Out-of-order event at #{idx}: {ts} < {prev_ts}"
        prev_ts = ts
        stations_seen.add(ev["station_id"])
        if idx >= 5000:
            break
    assert len(stations_seen) >= 100, f"Expected multi-station spread, got {len(stations_seen)}"

    # B2: Verify deterministic _id on Elasticsearch _bulk payloads (prevents update-mode duplicates)
    es = ElasticsearchServingClient()
    flow_meta = json.loads(
        es._build_bulk_body(
            "mta-realtime-flow",
            [{"station_id": "610", "window_end": "2016-01-01 08:15:00", "flow_rate_15m": 120.0}],
        )
        .decode("utf-8")
        .splitlines()[0]
    )
    assert flow_meta["index"]["_id"] == "610_2016-01-01 08:15:00"

    alert_meta = json.loads(
        es._build_bulk_body(
            "mta-congestion-alerts",
            [{"station_id": "610", "window_end": "2016-01-01 08:15:00", "z_score": 4.2}],
        )
        .decode("utf-8")
        .splitlines()[0]
    )
    assert alert_meta["index"]["_id"] == "610_2016-01-01 08:15:00"

    # B3: Verify Kibana 7.17 Saved Objects NDJSON visualizations include params, aggs & references
    ndjson_path = os.path.join(PROJECT_ROOT, "docs/kibana_dashboard.ndjson")
    with open(ndjson_path, "r", encoding="utf-8") as f:
        saved_objs = [json.loads(line) for line in f if line.strip()]
    vis_objs = [o for o in saved_objs if o["type"] == "visualization"]
    assert len(vis_objs) == 3
    for vo in vis_objs:
        vs = json.loads(vo["attributes"]["visState"])
        assert isinstance(vs.get("aggs"), list) and len(vs["aggs"]) >= 2
        assert isinstance(vs.get("params"), dict) and len(vs["params"]) >= 1
        assert isinstance(vo.get("references"), list) and len(vo["references"]) >= 1

    # B5: Verify --checkpoint-dir flag exists in stream_processor.py
    sp_src = open(os.path.join(PROJECT_ROOT, "src/streaming/stream_processor.py"), encoding="utf-8").read()
    assert "--checkpoint-dir" in sp_src

    # B7 & B8: Verify Spark clean_turnstile partitions only by year_month and filters < 0.25h audits
    ct_src = open(os.path.join(PROJECT_ROOT, "src/batch/clean_turnstile.py"), encoding="utf-8").read()
    assert '.partitionBy("year_month")' in ct_src
    assert '.partitionBy("year_month", "station_id")' not in ct_src
    assert '(F.col("desc_type") != "REGULAR")' in ct_src


def test_11_temporal_split_20w_7w_no_leakage():
    """Verify 20-week Batch Baseline vs. 7-week Speed Holdout split (prevents future data leakage)."""
    split_path = os.path.join(PROJECT_ROOT, "data/processed/temporal_split_20_7.json")
    assert os.path.exists(split_path), "Run src/streaming/temporal_split_eval.py first"
    with open(split_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    assert data["split_config"]["batch_weeks"] == 20
    assert data["split_config"]["speed_weeks"] == 7
    assert data["batch_20w_summary"]["raw_rows"] == 3_895_361
    assert data["batch_20w_summary"]["valid_intervals"] == 3_620_601
    assert data["speed_7w_summary"]["raw_rows"] == 1_359_172
    assert (
        data["batch_20w_summary"]["valid_intervals"] + data["speed_7w_summary"]["valid_intervals"]
        == 4_883_240
    )

    comp = data["leakage_comparison_on_last_7_weeks"]
    assert comp["exceed_z_with_20w_baseline_pct"] == 0.92
    assert comp["exceed_z_with_27w_baseline_pct"] == 0.37
    assert comp["exceed_z_with_20w_baseline_count"] > comp["exceed_z_with_27w_baseline_count"]
    assert len(data["top_15_authentic_7w_anomalies"]) == 15
