"""Focused offline tests for src.events.hf_adapter (synthetic multi-day, continuity, retention, fail-closed, recovery).

Works in both Windows .venv (via PyArrow) and Docker Linux (via PySpark 3.5.8).
All multi-day packages created here are explicitly labeled SYNTHETIC_TEST_ONLY.
"""
from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
import yaml

from scripts.processing_hf_package import build as build_hf_package, sha as hf_sha
from src.common.validation import read_json, validate_config
from src.events.handoff import discover, publish_snapshot, sha
from src.events.hf_adapter import (
    _resolve_engine,
    ingest_and_publish,
    inspect_and_verify_package,
    read_curated_tables,
    write_curated_tables,
)
from src.events.pipeline import detect_events, run_pending

ROOT = Path(__file__).resolve().parents[1]
ENGINE = _resolve_engine("auto")


def _make_config(tmp_dir: Path, max_rows: int = 100000, max_fire: int = 5000) -> Path:
    cfg = yaml.safe_load((ROOT / "configs/project.yaml").read_text(encoding="utf-8"))
    cfg["project"]["fixture_mode"] = False
    cfg["processing"]["spark_driver_memory"] = "1g"
    cfg["event_runtime"]["max_rows_per_table"] = max_rows
    cfg["event_runtime"]["max_fire_candidates"] = max_fire
    out = tmp_dir / "project.test.yaml"
    out.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return out


def _aq_row(
    day: str,
    hour: int,
    value: float,
    baseline: float,
    sensor_id: str = "21632",
    with_weather: bool = True,
) -> tuple[dict, dict]:
    ts = f"{day}T{hour:02d}:00:00Z"
    dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    end_ts = (dt + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    ctx = {
        "sensor_id": sensor_id,
        "location_id": "7441",
        "timestamp_utc": ts,
        "period_end_utc": end_ts,
        "latitude": 21.0285,
        "longitude": 105.8542,
        "parameter": "pm25",
        "value_ugm3": float(value),
        "has_flags": False,
        "source": "openaq",
        "weather_grid_id": "21.00_105.75" if with_weather else None,
        "weather_timestamp_utc": ts if with_weather else None,
        "weather_distance_km": 2.1 if with_weather else None,
        "temperature_c": 24.0 if with_weather else None,
        "wind_u_ms": -1.5 if with_weather else None,
        "wind_v_ms": -1.0 if with_weather else None,
        "precipitation_mm_1h": 0.0 if with_weather else None,
    }
    base = {
        "sensor_id": sensor_id,
        "parameter": "pm25",
        "timestamp_utc": ts,
        "baseline_ugm3": float(baseline),
        "sample_count": 20,
        "method": "same_utc_hour_median_30d_v1",
        "is_usable": True,
    }
    return ctx, base


def _fire_row(
    hotspot_id: str,
    ts_utc: str,
    lat: float,
    lon: float,
    frp: float | None = 12.5,
    confidence: str = "n",
    with_weather: bool = False,
) -> dict:
    return {
        "hotspot_id": hotspot_id,
        "timestamp_utc": ts_utc,
        "latitude": float(lat),
        "longitude": float(lon),
        "frp_mw": float(frp) if frp is not None else None,
        "confidence_raw": confidence,
        "satellite": "N20",
        "instrument": "VIIRS",
        "daynight": "D",
        "source_product": "VIIRS_NOAA20_SP",
        "source": "nasa_firms",
        "weather_grid_id": "21.00_105.75" if with_weather else None,
        "weather_timestamp_utc": ts_utc[:13] + ":00:00Z" if with_weather else None,
        "weather_distance_km": 3.0 if with_weather else None,
        "temperature_c": 25.0 if with_weather else None,
        "wind_u_ms": -1.2 if with_weather else None,
        "wind_v_ms": -0.8 if with_weather else None,
        "precipitation_mm_1h": 0.0 if with_weather else None,
    }


def _build_synthetic_daily_package(
    base_dir: Path,
    day: str,
    aq_ctx_rows: list[dict],
    aq_base_rows: list[dict],
    fire_ctx_rows: list[dict],
    config: dict,
    run_id: str,
    era5_region: str = "HANOI",
    firms_product: str = "VIIRS_NOAA20_SP",
    commit: str = "72d42df1ffe85756b5e47896ee8702f8b7ab52be",
) -> Path:
    """Create a complete HF daily package using the real processing_hf_package.build()."""
    job_dir = base_dir / f"job_{run_id}"
    pkg_dir = base_dir / f"pkg_{run_id}"

    # Write Curated tables using actual contract schemas
    write_curated_tables(
        {
            "air_quality_context_hourly": aq_ctx_rows,
            "air_quality_baseline": aq_base_rows,
            "fire_hotspots_context": fire_ctx_rows,
        },
        job_dir / "data/curated",
        config,
        engine=ENGINE,
        repo_root=ROOT,
    )

    # Create non-empty Silver directories matching HF package layout
    for silver_tbl in ("air_quality_hourly", "fire_hotspots", "weather_hourly"):
        s_dir = job_dir / "data/silver" / silver_tbl
        s_dir.mkdir(parents=True, exist_ok=True)
        # Copy a small valid parquet file so HF package builder sees _SUCCESS + *.parquet
        sample_pq = next((job_dir / "data/curated/air_quality_baseline").glob("*.parquet"))
        shutil.copy2(sample_pq, s_dir / "part-00000.parquet")
        (s_dir / "_SUCCESS").write_text("", encoding="utf-8")

    selection = {
        "aq_day": day,
        "firms_day": day,
        "era5_day": day,
        "era5_region": era5_region,
        "firms_preferred_product": firms_product,
        "selected_manifests": {"aq_hours": 31, "aq_locations": 1, "era5": 1, "firms": 1},
        "note": "SYNTHETIC_TEST_ONLY package for TASK 08A offline adapter verification",
    }
    (job_dir / "SELECTION.json").write_text(json.dumps(selection, indent=2) + "\n", encoding="utf-8")

    aq_wx = sum(1 for r in aq_ctx_rows if r["weather_grid_id"] is not None)
    fire_wx = sum(1 for r in fire_ctx_rows if r["weather_grid_id"] is not None)
    usable = sum(1 for r in aq_base_rows if r["is_usable"] is True)
    scope_report = {
        "days_utc": {
            "air_quality_hourly": day,
            "air_quality_baseline": day,
            "air_quality_context_hourly": day,
            "fire_hotspots": day,
            "fire_hotspots_context": day,
            "weather_hourly": day,
        },
        "scope": "UTC half-open [00:00, next 00:00) SYNTHETIC_TEST_ONLY",
        "tables": {
            "air_quality_hourly": {"day_utc": day, "rows": len(aq_ctx_rows)},
            "air_quality_baseline": {"day_utc": day, "rows": len(aq_base_rows), "usable_rows": usable},
            "air_quality_context_hourly": {
                "day_utc": day, "rows": len(aq_ctx_rows), "weather_matched_rows": aq_wx,
            },
            "fire_hotspots": {"day_utc": day, "rows": len(fire_ctx_rows)},
            "fire_hotspots_context": {
                "day_utc": day, "rows": len(fire_ctx_rows), "weather_matched_rows": fire_wx,
            },
            "weather_hourly": {"day_utc": day, "rows": 216},
        },
        "qc_warnings": ["SYNTHETIC_TEST_ONLY fixture"],
    }
    (job_dir / "SCOPE_REPORT.json").write_text(
        json.dumps(scope_report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    build_hf_package(job_dir, pkg_dir, run_id=run_id, commit=commit)
    return pkg_dir


def _rehash_package(pkg_dir: Path) -> None:
    lines = [
        f"{hf_sha(f)}  {f.relative_to(pkg_dir).as_posix()}"
        for f in sorted(pkg_dir.rglob("*"))
        if f.is_file() and f.name != "SHA256SUMS.txt"
    ]
    (pkg_dir / "SHA256SUMS.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _snapshot_loader(config: dict):
    """Return pipeline loader matching active engine (real load_parquet on Spark, PyArrow on Windows)."""
    if ENGINE == "spark":
        from src.events.pipeline import load_parquet
        return load_parquet
    return lambda snap, cfg: read_curated_tables(
        snap, cfg, engine="pyarrow", repo_root=ROOT, require_success=False
    )


class TestHFHandoffAdapter(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="test_hf_adapter_"))
        self.cfg_path = _make_config(self.tmp)
        self.config = validate_config(self.cfg_path)
        self.state_dir = self.tmp / "adapter_state"
        self.batches_dir = self.tmp / "curated_batches"
        self.events_dir = self.tmp / "events"
        self.loader = _snapshot_loader(self.config)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _build_three_day_scenario(self):
        """Construct 3 adjacent synthetic UTC days exercising cross-midnight AQ, transitive Fire, null weather."""
        # Day 1: 2024-11-01
        d1_aq_pairs = [
            _aq_row("2024-11-01", 10, 95.0, 50.0, with_weather=True),   # daytime AQ hr 1
            _aq_row("2024-11-01", 11, 105.0, 50.0, with_weather=True),  # daytime AQ hr 2
            _aq_row("2024-11-01", 15, 40.0, 50.0, with_weather=True),   # normal hr
            _aq_row("2024-11-01", 23, 110.0, 50.0, with_weather=True),  # cross-midnight AQ hr 1
        ]
        d1_fire = [
            # Transitive chain part 1 & 2 (a <-> b ~3.3 km, 9.5h; b <-> c ~3.3 km, 10.5h; a <-> c ~6.7 km > 5km!)
            _fire_row("fp-chain-a", "2024-11-01T14:00:00Z", 21.000, 105.800, frp=15.0, with_weather=True),
            _fire_row("fp-chain-b", "2024-11-01T23:30:00Z", 21.030, 105.800, frp=25.0, with_weather=False),
            # Separate Day 1 cluster with NULL weather context
            _fire_row("fp-d1-sep1", "2024-11-01T08:00:00Z", 16.000, 107.000, frp=10.0, with_weather=False),
            _fire_row("fp-d1-sep2", "2024-11-01T09:00:00Z", 16.010, 107.000, frp=20.0, with_weather=False),
        ]
        pkg1 = _build_synthetic_daily_package(
            self.tmp / "pkgs", "2024-11-01",
            [p[0] for p in d1_aq_pairs], [p[1] for p in d1_aq_pairs], d1_fire,
            self.config, run_id="run_synth_20241101",
        )

        # Day 2: 2024-11-02
        d2_aq_pairs = [
            _aq_row("2024-11-02", 0, 120.0, 50.0, with_weather=True),   # cross-midnight AQ hr 2
            _aq_row("2024-11-02", 6, 45.0, 50.0, with_weather=True),    # normal hr
        ]
        d2_fire = [
            # Transitive chain part 3 on Day 2 (bridges via fp-chain-b across midnight!)
            _fire_row("fp-chain-c", "2024-11-02T10:00:00Z", 21.060, 105.800, frp=35.0, with_weather=False),
            # Separate Day 2 cluster (one with weather to satisfy QC gate)
            _fire_row("fp-d2-sep1", "2024-11-02T12:00:00Z", 21.100, 105.900, frp=18.0, with_weather=True),
            _fire_row("fp-d2-sep2", "2024-11-02T13:00:00Z", 21.105, 105.900, frp=22.0, with_weather=False),
        ]
        pkg2 = _build_synthetic_daily_package(
            self.tmp / "pkgs", "2024-11-02",
            [p[0] for p in d2_aq_pairs], [p[1] for p in d2_aq_pairs], d2_fire,
            self.config, run_id="run_synth_20241102",
        )

        # Day 3: 2024-11-03
        d3_aq_pairs = [
            _aq_row("2024-11-03", 4, 90.0, 40.0, with_weather=True),
            _aq_row("2024-11-03", 5, 100.0, 40.0, with_weather=True),
        ]
        d3_fire = [
            _fire_row("fp-d3-sep1", "2024-11-03T07:00:00Z", 21.050, 105.850, frp=11.0, with_weather=True),
            _fire_row("fp-d3-sep2", "2024-11-03T08:00:00Z", 21.055, 105.850, frp=14.0, with_weather=False),
        ]
        pkg3 = _build_synthetic_daily_package(
            self.tmp / "pkgs", "2024-11-03",
            [p[0] for p in d3_aq_pairs], [p[1] for p in d3_aq_pairs], d3_fire,
            self.config, run_id="run_synth_20241103",
        )
        return (pkg1, d1_aq_pairs, d1_fire), (pkg2, d2_aq_pairs, d2_fire), (pkg3, d3_aq_pairs, d3_fire)

    def test_synthetic_multiday_cross_midnight_aq_fire_and_retention(self):
        (pkg1, d1_aq, d1_fire), (pkg2, d2_aq, d2_fire), (pkg3, _, _) = self._build_three_day_scenario()

        # --- Day 1 arrives ---
        r1 = ingest_and_publish([pkg1], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(r1["status"], "PUBLISHED")
        self.assertEqual(r1["sequence"], 1)
        self.assertEqual(r1["active_window"], ["2024-11-01"])
        self.assertEqual(run_pending(self.batches_dir, self.events_dir, self.config, loader=self.loader), 1)
        ev1 = read_json(self.events_dir / "events.json")
        aq1 = [e for e in ev1 if e["event_type"] == "AIR_QUALITY_ANOMALY"]
        fire1 = [e for e in ev1 if e["event_type"] == "FIRE_HOTSPOT_CLUSTER"]
        # Day 1 alone: only daytime AQ (23:00Z is single hour -> no cross-midnight event yet!)
        self.assertEqual(len(aq1), 1)
        self.assertEqual(aq1[0]["start_time_utc"], "2024-11-01T10:00:00Z")
        self.assertEqual(len(fire1), 2)
        chain_d1 = next(e for e in fire1 if "fp-chain-a" in e["evidence_ids"])
        self.assertEqual(chain_d1["evidence_ids"], ["fp-chain-a", "fp-chain-b"])
        chain_d1_id = chain_d1["event_id"]

        # --- Day 2 arrives (window_days=2 -> retains Day 1 + Day 2) ---
        r2 = ingest_and_publish([pkg2], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(r2["status"], "PUBLISHED")
        self.assertEqual(r2["sequence"], 2)
        self.assertEqual(r2["active_window"], ["2024-11-01", "2024-11-02"])
        self.assertEqual(r2["row_counts"]["air_quality_context_hourly"], 6)
        self.assertEqual(r2["row_counts"]["air_quality_baseline"], 6)
        self.assertEqual(r2["row_counts"]["fire_hotspots_context"], 7)
        self.assertEqual(run_pending(self.batches_dir, self.events_dir, self.config, loader=self.loader), 1)
        ev2 = read_json(self.events_dir / "events.json")

        # Independent direct-union reference check
        direct_tables = {
            "air_quality_context_hourly": [p[0] for p in d1_aq + d2_aq],
            "air_quality_baseline": [p[1] for p in d1_aq + d2_aq],
            "fire_hotspots_context": d1_fire + d2_fire,
        }
        ref_events = detect_events(direct_tables, self.config)
        self.assertEqual(ev2, ref_events)

        # Verify cross-midnight AQ event exists with exact metrics & evidence
        aq2 = [e for e in ev2 if e["event_type"] == "AIR_QUALITY_ANOMALY"]
        self.assertEqual(len(aq2), 2)  # Day 1 daytime AQ preserved + cross-midnight AQ newly formed
        xm_aq = next(e for e in aq2 if e["start_time_utc"] == "2024-11-01T23:00:00Z")
        self.assertEqual(xm_aq["end_time_utc"], "2024-11-02T01:00:00Z")
        self.assertEqual(xm_aq["metrics"]["duration_hours"], 2.0)
        self.assertEqual(xm_aq["metrics"]["peak_ugm3"], 120.0)
        self.assertEqual(xm_aq["metrics"]["mean_ugm3"], 115.0)
        self.assertEqual(xm_aq["metrics"]["baseline_ugm3"], 50.0)
        self.assertEqual(
            xm_aq["evidence_ids"],
            ["aq:21632:pm25:2024-11-01T23:00:00Z", "aq:21632:pm25:2024-11-02T00:00:00Z"],
        )

        # Verify cross-midnight transitive Fire cluster merged all 3 points (a-b-c) and updated event_id
        fire2 = [e for e in ev2 if e["event_type"] == "FIRE_HOTSPOT_CLUSTER"]
        self.assertEqual(len(fire2), 3)
        chain_d2 = next(e for e in fire2 if "fp-chain-a" in e["evidence_ids"])
        self.assertEqual(chain_d2["evidence_ids"], ["fp-chain-a", "fp-chain-b", "fp-chain-c"])
        self.assertEqual(chain_d2["metrics"]["hotspot_count"], 3)
        self.assertEqual(chain_d2["metrics"]["max_frp_mw"], 35.0)
        self.assertEqual(chain_d2["metrics"]["sum_frp_mw"], 75.0)
        self.assertNotEqual(chain_d2["event_id"], chain_d1_id)  # evidence changed -> new deterministic ID
        # Null weather cluster preserved
        sep_d1 = next(e for e in fire2 if "fp-d1-sep1" in e["evidence_ids"])
        self.assertIsNone(sep_d1["weather_context"])

        # Identical replay of Day 2 is a strict no-op (no new sequence)
        r2_replay = ingest_and_publish([pkg2], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(r2_replay["status"], "NOOP_IDENTICAL_REPLAY")
        self.assertFalse(r2_replay["published"])
        self.assertEqual(r2_replay["sequence"], 2)

        # Archive hash of seq=2 before Day 3 eviction
        arch_seq2 = self.events_dir / "history" / r2["batch_id"] / "events.json"
        arch_seq2_sha_before = sha(arch_seq2)

        # --- Day 3 arrives (window_days=2 -> Day 1 ages out; active=[Day 2, Day 3]) ---
        r3 = ingest_and_publish([pkg3], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(r3["status"], "PUBLISHED")
        self.assertEqual(r3["sequence"], 3)
        self.assertEqual(r3["active_window"], ["2024-11-02", "2024-11-03"])
        self.assertEqual(run_pending(self.batches_dir, self.events_dir, self.config, loader=self.loader), 1)
        ev3 = read_json(self.events_dir / "events.json")
        # Day 1 events left active snapshot; Day 2 00:00Z alone is 1 hr -> cross-midnight AQ aged out; Day 3 AQ present
        aq3 = [e for e in ev3 if e["event_type"] == "AIR_QUALITY_ANOMALY"]
        self.assertEqual(len(aq3), 1)
        self.assertEqual(aq3[0]["start_time_utc"], "2024-11-03T04:00:00Z")
        # Day 2 chain point fp-chain-c is now isolated (fp-chain-a/b evicted) -> only sep clusters for D2 & D3 remain
        fire3 = [e for e in ev3 if e["event_type"] == "FIRE_HOTSPOT_CLUSTER"]
        self.assertEqual(len(fire3), 2)
        all_fire_eids = {eid for e in fire3 for eid in e["evidence_ids"]}
        self.assertNotIn("fp-chain-a", all_fire_eids)
        self.assertNotIn("fp-d1-sep1", all_fire_eids)
        self.assertIn("fp-d2-sep1", all_fire_eids)
        self.assertIn("fp-d3-sep1", all_fire_eids)
        # Historical archive from seq=2 remains untouched
        self.assertEqual(sha(arch_seq2), arch_seq2_sha_before)

    def test_gap_out_of_order_and_min_window_hold(self):
        (pkg1, _, _), (pkg2, _, _), (pkg3, _, _) = self._build_three_day_scenario()

        # Hold until min_window_days=2 satisfied
        r_hold = ingest_and_publish(
            [pkg1], self.state_dir, self.batches_dir, self.cfg_path,
            window_days=2, min_window_days=2, engine=ENGINE,
        )
        self.assertEqual(r_hold["status"], "HELD_BELOW_MIN_WINDOW")
        self.assertFalse(r_hold["published"])
        self.assertEqual(r_hold["sequence"], 0)
        self.assertEqual(discover(self.batches_dir), [])

        # Gap: Day 3 without Day 2 must fail closed
        with self.assertRaisesRegex(ValueError, "Non-contiguous day gap"):
            ingest_and_publish([pkg3], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(discover(self.batches_dir), [])

        # Day 2 arrives -> satisfies min_window_days=2 and publishes [Day 1, Day 2]
        r_pub = ingest_and_publish(
            [pkg2], self.state_dir, self.batches_dir, self.cfg_path,
            window_days=2, min_window_days=2, engine=ENGINE,
        )
        self.assertEqual(r_pub["status"], "PUBLISHED")
        self.assertEqual(r_pub["sequence"], 1)
        self.assertEqual(r_pub["active_window"], ["2024-11-01", "2024-11-02"])

        # Advance to Day 3 (evicts Day 1)
        ingest_and_publish([pkg3], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # Late out-of-window arrival of Day 1 rejected explicitly
        with self.assertRaisesRegex(ValueError, "older than active rolling window"):
            ingest_and_publish([pkg1], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # Separate workspace: passing [pkg2, pkg1] out-of-order in one call sorts & succeeds contiguously
        s2 = self.tmp / "state_unordered"
        b2 = self.tmp / "batches_unordered"
        r_multi = ingest_and_publish([pkg2, pkg1], s2, b2, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(r_multi["status"], "PUBLISHED")
        self.assertEqual(r_multi["active_window"], ["2024-11-01", "2024-11-02"])

    def test_conflicting_day_rejected_and_explicit_revision_replaces_cleanly(self):
        (pkg1, d1_aq, d1_fire), _, _ = self._build_three_day_scenario()
        r1 = ingest_and_publish([pkg1], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(r1["sequence"], 1)
        self.assertEqual(run_pending(self.batches_dir, self.events_dir, self.config, loader=self.loader), 1)
        ev1_sha = sha(self.events_dir / "events.json")

        # Revised Day 1: removes daytime AQ anomaly and replaces fire cluster with revised hotspot IDs
        rev_aq_pairs = [
            _aq_row("2024-11-01", 10, 45.0, 50.0, with_weather=True),
            _aq_row("2024-11-01", 11, 46.0, 50.0, with_weather=True),
        ]
        rev_fire = [
            _fire_row("fp-rev-1", "2024-11-01T14:00:00Z", 21.010, 105.810, frp=50.0, with_weather=True),
            _fire_row("fp-rev-2", "2024-11-01T14:30:00Z", 21.015, 105.810, frp=60.0, with_weather=False),
        ]
        pkg1_rev = _build_synthetic_daily_package(
            self.tmp / "pkgs", "2024-11-01",
            [p[0] for p in rev_aq_pairs], [p[1] for p in rev_aq_pairs], rev_fire,
            self.config, run_id="run_synth_20241101_rev2",
        )

        # Default (allow_revision=False) -> FAIL CLOSED
        with self.assertRaisesRegex(ValueError, "Conflicting package digest"):
            ingest_and_publish([pkg1_rev], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(len(discover(self.batches_dir)), 1)
        self.assertEqual(sha(self.events_dir / "events.json"), ev1_sha)

        # allow_revision=True without revision_reason -> FAIL CLOSED
        with self.assertRaisesRegex(ValueError, "revision-reason"):
            ingest_and_publish(
                [pkg1_rev], self.state_dir, self.batches_dir, self.cfg_path,
                window_days=2, allow_revision=True, engine=ENGINE,
            )

        # Explicit revision with reason -> replaces Day 1 cleanly (no stale rows/evidence)
        r_rev = ingest_and_publish(
            [pkg1_rev], self.state_dir, self.batches_dir, self.cfg_path,
            window_days=2, allow_revision=True, revision_reason="Corrected upstream OpenAQ/FIRMS batch",
            engine=ENGINE,
        )
        self.assertEqual(r_rev["status"], "PUBLISHED")
        self.assertEqual(r_rev["sequence"], 2)
        self.assertEqual(r_rev["revisions_applied"], ["2024-11-01"])
        self.assertEqual(run_pending(self.batches_dir, self.events_dir, self.config, loader=self.loader), 1)
        ev_rev = read_json(self.events_dir / "events.json")
        self.assertEqual(len(ev_rev), 1)
        self.assertEqual(ev_rev[0]["evidence_ids"], ["fp-rev-1", "fp-rev-2"])
        # Old rows completely absent
        ledger = read_json(self.state_dir / "ledger.json")
        self.assertEqual(ledger["days"]["2024-11-01"]["revision"], 2)
        self.assertEqual(ledger["days"]["2024-11-01"]["revision_reason"], "Corrected upstream OpenAQ/FIRMS batch")

    def test_fail_closed_tamper_qc_schema_bounds_caps_and_retry(self):
        (pkg1, _, _), (pkg2, d2_aq, d2_fire), _ = self._build_three_day_scenario()
        r1 = ingest_and_publish([pkg1], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(run_pending(self.batches_dir, self.events_dir, self.config, loader=self.loader), 1)
        ev1_sha = sha(self.events_dir / "events.json")
        ckpt1_sha = sha(self.events_dir / "checkpoint.json")

        # 1. Invalid checksum (1-byte tampered parquet)
        bad_tamper = self.tmp / "bad_tamper"
        shutil.copytree(pkg2, bad_tamper)
        pq_f = next((bad_tamper / "curated/air_quality_context_hourly").glob("*.parquet"))
        raw = bytearray(pq_f.read_bytes())
        raw[-1] ^= 0xFF
        pq_f.write_bytes(bytes(raw))
        with self.assertRaisesRegex(ValueError, "Invalid file in package"):
            ingest_and_publish([bad_tamper], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # 2. Missing SCOPE_REPORT.json
        bad_missing_qc = self.tmp / "bad_missing_qc"
        shutil.copytree(pkg2, bad_missing_qc)
        (bad_missing_qc / "SCOPE_REPORT.json").unlink()
        with self.assertRaises(ValueError):
            ingest_and_publish([bad_missing_qc], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # 3. Rehashed QC gate failure (weather_matched_rows=0)
        bad_qc = self.tmp / "bad_qc"
        shutil.copytree(pkg2, bad_qc)
        sr = read_json(bad_qc / "SCOPE_REPORT.json")
        sr["tables"]["fire_hotspots_context"]["weather_matched_rows"] = 0
        (bad_qc / "SCOPE_REPORT.json").write_text(json.dumps(sr, indent=2) + "\n", encoding="utf-8")
        _rehash_package(bad_qc)
        with self.assertRaisesRegex(ValueError, "PUBLISH BLOCKED"):
            ingest_and_publish([bad_qc], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # 4. Path traversal in SHA256SUMS.txt
        bad_trav = self.tmp / "bad_trav"
        shutil.copytree(pkg2, bad_trav)
        (bad_trav / "SHA256SUMS.txt").write_text(("0" * 64) + "  ../escape.txt\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Unsafe/duplicate checksum entry"):
            ingest_and_publish([bad_trav], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # 5. Out-of-window row inside claimed day (timestamp on 2024-11-03 inside 2024-11-02 pkg)
        oow_aq = list(d2_aq) + [_aq_row("2024-11-03", 1, 50.0, 50.0, with_weather=True)]
        bad_oow = _build_synthetic_daily_package(
            self.tmp / "bad_pkgs", "2024-11-02",
            [p[0] for p in oow_aq], [p[1] for p in oow_aq], d2_fire,
            self.config, run_id="run_bad_oow_20241102",
        )
        with self.assertRaisesRegex(ValueError, "outside claimed UTC day"):
            ingest_and_publish([bad_oow], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # 6. Duplicate primary key inside package
        dup_fire = list(d2_fire) + [copy.deepcopy(d2_fire[0])]
        bad_dup = _build_synthetic_daily_package(
            self.tmp / "bad_pkgs", "2024-11-02",
            [p[0] for p in d2_aq], [p[1] for p in d2_aq], dup_fire,
            self.config, run_id="run_bad_dup_20241102",
        )
        with self.assertRaisesRegex(ValueError, "duplicate primary key"):
            ingest_and_publish([bad_dup], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # 7. Inconsistent AQ context vs baseline keys
        bad_aq_mismatch = _build_synthetic_daily_package(
            self.tmp / "bad_pkgs", "2024-11-02",
            [p[0] for p in d2_aq], [d2_aq[0][1]], d2_fire,
            self.config, run_id="run_bad_aq_keys_20241102",
        )
        with self.assertRaisesRegex(ValueError, "Inconsistent AQ keys"):
            ingest_and_publish([bad_aq_mismatch], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # 8. Incompatible ERA5 region (VN_BBOX after HANOI) & incompatible science config
        bad_region = _build_synthetic_daily_package(
            self.tmp / "bad_pkgs", "2024-11-02",
            [p[0] for p in d2_aq], [p[1] for p in d2_aq], d2_fire,
            self.config, run_id="run_bad_region_20241102", era5_region="VN_BBOX",
        )
        with self.assertRaisesRegex(ValueError, "Incompatible provenance/config"):
            ingest_and_publish([bad_region], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        bad_sci_dir = self.tmp / "bad_sci"
        bad_sci_dir.mkdir()
        bad_sci_cfg_data = yaml.safe_load(self.cfg_path.read_text(encoding="utf-8"))
        bad_sci_cfg_data["algorithms"]["air_quality"]["anomaly"]["min_consecutive_hours"] = 3
        bad_sci_cfg = bad_sci_dir / "project.sci.yaml"
        bad_sci_cfg.write_text(yaml.safe_dump(bad_sci_cfg_data, sort_keys=False), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Incompatible provenance/config"):
            ingest_and_publish([pkg2], self.state_dir, self.batches_dir, bad_sci_cfg, window_days=2, engine=ENGINE)

        # 8b. Invalid Parquet schema (dropped column in air_quality_baseline, rehashed so schema check catches it)
        bad_schema = self.tmp / "bad_schema"
        shutil.copytree(pkg2, bad_schema)
        base_dir = bad_schema / "curated/air_quality_baseline"
        if ENGINE == "pyarrow":
            import pyarrow.parquet as pq
            pq_p = next(base_dir.glob("*.parquet"))
            tbl = pq.read_table(pq_p).drop(["is_usable"])
            pq.write_table(tbl, pq_p)
        else:
            from pyspark.sql import SparkSession
            sp = SparkSession.builder.appName("BadSchemaTest").master("local[2]").config("spark.sql.session.timeZone", "UTC").getOrCreate()
            try:
                sp.sparkContext.setLogLevel("ERROR")
                df = sp.read.parquet(str(base_dir)).drop("is_usable")
                tmp_out = self.tmp / "bad_schema_tmp"
                df.coalesce(1).write.mode("overwrite").parquet(str(tmp_out))
                shutil.rmtree(base_dir)
                shutil.copytree(tmp_out, base_dir, ignore=shutil.ignore_patterns(".*.crc"))
            finally:
                sp.stop()
        _rehash_package(bad_schema)
        with self.assertRaisesRegex(ValueError, "Parquet columns differ from Data Contract"):
            ingest_and_publish([bad_schema], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # 9. Runtime cap exceeded before publish (max_rows_per_table & max_fire_candidates)
        cap_rows_cfg = _make_config(self.tmp / "cap_rows", max_rows=5, max_fire=5000) if (self.tmp / "cap_rows").mkdir() is None else None
        with self.assertRaisesRegex(ValueError, "max_rows_per_table"):
            ingest_and_publish([pkg2], self.state_dir, self.batches_dir, cap_rows_cfg, window_days=2, engine=ENGINE)

        cap_fire_cfg = _make_config(self.tmp / "cap_fire", max_rows=100000, max_fire=3) if (self.tmp / "cap_fire").mkdir() is None else None
        with self.assertRaisesRegex(ValueError, "max_fire_candidates"):
            ingest_and_publish([pkg2], self.state_dir, self.batches_dir, cap_fire_cfg, window_days=2, engine=ENGINE)

        # 10. Package resource limit exceeded
        with self.assertRaisesRegex(ValueError, "max_package_bytes"):
            inspect_and_verify_package(pkg2, self.config, engine=ENGINE, max_package_bytes=100)

        # 11. Symlink inside package (run wherever OS allows symlink creation, always true on Linux Docker)
        bad_link = self.tmp / "bad_link"
        shutil.copytree(pkg2, bad_link)
        try:
            os.symlink(pkg2 / "README.md", bad_link / "evil_link")
            created_symlink = True
        except OSError:
            created_symlink = False
        if created_symlink:
            with self.assertRaisesRegex(ValueError, "Symlink prohibited"):
                ingest_and_publish([bad_link], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)

        # Confirm previous committed state remained completely intact after all failures
        self.assertEqual(len(discover(self.batches_dir)), 1)
        self.assertEqual(sha(self.events_dir / "events.json"), ev1_sha)
        self.assertEqual(sha(self.events_dir / "checkpoint.json"), ckpt1_sha)

        # Retry with valid Day 2 succeeds cleanly as seq=2
        r2 = ingest_and_publish([pkg2], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(r2["status"], "PUBLISHED")
        self.assertEqual(r2["sequence"], 2)
        self.assertEqual(run_pending(self.batches_dir, self.events_dir, self.config, loader=self.loader), 1)
        self.assertEqual(read_json(self.events_dir / "checkpoint.json")["sequence"], 2)

    def test_crash_recovery_after_publish_and_external_sequence_conflict(self):
        (pkg1, _, _), (pkg2, _, _), _ = self._build_three_day_scenario()

        # Actual fault injection: crash AFTER publish_snapshot succeeds, BEFORE ledger finalization
        def _crash_hook(batch_id, seq):
            raise RuntimeError(f"Injected crash after publish_snapshot({batch_id}, seq={seq})")

        with self.assertRaisesRegex(RuntimeError, "Injected crash after publish_snapshot"):
            ingest_and_publish(
                [pkg1], self.state_dir, self.batches_dir, self.cfg_path,
                window_days=2, engine=ENGINE, on_after_publish=_crash_hook,
            )

        # Snapshot seq=1 IS committed on disk while ledger still has pending_publish and last_sequence=0
        self.assertEqual(len(discover(self.batches_dir)), 1)
        ledger_mid = read_json(self.state_dir / "ledger.json")
        self.assertEqual(ledger_mid["last_sequence"], 0)
        self.assertIsNotNone(ledger_mid["pending_publish"])

        # Retry with the SAME Day 1 package: reconciles pending_publish -> NO duplicate publish, NO seq reuse!
        r_retry = ingest_and_publish([pkg1], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertTrue(r_retry["recovered"])
        self.assertFalse(r_retry["published"])
        self.assertEqual(r_retry["status"], "NOOP_IDENTICAL_REPLAY")
        self.assertEqual(r_retry["sequence"], 1)
        self.assertEqual(len(discover(self.batches_dir)), 1)

        ledger_after = read_json(self.state_dir / "ledger.json")
        self.assertEqual(ledger_after["last_sequence"], 1)
        self.assertIsNone(ledger_after["pending_publish"])
        self.assertTrue(ledger_after["published_snapshots"][0]["recovered_from_pending"])

        # Next valid day publishes cleanly as seq=2
        r2 = ingest_and_publish([pkg2], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)
        self.assertEqual(r2["sequence"], 2)
        self.assertEqual(len(discover(self.batches_dir)), 2)

        # External unrecorded higher sequence placed directly into batches_dir -> FAIL CLOSED
        publish_snapshot(pkg2 / "curated", self.batches_dir, "rogue-external-b99", 99)
        with self.assertRaisesRegex(ValueError, "Sequence conflict"):
            ingest_and_publish([pkg2], self.state_dir, self.batches_dir, self.cfg_path, window_days=2, engine=ENGINE)


if __name__ == "__main__":
    unittest.main()
