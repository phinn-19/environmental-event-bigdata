"""Offline integration & fault-injection tests for Automatic HF Cloud Sync Service.

Covers all 15 scenarios in TASK 10F.5C Section F using controlled mocked remote
transports serving real verified HF packages (when present locally or via
CLOUD_SYNC_REAL_PACKAGES_DIR) plus self-contained CI-safe synthetic suites.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest

import yaml

from scripts.processing_hf_package import TABLES as PROCESSING_TABLES, build as build_hf_package
from src.common.validation import read_json
from src.events.cloud_sync import (
    ConcurrentWriterError,
    LocalDirectoryTransport,
    NamespaceSpec,
    RemoteFileInfo,
    RemotePackageListing,
    SyncConfig,
    SyncLimits,
    collect_status,
    inspect_remote_package_metadata,
    load_sync_config,
    run_sync_cycle,
    watch_loop,
)
from src.events.handoff import sha
from src.events.hf_adapter import write_curated_tables


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REAL_PKGS = Path(
    r"C:\Users\Admin\environmental-event-bigdata-integration\data\cloud_validation\remote_published"
)
REAL_PKGS_DIR = Path(os.environ.get("CLOUD_SYNC_REAL_PACKAGES_DIR", str(DEFAULT_REAL_PKGS)))
CANONICAL_2024_SHA256 = "571c6ec27ebb5481d227ea6cbf82fd459da6930cc0c2407b93524b0a18d0dc4d"
CANONICAL_2026_DAY1_SHA256 = "5bb1ed28c2767b221607cc6da982c9d6bbb0f3b2a2a60378d1f877f6eed0963c"
CANONICAL_2026_MULTIDAY_SHA256 = "8c19041f248b22096d4a01f19f950088714b5c3c00549e11edaf3b1e77e657f0"


def _write_project_yaml(dest: Path, events_dir: Path) -> Path:
    base = yaml.safe_load((REPO_ROOT / "configs/project.yaml").read_text(encoding="utf-8"))
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(yaml.safe_dump(base, sort_keys=False), encoding="utf-8")
    return dest


def _make_namespace(
    lab_root: Path,
    name: str,
    *,
    era5_region: str,
    min_day: str,
    max_day: str | None,
    window_days: int,
) -> NamespaceSpec:
    ns_root = lab_root / name
    events_dir = ns_root / "events"
    proj_cfg = _write_project_yaml(ns_root / "config/project.yaml", events_dir)
    return NamespaceSpec(
        name=name,
        era5_region=era5_region,
        min_day_utc=min_day,
        max_day_utc=max_day,
        window_days=window_days,
        min_window_days=1,
        batch_prefix="hf-rolling",
        project_config=proj_cfg,
        staging_dir=ns_root / "sync/staging",
        verified_dir=ns_root / "sync/verified",
        adapter_state_dir=ns_root / "adapter_state",
        batches_dir=ns_root / "curated_batches",
        events_dir=events_dir,
        sync_state_dir=ns_root / "sync/state",
        enabled=True,
    )


def _make_synthetic_package(
    dest_dir: Path,
    *,
    run_id: str,
    day_utc: str,
    era5_region: str = "HANOI",
    hotspot_lat: float = 21.01,
    hotspot_lon: float = 105.84,
    frp_mw: float = 15.0,
) -> Path:
    """Create a complete contract-valid daily HF package using PyArrow (no Spark needed)."""
    base_cfg = yaml.safe_load((REPO_ROOT / "configs/project.yaml").read_text(encoding="utf-8"))
    job = dest_dir.parent / f".job-{run_id}"
    job.mkdir(parents=True, exist_ok=True)
    ts0 = f"{day_utc}T01:00:00Z"
    ts1 = f"{day_utc}T02:00:00Z"
    tables = {
        "air_quality_context_hourly": [
            {
                "sensor_id": "13502154",
                "location_id": "4946813",
                "timestamp_utc": ts0,
                "period_end_utc": ts1,
                "latitude": 21.0052,
                "longitude": 105.8418,
                "parameter": "pm25",
                "value_ugm3": 20.0,
                "has_flags": False,
                "source": "openaq",
                "weather_grid_id": "era5:regular_ll:0.250000:0.250000:21.000000:105.750000",
                "weather_timestamp_utc": ts0,
                "weather_distance_km": 9.5,
                "temperature_c": 24.5,
                "dewpoint_c": 18.0,
                "wind_u_ms": -1.2,
                "wind_v_ms": 0.5,
                "precipitation_mm_1h": 0.0,
            }
        ],
        "air_quality_baseline": [
            {
                "sensor_id": "13502154",
                "parameter": "pm25",
                "timestamp_utc": ts0,
                "baseline_ugm3": 22.0,
                "sample_count": 20,
                "method": "same_utc_hour_median_30d_v1",
                "is_usable": True,
            }
        ],
        "fire_hotspots_context": [
            {
                "hotspot_id": f"hs-{day_utc}-1",
                "timestamp_utc": f"{day_utc}T06:00:00Z",
                "latitude": hotspot_lat,
                "longitude": hotspot_lon,
                "frp_mw": frp_mw,
                "confidence_raw": "n",
                "satellite": "N20",
                "instrument": "VIIRS",
                "daynight": "D",
                "source_product": "VIIRS_NOAA20_NRT",
                "source": "nasa_firms",
                "weather_grid_id": "era5:regular_ll:0.250000:0.250000:21.000000:105.750000",
                "weather_timestamp_utc": f"{day_utc}T06:00:00Z",
                "weather_distance_km": 9.5,
                "temperature_c": 26.0,
                "wind_u_ms": -1.0,
                "wind_v_ms": 0.4,
                "precipitation_mm_1h": 0.0,
            },
            {
                "hotspot_id": f"hs-{day_utc}-2",
                "timestamp_utc": f"{day_utc}T06:05:00Z",
                "latitude": hotspot_lat + 0.002,
                "longitude": hotspot_lon + 0.002,
                "frp_mw": frp_mw + 2.0,
                "confidence_raw": "h",
                "satellite": "N20",
                "instrument": "VIIRS",
                "daynight": "D",
                "source_product": "VIIRS_NOAA20_NRT",
                "source": "nasa_firms",
                "weather_grid_id": "era5:regular_ll:0.250000:0.250000:21.000000:105.750000",
                "weather_timestamp_utc": f"{day_utc}T06:00:00Z",
                "weather_distance_km": 9.6,
                "temperature_c": 26.0,
                "wind_u_ms": -1.0,
                "wind_v_ms": 0.4,
                "precipitation_mm_1h": 0.0,
            },
        ],
    }
    write_curated_tables(tables, job / "data/curated", base_cfg, engine="auto", repo_root=REPO_ROOT)
    # Minimal silver parquet stubs required by build_hf_package
    for table in PROCESSING_TABLES["silver"]:
        tdir = job / "data/silver" / table
        tdir.mkdir(parents=True, exist_ok=True)
        (tdir / "_SUCCESS").write_text("", encoding="utf-8")
        (tdir / "part-00000.parquet").write_bytes(b"silver-stub-" + table.encode())

    (job / "SELECTION.json").write_text(
        json.dumps(
            {
                "aq_day": day_utc,
                "firms_day": day_utc,
                "era5_day": day_utc,
                "era5_region": era5_region,
                "firms_preferred_product": "VIIRS_NOAA20_NRT",
                "manifest_checksums": {"synthetic/m.manifest.json": hashlib.sha256(day_utc.encode()).hexdigest()},
            },
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    (job / "SCOPE_REPORT.json").write_text(
        json.dumps(
            {
                "days_utc": {t: day_utc for names in PROCESSING_TABLES.values() for t in names},
                "tables": {
                    "air_quality_hourly": {"day_utc": day_utc, "rows": 1},
                    "fire_hotspots": {"day_utc": day_utc, "rows": 2},
                    "weather_hourly": {"day_utc": day_utc, "rows": 24},
                    "air_quality_baseline": {"day_utc": day_utc, "rows": 1, "usable_rows": 1},
                    "air_quality_context_hourly": {"day_utc": day_utc, "rows": 1, "weather_matched_rows": 1},
                    "fire_hotspots_context": {"day_utc": day_utc, "rows": 2, "weather_matched_rows": 2},
                },
                "qc_warnings": [],
            },
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    build_hf_package(job, dest_dir, run_id, "f52e5db90d20edc391d409472007bd8fb692c3e5")
    shutil.rmtree(job)
    return dest_dir


class _FlakyTransport:
    transport_name = "flaky_mock"

    def __init__(self, inner: LocalDirectoryTransport, *, fail_list_times: int = 0, fail_download_times: int = 0, partial_download: bool = False, timeout_always: bool = False):
        self.inner = inner
        self.fail_list_times = fail_list_times
        self.fail_download_times = fail_download_times
        self.partial_download = partial_download
        self.timeout_always = timeout_always
        self.list_calls = 0
        self.dl_calls = 0

    def list_packages(self, bucket: str, prefix: str, *, timeout_s: float):
        self.list_calls += 1
        if self.timeout_always:
            raise TimeoutError("Simulated remote HF list timeout")
        if self.list_calls <= self.fail_list_times:
            raise ConnectionError("Transient network reset during list")
        return self.inner.list_packages(bucket, prefix, timeout_s=timeout_s)

    def download_files(self, bucket: str, pairs: list[tuple[str, Path]], *, timeout_s: float):
        self.dl_calls += 1
        if self.timeout_always:
            raise TimeoutError("Simulated remote HF download timeout")
        if self.dl_calls <= self.fail_download_times:
            raise ConnectionError("Transient network error during download")
        self.inner.download_files(bucket, pairs, timeout_s=timeout_s)
        if self.partial_download and pairs:
            # Truncate the last parquet file to simulate an incomplete download
            for _, dest in pairs:
                if dest.suffix == ".parquet":
                    dest.write_bytes(dest.read_bytes()[:4])
                    break


class CloudSyncServiceSyntheticTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.lab = Path(self.tmp.name) / "lab"
        self.remote_dir = Path(self.tmp.name) / "remote_bucket"
        self.remote_dir.mkdir(parents=True)
        self.ns_recent = _make_namespace(
            self.lab, "recent_2026", era5_region="HANOI", min_day="2026-01-01", max_day="2026-12-31", window_days=2
        )
        self.cfg = SyncConfig(
            bucket="CourseworkBigData/env-event-lake",
            prefix="processing/automated/manual",
            namespaces=(self.ns_recent,),
            limits=SyncLimits(max_packages_per_cycle=2),
            timeout_seconds=5.0,
            max_retries=2,
            retry_backoff_seconds=0.01,
            watch_interval_seconds=0.05,
        )

    def test_10_network_retry_timeout_and_partial_download_rejected(self) -> None:
        _make_synthetic_package(self.remote_dir / "run_gha_1001_1", run_id="run_gha_1001_1", day_utc="2026-11-16")
        base = LocalDirectoryTransport(self.remote_dir)

        engine = os.environ.get("CLOUD_SYNC_TEST_ENGINE", "auto")
        # Transient list + download failures succeed within bounded retries
        flaky_ok = _FlakyTransport(base, fail_list_times=1, fail_download_times=1)
        res = run_sync_cycle(self.cfg, flaky_ok, mode="once", engine=engine)
        self.assertEqual(res["namespaces"]["recent_2026"]["status"], "SYNCED")
        self.assertEqual(flaky_ok.list_calls, 2)
        self.assertGreaterEqual(flaky_ok.dl_calls, 2)
        good_sha = sha(self.ns_recent.events_dir / "events.json")

        # Persistent timeout fails cleanly without corrupting existing good events
        flaky_to = _FlakyTransport(base, timeout_always=True)
        with self.assertRaises(TimeoutError):
            run_sync_cycle(self.cfg, flaky_to, mode="once", engine=engine)
        self.assertEqual(sha(self.ns_recent.events_dir / "events.json"), good_sha)

        # Partial download on day 2 is rejected and leaves day 1 events untouched
        _make_synthetic_package(self.remote_dir / "run_gha_1002_1", run_id="run_gha_1002_1", day_utc="2026-11-17")
        flaky_partial = _FlakyTransport(base, partial_download=True)
        res_p = run_sync_cycle(self.cfg, flaky_partial, mode="once", engine=engine)
        self.assertEqual(res_p["namespaces"]["recent_2026"]["status"], "ERROR")
        self.assertEqual(sha(self.ns_recent.events_dir / "events.json"), good_sha)
        # Staging dir must be cleaned up on failure
        self.assertEqual(list(self.ns_recent.staging_dir.glob(".stage-*")), [])

    def test_11_invalid_checksum_legacy_malformed_oversized_and_traversal_rejected(self) -> None:
        # 1. Legacy package missing SCOPE_REPORT.json -> IGNORED_LEGACY_INCOMPLETE
        legacy = self.remote_dir / "run_gha_legacy_1"
        legacy.mkdir(parents=True)
        (legacy / "SELECTION.json").write_text("{}", encoding="utf-8")

        # 2. Malformed package with SHA256SUMS.txt present but missing listed file -> REJECTED
        incomplete = _make_synthetic_package(self.remote_dir / "run_gha_incomp_1", run_id="run_gha_incomp_1", day_utc="2026-11-16")
        next((incomplete / "curated/fire_hotspots_context").glob("*.parquet")).unlink()

        # 3. Corrupted checksum on parquet file (same byte size, altered content) -> fails download SHA-256 validation
        corrupt = _make_synthetic_package(self.remote_dir / "run_gha_corrupt_1", run_id="run_gha_corrupt_1", day_utc="2026-11-17")
        pq_file = next((corrupt / "curated/fire_hotspots_context").glob("*.parquet"))
        raw_bytes = bytearray(pq_file.read_bytes())
        raw_bytes[0] ^= 0xFF
        pq_file.write_bytes(bytes(raw_bytes))

        transport = LocalDirectoryTransport(self.remote_dir)
        res = run_sync_cycle(self.cfg, transport, mode="once", engine="auto")
        rej_map = {r["run_id"]: r for r in res["remote_rejected_or_ignored"]}
        self.assertEqual(rej_map["run_gha_legacy_1"]["decision"], "IGNORED_LEGACY_INCOMPLETE")
        self.assertEqual(rej_map["run_gha_incomp_1"]["decision"], "REJECTED")
        self.assertIn("INCOMPLETE_OR_MISMATCHED_REMOTE_INVENTORY", rej_map["run_gha_incomp_1"]["reason"])
        # Corrupt parquet fails at staged validation (SHA-256 mismatch)
        self.assertEqual(res["namespaces"]["recent_2026"]["status"], "ERROR")
        self.assertFalse((self.ns_recent.events_dir / "events.json").exists())

        # 4. Oversized package rejected during metadata preflight BEFORE downloading Parquet
        tiny_cfg = SyncConfig(
            bucket=self.cfg.bucket,
            prefix=self.cfg.prefix,
            namespaces=self.cfg.namespaces,
            limits=SyncLimits(max_bytes_per_package=100),
        )
        good_pkg = _make_synthetic_package(self.remote_dir / "run_gha_big_1", run_id="run_gha_big_1", day_utc="2026-11-18")
        listings = {l.run_id: l for l in transport.list_packages(self.cfg.bucket, self.cfg.prefix, timeout_s=5.0)}
        meta_big = inspect_remote_package_metadata(listings["run_gha_big_1"], transport, tiny_cfg)
        self.assertEqual(meta_big["decision"], "REJECTED")
        self.assertIn("EXCEEDS_MAX_BYTES", meta_big["reason"])

        # 5. Path traversal entry in remote listing rejected immediately
        traversal_listing = RemotePackageListing(
            run_id="run_gha_evil_1",
            remote_prefix="processing/automated/manual/run_gha_evil_1",
            files={"../escape.txt": RemoteFileInfo("../escape.txt", "k", 10)},
        )
        meta_trav = inspect_remote_package_metadata(traversal_listing, transport, self.cfg)
        self.assertEqual(meta_trav["decision"], "REJECTED")
        self.assertIn("UNSAFE_REMOTE_PATH", meta_trav["reason"])

    def test_12_duplicate_revision_conflict_and_date_gap_blocked(self) -> None:
        # Day 16 synced cleanly
        p16 = _make_synthetic_package(self.remote_dir / "run_gha_2001_1", run_id="run_gha_2001_1", day_utc="2026-11-16")
        transport = LocalDirectoryTransport(self.remote_dir)
        r1 = run_sync_cycle(self.cfg, transport, mode="once", engine="auto")
        self.assertEqual(r1["namespaces"]["recent_2026"]["status"], "SYNCED")
        seq1_sha = sha(self.ns_recent.events_dir / "events.json")

        # Duplicate package for day 16 with DIFFERENT content -> conflict blocked!
        _make_synthetic_package(self.remote_dir / "run_gha_2001_2", run_id="run_gha_2001_2", day_utc="2026-11-16", frp_mw=99.0)
        r_conf = run_sync_cycle(self.cfg, transport, mode="once", engine="auto")
        skipped = r_conf["namespaces"]["recent_2026"]["skipped_or_blocked"]
        self.assertTrue(any(x["reason"] == "CONFLICTING_REMOTE_PACKAGES_SAME_DAY" for x in skipped))
        self.assertEqual(sha(self.ns_recent.events_dir / "events.json"), seq1_sha)

        # Remove original day-16 dir leaving only conflicting revision -> UNAPPROVED_SOURCE_REVISION blocked!
        shutil.rmtree(p16)
        r_rev = run_sync_cycle(self.cfg, transport, mode="once", engine="auto")
        self.assertTrue(
            any(x["reason"] == "UNAPPROVED_SOURCE_REVISION" for x in r_rev["namespaces"]["recent_2026"]["skipped_or_blocked"])
        )
        shutil.rmtree(self.remote_dir / "run_gha_2001_2")

        # Date gap: jump from 2026-11-16 directly to 2026-11-18 (missing 2026-11-17) -> blocked by adapter contiguity!
        _make_synthetic_package(self.remote_dir / "run_gha_2003_1", run_id="run_gha_2003_1", day_utc="2026-11-18")
        r_gap = run_sync_cycle(self.cfg, transport, mode="once", engine="auto")
        self.assertEqual(r_gap["namespaces"]["recent_2026"]["status"], "ERROR")
        self.assertIn("Non-contiguous", r_gap["namespaces"]["recent_2026"]["errors"][0]["error"])
        self.assertEqual(sha(self.ns_recent.events_dir / "events.json"), seq1_sha)

    def test_13_crash_recovery_after_adapter_and_after_events_boundaries(self) -> None:
        _make_synthetic_package(self.remote_dir / "run_gha_3001_1", run_id="run_gha_3001_1", day_utc="2026-11-16")
        transport = LocalDirectoryTransport(self.remote_dir)

        # Boundary A: Crash right after hf_adapter publishes seq=1, BEFORE Event Pipeline runs!
        def crash_after_adapter(stage: str, info: dict) -> None:
            if stage == "after_adapter":
                raise RuntimeError("FAULT_INJECTED: crash_after_adapter")

        with self.assertRaisesRegex(RuntimeError, "crash_after_adapter"):
            run_sync_cycle(self.cfg, transport, mode="once", engine="auto", fault_hook=crash_after_adapter)
        self.assertFalse((self.ns_recent.events_dir / "events.json").exists())

        # Restart recovers Event Pipeline + commits sync_state without creating seq=2!
        rec_a = run_sync_cycle(self.cfg, transport, mode="once", engine="auto")
        ns_a = rec_a["namespaces"]["recent_2026"]
        self.assertEqual(ns_a["recovery"]["recovered_events"], 1)
        self.assertTrue(ns_a["recovery"]["recovered_cursor"])
        self.assertEqual(ns_a["active_rolling_events"]["sequence"], 1)
        self.assertEqual(ns_a["processed"], [])  # already recovered -> no duplicate batch!

        # Boundary B: Day 17 crashes right AFTER events.json + checkpoint.json commit, BEFORE sync_state cursor commits!
        _make_synthetic_package(self.remote_dir / "run_gha_3002_1", run_id="run_gha_3002_1", day_utc="2026-11-17")

        def crash_after_events(stage: str, info: dict) -> None:
            if stage == "after_events":
                raise RuntimeError("FAULT_INJECTED: crash_after_events")

        with self.assertRaisesRegex(RuntimeError, "crash_after_events"):
            run_sync_cycle(self.cfg, transport, mode="once", engine="auto", fault_hook=crash_after_events)
        # events.json is already at seq=2, but sync_state still has in_flight
        raw_state = read_json(self.ns_recent.sync_state_dir / "sync_state.json")
        self.assertIsNotNone(raw_state["in_flight"])

        # Restart finalizes cursor without re-running adapter or duplicating sequence=2!
        rec_b = run_sync_cycle(self.cfg, transport, mode="once", engine="auto")
        ns_b = rec_b["namespaces"]["recent_2026"]
        self.assertEqual(ns_b["recovery"]["recovered_events"], 0)
        self.assertTrue(ns_b["recovery"]["recovered_cursor"])
        self.assertEqual(ns_b["active_rolling_events"]["sequence"], 2)
        self.assertEqual(ns_b["processed"], [])
        self.assertIsNone(read_json(self.ns_recent.sync_state_dir / "sync_state.json")["in_flight"])

    def test_14_concurrent_writer_lock_blocks_second_writer(self) -> None:
        self.ns_recent.sync_state_dir.mkdir(parents=True, exist_ok=True)
        holder = sqlite3.connect(self.ns_recent.sync_state_dir / ".sync_writer.sqlite3", isolation_level=None)
        try:
            holder.execute("BEGIN IMMEDIATE")
            transport = LocalDirectoryTransport(self.remote_dir)
            with self.assertRaises(ConcurrentWriterError):
                run_sync_cycle(self.cfg, transport, mode="once", engine="pyarrow")
        finally:
            holder.close()

    def test_15_watch_graceful_shutdown_and_launcher_portability(self) -> None:
        _make_synthetic_package(self.remote_dir / "run_gha_4001_1", run_id="run_gha_4001_1", day_utc="2026-11-16")
        transport = LocalDirectoryTransport(self.remote_dir)
        stop_file = self.lab / "watch.stop"
        cycles_seen: list[dict] = []

        def on_cycle(res: dict) -> None:
            cycles_seen.append(res)
            if len(cycles_seen) >= 2:
                stop_file.write_text("stop", encoding="utf-8")

        history = watch_loop(
            self.cfg, transport, interval_s=0.05, engine="auto", stop_file=stop_file, on_cycle=on_cycle
        )
        self.assertEqual(len(history), 2)
        self.assertEqual(history[0]["namespaces"]["recent_2026"]["status"], "SYNCED")
        self.assertEqual(history[1]["namespaces"]["recent_2026"]["status"], "NOOP_UP_TO_DATE")

        # Verify default configs/cloud_sync.yaml parses cleanly and separates 2024 vs 2026
        default_cfg = load_sync_config(REPO_ROOT / "configs/cloud_sync.yaml", repo_root=REPO_ROOT)
        by_name = {ns.name: ns for ns in default_cfg.namespaces}
        self.assertEqual(by_name["historical_2024"].era5_region, "VN_BBOX")
        self.assertEqual(by_name["recent_2026"].era5_region, "HANOI")
        self.assertFalse(by_name["historical_2024"].matches("2026-11-16", "HANOI"))
        self.assertFalse(by_name["recent_2026"].matches("2024-11-13", "VN_BBOX"))

        # Verify portable PowerShell launcher has zero hardcoded user paths
        ps1_text = (REPO_ROOT / "scripts/launch_cloud_sync.ps1").read_text(encoding="utf-8")
        self.assertNotIn(r"C:\Users\Admin", ps1_text)
        self.assertNotIn("New-Service", ps1_text)
        self.assertNotIn("Register-ScheduledTask", ps1_text)


def _assert_events_canonical_parity(
    test_case: unittest.TestCase,
    actual: list[dict],
    expected: list[dict],
) -> None:
    test_case.assertEqual(len(actual), len(expected))
    for a, e in zip(actual, expected, strict=True):
        test_case.assertEqual(a["event_id"], e["event_id"])
        test_case.assertEqual(a["event_type"], e["event_type"])
        test_case.assertEqual(a["region_id"], e["region_id"])
        test_case.assertEqual(a["start_time_utc"], e["start_time_utc"])
        test_case.assertEqual(a["end_time_utc"], e["end_time_utc"])
        test_case.assertEqual(a["evidence_ids"], e["evidence_ids"])
        test_case.assertEqual(a["severity"], e["severity"])
        test_case.assertEqual(set(a["metrics"].keys()), set(e["metrics"].keys()))
        for k, ev in e["metrics"].items():
            av = a["metrics"][k]
            if isinstance(ev, float):
                test_case.assertAlmostEqual(av, ev, places=10)
            else:
                test_case.assertEqual(av, ev)
        if e.get("weather_context") is None:
            test_case.assertIsNone(a.get("weather_context"))
        else:
            aw = a["weather_context"]
            ew = e["weather_context"]
            test_case.assertEqual(set(aw.keys()), set(ew.keys()))
            for k, ev in ew.items():
                if isinstance(ev, float):
                    test_case.assertAlmostEqual(aw[k], ev, places=10)
                else:
                    test_case.assertEqual(aw[k], ev)


class CloudSyncRealPackagesParityTests(unittest.TestCase):
    """End-to-end offline tests using the 3 real verified HF packages (#9, #10, #11)."""

    @unittest.skipUnless(
        (REAL_PKGS_DIR / "run_gha_46313084282_1").is_dir()
        and (REAL_PKGS_DIR / "run_gha_46315207954_1").is_dir()
        and (REAL_PKGS_DIR / "run_gha_46328102668_1").is_dir(),
        "Real downloaded HF packages not present",
    )
    def test_01_through_09_real_packages_historical_recent_multiday_replay_and_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_str:
            lab = Path(tmp_str) / "real_lab"
            ns_hist = _make_namespace(
                lab, "historical_2024", era5_region="VN_BBOX", min_day="2024-01-01", max_day="2024-12-31", window_days=1
            )
            ns_recent = _make_namespace(
                lab, "recent_2026", era5_region="HANOI", min_day="2026-01-01", max_day="2026-12-31", window_days=2
            )
            cfg = SyncConfig(
                bucket="CourseworkBigData/env-event-lake",
                prefix="processing/automated/manual",
                namespaces=(ns_hist, ns_recent),
                limits=SyncLimits(max_packages_per_cycle=2),
            )
            engine = os.environ.get("CLOUD_SYNC_TEST_ENGINE", "auto")

            # Wave 1: historical #9 (2024-11-13) + recent #10 (2026-11-16)
            visible = {"run_gha_46313084282_1", "run_gha_46315207954_1"}
            transport = LocalDirectoryTransport(REAL_PKGS_DIR, allowed_run_ids=lambda: set(visible))

            # Plan mode must not mutate events
            plan1 = run_sync_cycle(cfg, transport, mode="plan", engine=engine)
            self.assertEqual(len(plan1["namespaces"]["historical_2024"]["actionable"]), 1)
            self.assertEqual(len(plan1["namespaces"]["recent_2026"]["actionable"]), 1)
            self.assertFalse((ns_hist.events_dir / "events.json").exists())
            self.assertFalse((ns_recent.events_dir / "events.json").exists())

            # Cycle 1: 43 historical events + 47 recent events
            c1 = run_sync_cycle(cfg, transport, mode="once", engine=engine)
            hist_events = read_json(ns_hist.events_dir / "events.json")
            self.assertEqual(len(hist_events), 43)
            if c1["engine"] == "spark":
                self.assertEqual(sha(ns_hist.events_dir / "events.json"), CANONICAL_2024_SHA256)
            canonical_hist_path = Path(
                os.environ.get(
                    "CLOUD_SYNC_CANONICAL_2024_EVENTS",
                    r"C:\Users\Admin\environmental-event-bigdata-integration\data\events\events.json",
                )
            )
            if canonical_hist_path.is_file():
                _assert_events_canonical_parity(self, hist_events, read_json(canonical_hist_path))

            rec1_events = read_json(ns_recent.events_dir / "events.json")
            self.assertEqual(len(rec1_events), 47)
            if c1["engine"] == "spark":
                self.assertEqual(sha(ns_recent.events_dir / "events.json"), CANONICAL_2026_DAY1_SHA256)

            # Wave 2: controlled arrival of #11 (2026-11-17) -> rolling seq=2, 100 events, 34 cross-midnight, 295 unique evidence IDs!
            visible.add("run_gha_46328102668_1")
            c2 = run_sync_cycle(cfg, transport, mode="once", engine=engine)
            self.assertEqual(c2["namespaces"]["historical_2024"]["status"], "NOOP_UP_TO_DATE")
            self.assertEqual(c2["namespaces"]["recent_2026"]["status"], "SYNCED")
            self.assertEqual(c2["namespaces"]["recent_2026"]["active_rolling_events"]["sequence"], 2)

            rec2_events = read_json(ns_recent.events_dir / "events.json")
            self.assertEqual(len(rec2_events), 100)
            if c2["engine"] == "spark":
                self.assertEqual(sha(ns_recent.events_dir / "events.json"), CANONICAL_2026_MULTIDAY_SHA256)
            canonical_rec_path = Path(
                os.environ.get(
                    "CLOUD_SYNC_CANONICAL_2026_EVENTS",
                    r"C:\Users\Admin\environmental-event-bigdata-integration\data\operational_recent_2026\events\events.json",
                )
            )
            if canonical_rec_path.is_file():
                _assert_events_canonical_parity(self, rec2_events, read_json(canonical_rec_path))

            cross_midnight = [
                e for e in rec2_events
                if e["start_time_utc"].startswith("2026-11-16") and e["end_time_utc"].startswith("2026-11-17")
            ]
            self.assertEqual(len(cross_midnight), 34)
            all_ev_ids = [eid for e in rec2_events for eid in e["evidence_ids"]]
            self.assertEqual(len(all_ev_ids), 295)
            self.assertEqual(len(set(all_ev_ids)), 295)

            # Scenario 8 & 9: Identical replay & fresh status restart preserve state without creating seq=3
            seq2_sha = sha(ns_recent.events_dir / "events.json")
            c3 = run_sync_cycle(cfg, transport, mode="once", engine=engine)
            self.assertEqual(c3["namespaces"]["recent_2026"]["status"], "NOOP_UP_TO_DATE")
            self.assertEqual(c3["namespaces"]["recent_2026"]["active_rolling_events"]["sequence"], 2)
            self.assertEqual(sha(ns_recent.events_dir / "events.json"), seq2_sha)

            status = collect_status(cfg)
            self.assertEqual(status["namespaces"]["recent_2026"]["active_rolling_events"]["active_window_days"], ["2026-11-16", "2026-11-17"])
            self.assertEqual(status["namespaces"]["recent_2026"]["archived_batch_history"]["published_batch_count"], 2)
            self.assertEqual(status["namespaces"]["historical_2024"]["active_rolling_events"]["event_count"], 43)


if __name__ == "__main__":
    unittest.main()
