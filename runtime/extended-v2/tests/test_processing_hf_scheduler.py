"""Offline verification tests for automatic HF Processing scheduler (TASK 10F.5B).

Covers all 12 scheduler scenarios without network calls, provider APIs, Spark,
or HF cloud writes:
  1. Already-processed days (2026-11-16, 2026-11-17) -> ALREADY_PROCESSED (NOOP)
  2. Missing / status=empty OpenAQ observations -> WAIT_FOR_DATA
  3. Missing or invalid location metadata / units -> BLOCKED
  4. Insufficient baseline lookback or ERA5 weather overlap -> matches real gate
  5. In-scope Raw orphan (target day or 30d lookback) -> BLOCKED
  6. Identical replay -> ALREADY_PROCESSED, no new package
  7. Source digest revision -> BLOCKED by default, never overwrites old package
  8. Scheduled execution & publication disabled by default
  9. Missing write authorization (repo var or write token) -> no cloud write
 10. QC gate failure -> fail-closed before any cloud write
 11. Restart/retry + manifest-first remote planner -> no duplicate, scoped sync
 12. Workflow YAML structure, schedule vs workflow_dispatch inputs, Linux module CLI
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml

from scripts.processing_hf_package import TABLES, build as build_package
from scripts.processing_hf_plan import (
    STATUS_ALREADY,
    STATUS_BLOCKED,
    STATUS_READY,
    STATUS_WAIT,
    plan_local,
    plan_remote,
    resolve_scheduler_runtime,
    sync_scoped_batch_remote,
)
from scripts.processing_hf_publish_gate import check as check_publish_gate


REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class _FakeBucketInfo:
    private: bool


@dataclass(frozen=True)
class _FakeNode:
    path: str
    size: int
    type: str = "file"


def _write_json(path: Path, payload: object) -> bytes:
    raw = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return raw


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class _SyntheticLakeMixin:
    def _init_lake(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name) / "lake"
        self.raw = self.root / "data" / "raw"
        self.raw.mkdir(parents=True)
        self.pkgs = Path(self.tmp.name) / "packages"
        self.pkgs.mkdir(parents=True)

    def _add_manifest(self, raw_rel: str, manifest_rel: str, content: bytes, manifest_fields: dict) -> tuple[Path, Path]:
        raw_path = self.root / raw_rel
        raw_path.parent.mkdir(parents=True, exist_ok=True)
        raw_path.write_bytes(content)
        doc = {
            "schema_version": "manifest-v1",
            "acquisition_mode": "live",
            "retrieved_at_utc": "2026-11-29T11:00:00Z",
            "file": raw_rel,
            "bytes": len(content),
            "sha256": _sha256(content),
            **manifest_fields,
        }
        mf_path = self.root / manifest_rel
        _write_json(mf_path, doc)
        return mf_path, raw_path

    def _add_location(self, sensor_id: int = 13502154, lat: float = 21.0058, lon: float = 105.8419, param: str = "pm25") -> tuple[Path, Path]:
        payload = {
            "results": [
                {
                    "id": 4946813,
                    "coordinates": {"latitude": lat, "longitude": lon},
                    "sensors": [{"id": sensor_id, "parameter": {"name": param}}],
                }
            ]
        }
        content = json.dumps(payload).encode("utf-8")
        return self._add_manifest(
            "data/raw/openaq/locations/loc_hanoi.json",
            "data/raw/openaq/manifests/locations/loc_hanoi.manifest.json",
            content,
            {
                "source": "openaq",
                "source_product": "openaq_v3_locations",
                "region_id": "HANOI",
                "start_utc": None,
                "end_utc": None,
                "status": "success",
                "format": "json",
                "row_count": 1,
            },
        )

    def _add_openaq_day(
        self,
        day_str: str,
        *,
        sensor_id: int = 13502154,
        status: str = "success",
        hours: list[int] | None = None,
        units: str = "µg/m³",
        param: str = "pm25",
        has_flags: bool = False,
    ) -> tuple[Path, Path]:
        d = date.fromisoformat(day_str)
        next_d = d + timedelta(days=1)
        if status == "empty":
            results = []
        else:
            hrs = hours if hours is not None else [0, 1]
            results = [
                {
                    "value": 35.0,
                    "parameter": {"name": param, "units": units},
                    "flagInfo": {"hasFlags": has_flags},
                    "period": {
                        "datetimeFrom": {"utc": f"{day_str}T{h:02d}:00:00Z"},
                        "datetimeTo": {"utc": f"{day_str}T{h:02d}:59:59Z"},
                    },
                }
                for h in hrs
            ]
        content = json.dumps({"results": results}).encode("utf-8")
        raw_rel = f"data/raw/openaq/hours/sensor={sensor_id}/year={d:%Y}/month={d:%m}/day={d:%d}/page=0001.json"
        mf_rel = f"data/raw/openaq/manifests/sensor={sensor_id}/year={d:%Y}/month={d:%m}/day={d:%d}/page=0001.manifest.json"
        return self._add_manifest(
            raw_rel,
            mf_rel,
            content,
            {
                "source": "openaq",
                "source_product": "openaq_v3_hours",
                "region_id": "HANOI",
                "start_utc": f"{day_str}T00:00:00Z",
                "end_utc": f"{next_d.isoformat()}T00:00:00Z",
                "status": status,
                "format": "json",
                "row_count": len(results),
            },
        )

    def _add_firms_day(
        self,
        day_str: str,
        *,
        product: str = "VIIRS_NOAA20_NRT",
        points: list[tuple[float, float]] | None = None,
    ) -> tuple[Path, Path]:
        d = date.fromisoformat(day_str)
        next_d = d + timedelta(days=1)
        pts = points if points is not None else [(21.02, 105.85), (12.50, 108.10)]
        lines = ["latitude,longitude,acq_date,acq_time,frp,confidence"]
        for lat, lon in pts:
            lines.append(f"{lat},{lon},{day_str},0600,12.5,n")
        content = ("\n".join(lines) + "\n").encode("utf-8")
        raw_rel = f"data/raw/nasa_firms/{product}/VN_BBOX/year={d:%Y}/month={d:%m}/day_{d:%d}.csv"
        mf_rel = f"data/raw/nasa_firms/manifests/{product}/VN_BBOX/year={d:%Y}/month={d:%m}/day_{d:%d}.manifest.json"
        return self._add_manifest(
            raw_rel,
            mf_rel,
            content,
            {
                "source": "nasa_firms",
                "source_product": product,
                "region_id": "VN_BBOX",
                "start_utc": f"{day_str}T00:00:00Z",
                "end_utc": f"{next_d.isoformat()}T00:00:00Z",
                "status": "success",
                "format": "csv",
                "row_count": len(pts),
            },
        )

    def _add_era5_day(self, day_str: str, *, region: str = "HANOI", payload: bytes = b"GRIB-FAKE-DATA") -> tuple[Path, Path]:
        d = date.fromisoformat(day_str)
        next_d = d + timedelta(days=1)
        raw_rel = f"data/raw/era5/reanalysis-era5-single-levels/{region}/year={d:%Y}/month={d:%m}/day={d:%d}/live.grib"
        mf_rel = f"data/raw/era5/manifests/reanalysis-era5-single-levels/{region}/year={d:%Y}/month={d:%m}/day={d:%d}/live.manifest.json"
        return self._add_manifest(
            raw_rel,
            mf_rel,
            payload,
            {
                "source": "era5",
                "source_product": "reanalysis-era5-single-levels",
                "region_id": region,
                "start_utc": f"{day_str}T00:00:00Z",
                "end_utc": f"{next_d.isoformat()}T00:00:00Z",
                "status": "success",
                "format": "grib",
                "row_count": 120,
            },
        )

    def _seed_ready_day(self, target_day: str = "2026-11-16", *, region: str = "HANOI", history_days: int = 12) -> None:
        self._add_location()
        target = date.fromisoformat(target_day)
        for offset in range(1, history_days + 1):
            self._add_openaq_day((target - timedelta(days=offset)).isoformat())
        self._add_openaq_day(target_day)
        self._add_firms_day(target_day)
        self._add_era5_day(target_day, region=region)

    def _publish_fake_package(self, run_id: str, day_str: str, region: str, manifest_checksums: dict[str, str]) -> Path:
        run_dir = self.pkgs / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        _write_json(
            run_dir / "SELECTION.json",
            {
                "aq_day": day_str,
                "firms_day": day_str,
                "era5_day": day_str,
                "era5_region": region,
                "manifest_checksums": manifest_checksums,
            },
        )
        _write_json(run_dir / "PROVENANCE.json", {"run_id": run_id})
        _write_json(run_dir / "SCOPE_REPORT.json", {"tables": {}})
        return run_dir


class SchedulerPlannerUnitTests(unittest.TestCase, _SyntheticLakeMixin):
    def setUp(self) -> None:
        self._init_lake()

    def _checksums_for_decision(self, decision: dict) -> dict[str, str]:
        return {
            rel: _sha256((self.root / rel).read_bytes())
            for rel in decision["selected_manifest_paths"]
        }

    def test_01_and_06_ready_then_already_processed_idempotent_replay(self) -> None:
        self._seed_ready_day("2026-11-16")
        plan1 = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan1["overall_status"], STATUS_READY)
        self.assertTrue(plan1["should_run"])
        d1 = plan1["decisions"][0]
        self.assertEqual(d1["status"], STATUS_READY)
        self.assertEqual(d1["aq_valid_rows"], 2)
        self.assertEqual(d1["aq_usable_baseline_rows"], 2)
        self.assertEqual(d1["fire_weather_matched_rows"], 1)

        # Simulate package publication, then re-plan (identical replay -> NOOP)
        self._publish_fake_package("run_gha_100_1", "2026-11-16", "HANOI", self._checksums_for_decision(d1))
        plan2 = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan2["overall_status"], STATUS_ALREADY)
        self.assertFalse(plan2["should_run"])
        self.assertEqual(plan2["decisions"][0]["status"], STATUS_ALREADY)
        self.assertEqual(plan2["decisions"][0]["existing_run_id"], "run_gha_100_1")

    def test_02_empty_openaq_manifest_never_treated_as_valid_observations(self) -> None:
        self._seed_ready_day("2026-11-16")
        self._add_openaq_day("2026-11-20", status="empty")
        self._add_firms_day("2026-11-20")
        self._add_era5_day("2026-11-20", region="HANOI")

        plan = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-20"])
        self.assertEqual(plan["overall_status"], STATUS_WAIT)
        self.assertFalse(plan["should_run"])
        self.assertEqual(plan["decisions"][0]["status"], STATUS_WAIT)
        self.assertIn("OPENAQ_EMPTY_OBSERVATIONS", plan["decisions"][0]["reason_codes"])
        # Freshness distinguishes latest non-empty observation (2026-11-16) vs latest manifest (2026-11-20)
        self.assertEqual(plan["source_freshness"]["openaq"]["latest_observation_utc"], "2026-11-16")
        self.assertEqual(plan["source_freshness"]["openaq"]["latest_manifest_utc"], "2026-11-20")

    def test_03_missing_metadata_and_invalid_units_blocked(self) -> None:
        self._seed_ready_day("2026-11-16")
        # Remove location manifest + raw
        for p in list((self.raw / "openaq").rglob("*loc_hanoi*")):
            p.unlink()
        plan = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertIn("MISSING_OPENAQ_LOCATIONS_MANIFEST", plan["decisions"][0]["reason_codes"])
        self.assertFalse(plan["should_run"])

        # Restore location for wrong sensor -> MISSING_SENSOR_METADATA
        self._add_location(sensor_id=999999)
        plan2 = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan2["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertIn("MISSING_SENSOR_METADATA", plan2["decisions"][0]["reason_codes"])

        # Restore matching sensor, but corrupt target units to ppm -> INVALID_AQ_OBSERVATIONS
        self._add_location(sensor_id=13502154)
        self._add_openaq_day("2026-11-16", units="ppm")
        plan3 = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan3["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertIn("INVALID_AQ_OBSERVATIONS", plan3["decisions"][0]["reason_codes"])

    def test_04_insufficient_baseline_and_weather_coverage_match_real_gates(self) -> None:
        # Only 5 prior days -> < 10 samples -> unusable baseline
        self._seed_ready_day("2026-11-16", history_days=5)
        plan = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertEqual(plan["decisions"][0]["aq_usable_baseline_rows"], 0)
        self.assertIn("INSUFFICIENT_BASELINE_LOOKBACK", plan["decisions"][0]["reason_codes"])

        # Sufficient baseline, but FIRMS outside HANOI half-grid -> matches publish gate hard block
        self._seed_ready_day("2026-11-18", history_days=12)
        self._add_firms_day("2026-11-18", points=[(11.2, 107.8), (13.4, 108.5)])
        plan_wx = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-18"])
        self.assertEqual(plan_wx["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertEqual(plan_wx["decisions"][0]["fire_weather_matched_rows"], 0)
        self.assertIn("INSUFFICIENT_FIRE_WEATHER_COVERAGE", plan_wx["decisions"][0]["reason_codes"])

    def test_05_in_scope_raw_orphan_and_era_isolation_fail_closed(self) -> None:
        self._seed_ready_day("2026-11-16", history_days=12)
        # First verify raw size/checksum tampering fails closed
        target_raw = self.raw / "openaq/hours/sensor=13502154/year=2026/month=11/day=08/page=0001.json"
        target_mf = self.raw / "openaq/manifests/sensor=13502154/year=2026/month=11/day=08/page=0001.manifest.json"
        target_raw.write_text('{"results": []}', encoding="utf-8")
        plan_tampered = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan_tampered["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertTrue(any("RAW_SIZE_MISMATCH" in c or "RAW_SHA256_MISMATCH" in c for c in plan_tampered["decisions"][0]["reason_codes"]))

        # Now remove the manifest so day=08/page=0001.json is a genuine unmanifested Raw orphan
        target_mf.unlink()
        plan_orphan_day = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-08"])
        self.assertEqual(plan_orphan_day["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertIn("ORPHAN_RAW_IN_SCOPE", plan_orphan_day["decisions"][0]["reason_codes"])

        plan_lookback = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan_lookback["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertIn("ORPHAN_RAW_IN_LOOKBACK_SCOPE", plan_lookback["decisions"][0]["reason_codes"])

        # Add a 2024 historical day and prove --min-day 2026-01-01 never mixes 2024 into 2026 rolling
        self._seed_ready_day("2024-11-13", region="HANOI", history_days=12)
        plan_2026 = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", min_day="2026-01-01")
        self.assertTrue(all(d["day_utc"].startswith("2026-") for d in plan_2026["decisions"]))

    def test_07_source_revision_blocked_by_default_never_overwrites(self) -> None:
        self._seed_ready_day("2026-11-16")
        plan1 = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self._publish_fake_package("run_gha_200_1", "2026-11-16", "HANOI", self._checksums_for_decision(plan1["decisions"][0]))

        # Change source ERA5 content -> manifest digest changes
        self._add_era5_day("2026-11-16", region="HANOI", payload=b"GRIB-REVISED-BYTES")
        plan_default = plan_local(self.raw, packages_dir=self.pkgs, era5_region="HANOI", candidate_days=["2026-11-16"])
        self.assertEqual(plan_default["decisions"][0]["status"], STATUS_BLOCKED)
        self.assertIn("SOURCE_REVISION_DETECTED", plan_default["decisions"][0]["reason_codes"])
        self.assertFalse(plan_default["should_run"])

        # Explicit allow_revision=True marks READY with revision advisory (new immutable run ID)
        plan_rev = plan_local(
            self.raw, packages_dir=self.pkgs, era5_region="HANOI",
            candidate_days=["2026-11-16"], allow_revision=True,
        )
        self.assertEqual(plan_rev["decisions"][0]["status"], STATUS_READY)
        self.assertIn("APPROVED_REVISION_OF:run_gha_200_1", plan_rev["decisions"][0]["advisory_warnings"])

    def test_08_and_09_schedule_disabled_by_default_and_write_auth_guards(self) -> None:
        # Scenario 8: schedule disabled by default when repo var unset
        r_disabled = resolve_scheduler_runtime(event_name="schedule")
        self.assertFalse(r_disabled["allowed"])
        self.assertFalse(r_disabled["publish_authorized"])
        self.assertEqual(r_disabled["reason"], "SCHEDULE_DISABLED_BY_DEFAULT")

        # Schedule enabled, but scheduled publish NOT enabled -> safe preview only (zero inputs from schedule!)
        r_preview = resolve_scheduler_runtime(
            event_name="schedule",
            var_schedule_enabled="true",
            var_publish_enabled="true",
            has_write_token=True,
        )
        self.assertTrue(r_preview["allowed"])
        self.assertEqual(r_preview["mode"], "preview")
        self.assertFalse(r_preview["publish_authorized"])
        self.assertEqual(r_preview["era5_region"], "HANOI")
        self.assertEqual(r_preview["min_day"], "2026-01-01")
        self.assertEqual(r_preview["selection_policy"], "forward_only")

        # Scenario 9: schedule enabled + publish vars true, but missing write token -> NO cloud write
        r_no_token = resolve_scheduler_runtime(
            event_name="schedule",
            var_schedule_enabled="true",
            var_schedule_publish_enabled="true",
            var_publish_enabled="true",
            has_write_token=False,
        )
        self.assertTrue(r_no_token["allowed"])
        self.assertFalse(r_no_token["publish_authorized"])

        # All schedule publish guards satisfied -> authorized
        r_sched_pub = resolve_scheduler_runtime(
            event_name="schedule",
            var_schedule_enabled="true",
            var_schedule_publish_enabled="true",
            var_publish_enabled="true",
            var_era5_region="VN_BBOX",
            var_min_day="2026-11-01",
            has_write_token=True,
        )
        self.assertTrue(r_sched_pub["allowed"])
        self.assertTrue(r_sched_pub["publish_authorized"])
        self.assertEqual(r_sched_pub["era5_region"], "VN_BBOX")
        self.assertEqual(r_sched_pub["min_day"], "2026-11-01")

        # workflow_dispatch preview vs publish without repo var or write token
        r_disp_prev = resolve_scheduler_runtime(
            event_name="workflow_dispatch",
            input_mode="preview",
            input_era5_region="VN_BBOX",
            input_min_day="2024-11-01",
            input_selection_policy="oldest_ready",
            var_publish_enabled="true",
            has_write_token=True,
        )
        self.assertTrue(r_disp_prev["allowed"])
        self.assertFalse(r_disp_prev["publish_authorized"])
        self.assertEqual(r_disp_prev["era5_region"], "VN_BBOX")
        self.assertEqual(r_disp_prev["selection_policy"], "oldest_ready")

        r_disp_novar = resolve_scheduler_runtime(
            event_name="workflow_dispatch",
            input_mode="publish",
            var_publish_enabled="false",
            has_write_token=True,
        )
        self.assertFalse(r_disp_novar["publish_authorized"])
        self.assertEqual(r_disp_novar["reason"], "PUBLISH_BLOCKED_MISSING_REPO_VAR")

    def test_10_qc_gate_fail_closed_blocks_publish(self) -> None:
        job = Path(self.tmp.name) / "qc_job"
        pkg = Path(self.tmp.name) / "qc_pkg"
        job.mkdir()
        _write_json(job / "SELECTION.json", {"aq_day": "2026-11-18", "firms_day": "2026-11-18", "era5_day": "2026-11-18"})
        tables = {t: {"rows": 5, "day_utc": "2026-11-18"} for names in TABLES.values() for t in names}
        tables["air_quality_context_hourly"]["weather_matched_rows"] = 5
        tables["fire_hotspots_context"]["weather_matched_rows"] = 0  # Zero fire weather match
        _write_json(job / "SCOPE_REPORT.json", {"tables": tables})
        for tier, names in TABLES.items():
            for t in names:
                d = job / "data" / tier / t
                d.mkdir(parents=True)
                (d / "_SUCCESS").write_bytes(b"")
                (d / "part-000.parquet").write_bytes(b"parquet")
        build_package(job, pkg, "run_gha_qc_fail_1", "abc1234")
        with self.assertRaisesRegex(ValueError, "missing/invalid weather matches"):
            check_publish_gate(pkg)

    def test_11_remote_manifest_first_planning_scoped_sync_and_retry_no_duplicate(self) -> None:
        self._seed_ready_day("2026-11-16", region="HANOI", history_days=12)
        # Add an extra unrelated big GRIB on another day to prove manifest-first planner never downloads it
        self._add_era5_day("2024-11-13", region="VN_BBOX", payload=b"X" * 500_000)

        bucket_files: dict[str, Path] = {}
        for f in self.raw.rglob("*"):
            if f.is_file():
                rel = f.relative_to(self.root).as_posix()
                bucket_files["lake/v1/" + rel] = f
        for f in self.pkgs.rglob("*"):
            if f.is_file():
                rel = f.relative_to(self.pkgs).as_posix()
                bucket_files["processing/automated/manual/" + rel] = f

        downloaded_keys: list[str] = []

        def fake_info(bucket, *, token):
            return _FakeBucketInfo(private=True)

        def fake_list(bucket, *, prefix, recursive, token):
            return [
                _FakeNode(path=k, size=p.stat().st_size)
                for k, p in sorted(bucket_files.items())
                if k.startswith(prefix)
            ]

        def fake_download(bucket, *, files, token, raise_on_missing_files=True):
            for key, dest in files:
                downloaded_keys.append(key)
                shutil.copy2(bucket_files[key], dest)

        # Attempt 1: remote manifest-first planning downloads ZERO GRIB files!
        plan1 = plan_remote(
            token="dummy-read-token",
            get_info=fake_info,
            list_tree=fake_list,
            download=fake_download,
            era5_region="HANOI",
            min_day="2026-01-01",
            candidate_days=["2026-11-16"],
        )
        self.assertEqual(plan1["overall_status"], STATUS_READY)
        self.assertFalse(any(k.endswith(".grib") for k in downloaded_keys))

        # Scoped sync downloads ONLY the single selected batch (never the 500 KB 2024 VN_BBOX GRIB!)
        scoped_dest = Path(self.tmp.name) / "scoped_ws" / "data" / "raw"
        downloaded_keys.clear()
        sync_res = sync_scoped_batch_remote(
            token="dummy-read-token",
            get_info=fake_info,
            list_tree=fake_list,
            download=fake_download,
            aq_date="2026-11-16",
            firms_date="2026-11-16",
            era5_date="2026-11-16",
            era5_region="HANOI",
            dest_raw=scoped_dest,
        )
        self.assertLess(sync_res["bytes_downloaded"], 100_000)
        self.assertFalse(any("2024" in k and k.endswith(".grib") for k in downloaded_keys))

        # Simulate publish completion, then restart/retry -> ALREADY_PROCESSED (0 duplicates!)
        d1 = plan1["decisions"][0]
        pkg_dir = self._publish_fake_package("run_gha_300_1", "2026-11-16", "HANOI", self._checksums_for_decision(d1))
        for f in pkg_dir.rglob("*"):
            if f.is_file():
                bucket_files["processing/automated/manual/" + f.relative_to(self.pkgs).as_posix()] = f

        plan_retry = plan_remote(
            token="dummy-read-token",
            get_info=fake_info,
            list_tree=fake_list,
            download=fake_download,
            era5_region="HANOI",
            min_day="2026-01-01",
            candidate_days=["2026-11-16"],
        )
        self.assertEqual(plan_retry["overall_status"], STATUS_ALREADY)
        self.assertFalse(plan_retry["should_run"])
        self.assertEqual(plan_retry["decisions"][0]["existing_run_id"], "run_gha_300_1")


class WorkflowYamlAndCliTests(unittest.TestCase):
    def test_12_workflows_yaml_guards_and_module_invocation(self) -> None:
        manual_path = REPO_ROOT / ".github/workflows/processing-hf-manual.yml"
        sched_path = REPO_ROOT / ".github/workflows/processing-hf-scheduled.yml"
        manual = yaml.load(manual_path.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
        sched = yaml.load(sched_path.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)

        # Manual workflow remains backward compatible and reusable via workflow_call
        self.assertIn("workflow_dispatch", manual["on"])
        self.assertIn("workflow_call", manual["on"])
        self.assertEqual(
            set(manual["on"]["workflow_dispatch"]["inputs"].keys()),
            {"aq_day", "firms_day", "era5_day", "era5_region", "publish"},
        )
        self.assertEqual(manual["concurrency"]["group"], "processing-hf-manual-single-publisher")
        self.assertEqual(manual["concurrency"]["cancel-in-progress"], "false")

        manual_text = manual_path.read_text(encoding="utf-8")
        self.assertIn("python -m scripts.processing_hf_publish_gate --package data/processing_package", manual_text)
        self.assertIn("PROCESSING_HF_PUBLISH_ENABLED", manual_text)
        self.assertIn("--ignore-existing", manual_text)
        self.assertIn("cmp data/processing_package/SHA256SUMS.txt data/readback/SHA256SUMS.txt", manual_text)
        # Gate must appear before publish step
        self.assertLess(
            manual_text.index("python -m scripts.processing_hf_publish_gate"),
            manual_text.index("hf buckets sync data/processing_package"),
        )

        # Scheduled workflow reuses manual workflow without duplicating 6 Spark jobs
        self.assertIn("schedule", sched["on"])
        self.assertIn("workflow_dispatch", sched["on"])
        self.assertEqual(sched["concurrency"]["group"], "processing-hf-manual-single-publisher")
        self.assertEqual(sched["concurrency"]["cancel-in-progress"], "false")
        self.assertEqual(sched["jobs"]["execute"]["uses"], "./.github/workflows/processing-hf-manual.yml")
        self.assertEqual(sched["jobs"]["execute"]["with"]["download_mode"], "scoped")
        self.assertIn("vars.PROCESSING_HF_SCHEDULE_ENABLED == 'true'", sched["jobs"]["plan"]["if"])

        sched_text = sched_path.read_text(encoding="utf-8")
        self.assertNotIn("src.processing.openaq", sched_text)
        # Planner step must never receive raw HF_WRITE_TOKEN value
        plan_steps = sched["jobs"]["plan"]["steps"]
        plan_step = next(s for s in plan_steps if s.get("id") == "plan")
        self.assertNotIn("HF_WRITE_TOKEN", plan_step.get("env", {}))

        # CLI module invocation works cleanly with PYTHONPATH unset
        clean_env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        clean_env["SCHED_EVENT_NAME"] = "schedule"
        proc = subprocess.run(
            [sys.executable, "-m", "scripts.processing_hf_plan", "--resolve-workflow-env"],
            cwd=REPO_ROOT,
            env=clean_env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn('"allowed": false', proc.stdout)
        self.assertIn('"publish_authorized": false', proc.stdout)


class RealDownloadedSnapshotTests(unittest.TestCase):
    """Run against the real local HF snapshot + workflow #9/#10/#11 packages when present."""

    REAL_RAW = Path(
        r"C:\Users\Admin\environmental-event-bigdata-integration\data\cloud_validation\hf_raw_post_restore\data\raw"
    )
    REAL_PKGS = Path(
        r"C:\Users\Admin\environmental-event-bigdata-integration\data\cloud_validation\remote_published"
    )

    @unittest.skipUnless(REAL_RAW.is_dir() and REAL_PKGS.is_dir(), "Real local HF validation snapshot not present")
    def test_real_snapshot_2026_and_2024_decisions(self) -> None:
        plan_2026 = plan_local(
            self.REAL_RAW,
            packages_dir=self.REAL_PKGS,
            era5_region="HANOI",
            min_day="2026-01-01",
            selection_policy="forward_only",
        )
        by_day = {d["day_utc"]: d for d in plan_2026["decisions"]}

        # 1. 2026-11-16 and 2026-11-17 already published -> NOOP
        self.assertEqual(by_day["2026-11-16"]["status"], STATUS_ALREADY)
        self.assertEqual(by_day["2026-11-16"]["existing_run_id"], "run_gha_46315207954_1")
        self.assertEqual(by_day["2026-11-17"]["status"], STATUS_ALREADY)
        self.assertEqual(by_day["2026-11-17"]["existing_run_id"], "run_gha_46328102668_1")

        # 2. Missing/empty OpenAQ observations on 2026-11-20..27 -> WAIT_FOR_DATA
        for empty_day in ("2026-11-20", "2026-11-21", "2026-11-22", "2026-11-27"):
            self.assertEqual(by_day[empty_day]["status"], STATUS_WAIT)
            self.assertIn("OPENAQ_EMPTY_OBSERVATIONS", by_day[empty_day]["reason_codes"])

        # 4. 2026-10-25 insufficient baseline; 2026-11-18..19 zero fire weather overlap
        self.assertEqual(by_day["2026-10-25"]["status"], STATUS_BLOCKED)
        self.assertIn("INSUFFICIENT_BASELINE_LOOKBACK", by_day["2026-10-25"]["reason_codes"])
        self.assertEqual(by_day["2026-11-18"]["status"], STATUS_BLOCKED)
        self.assertIn("INSUFFICIENT_FIRE_WEATHER_COVERAGE", by_day["2026-11-18"]["reason_codes"])
        self.assertEqual(by_day["2026-11-19"]["status"], STATUS_BLOCKED)
        self.assertIn("INSUFFICIENT_FIRE_WEATHER_COVERAGE", by_day["2026-11-19"]["reason_codes"])

        # 5. 2026-11-08 direct Raw orphan -> BLOCKED
        self.assertEqual(by_day["2026-11-08"]["status"], STATUS_BLOCKED)
        self.assertIn("ORPHAN_RAW_IN_SCOPE", by_day["2026-11-08"]["reason_codes"])

        # Forward-only rolling mode does NOT jump backward to 2026-11-02 or mix 2024
        self.assertFalse(plan_2026["should_run"])
        self.assertTrue(all(k.startswith("2026-") for k in by_day))
        self.assertEqual(plan_2026["source_freshness"]["openaq"]["latest_observation_utc"], "2026-11-19")
        self.assertEqual(plan_2026["source_freshness"]["openaq"]["latest_manifest_utc"], "2026-11-27")

        # Historical 2024 VN_BBOX: 2024-11-13 already processed (#9), 2024-11-14 READY
        plan_2024 = plan_local(
            self.REAL_RAW,
            packages_dir=self.REAL_PKGS,
            era5_region="VN_BBOX",
            min_day="2024-11-01",
            max_day="2024-11-30",
            selection_policy="forward_only",
        )
        by_2024 = {d["day_utc"]: d for d in plan_2024["decisions"]}
        self.assertEqual(by_2024["2024-11-13"]["status"], STATUS_ALREADY)
        self.assertEqual(by_2024["2024-11-13"]["existing_run_id"], "run_gha_46313084282_1")
        self.assertEqual(by_2024["2024-11-14"]["status"], STATUS_READY)
        self.assertTrue(plan_2024["should_run"])
        self.assertEqual(plan_2024["selected_batch"]["day_utc"], "2024-11-14")


if __name__ == "__main__":
    unittest.main()
