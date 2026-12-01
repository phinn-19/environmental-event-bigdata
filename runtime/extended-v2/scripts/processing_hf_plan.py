"""Automatic bounded target-day planner for HF Raw -> Spark Processing.

Read-only planner that inspects verified HF Raw manifests (locally or via
manifest-first remote listing) and existing published Processing packages,
returning explicit per-day decisions:

  READY | WAIT_FOR_DATA | ALREADY_PROCESSED | BLOCKED

Design invariants:
- Never writes to Hugging Face or calls provider APIs (OpenAQ, FIRMS, CDS).
- Never treats status="empty" manifests as valid observations.
- Fails closed on in-scope Raw orphans, checksum/size mismatches, missing
  location metadata, invalid units/parameters, zero weather overlap, or
  unapproved source digest revisions.
- Never mixes historical 2024 data into a 2026 rolling window (enforces
  explicit min/max day bounds and contiguous era boundaries).
- Supports bounded scoped Raw download (manifest-selected files only) so
  scheduled runs do not sync the entire historical Raw archive every tick.
"""
from __future__ import annotations

import argparse
import csv
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import sys
import tempfile
from typing import Any, Callable

from scripts.processing_hf_select_batch import (
    FORMATS,
    SOURCE_PRODUCTS,
    canonical_nonoverlapping,
    day as parse_day,
    digest as sha256_file,
    interval,
    overlaps,
    utc as parse_utc,
)

DEFAULT_BUCKET = "CourseworkBigData/env-event-lake"
DEFAULT_RAW_PREFIX = "lake/v1/data/raw"
DEFAULT_PACKAGES_PREFIX = "processing/automated/manual"
DEFAULT_MAX_RAW_MIB = 256
DEFAULT_MAX_DAYS = 1
DEFAULT_MIN_USABLE_BASELINE_ROWS = 1
BASELINE_LOOKBACK_DAYS = 30
BASELINE_MIN_VALID_SAMPLES = 10
MAX_LISTED_OBJECTS = 5000
MAX_MANIFEST_BYTES = 16384

# Canonical ERA5 regular 0.25-degree grid extents from configs/project.yaml
# plus exact half-cell spatial coverage (+-0.125 deg) matching
# src/processing/fire_hotspots_context.py and air_quality_context_hourly.py.
ERA5_REGION_HALF_GRID_BOUNDS: dict[str, tuple[float, float, float, float]] = {
    # (south, north, west, east)
    "HANOI": (20.75 - 0.125, 21.25 + 0.125, 105.5 - 0.125, 106.0 + 0.125),
    "VN_BBOX": (8.0 - 0.125, 24.0 + 0.125, 102.0 - 0.125, 110.0 + 0.125),
}

STATUS_READY = "READY"
STATUS_WAIT = "WAIT_FOR_DATA"
STATUS_ALREADY = "ALREADY_PROCESSED"
STATUS_BLOCKED = "BLOCKED"

SENSOR_RE = re.compile(r"(?:^|/)sensor=(\d+)(?:/|$)")
YMD_RE = re.compile(r"/year=(\d{4})/month=(\d{2})/day=(\d{2})/")
YM_RE = re.compile(r"/year=(\d{4})/month=(\d{2})/")


@dataclass(frozen=True)
class DayDecision:
    day_utc: str
    era5_region: str
    status: str
    reason_codes: list[str]
    should_run: bool
    input_digest: str | None
    existing_run_id: str | None
    firms_product: str | None
    aq_valid_rows: int
    aq_usable_baseline_rows: int
    aq_weather_matched_rows: int
    firms_target_rows: int
    fire_weather_matched_rows: int
    era5_manifest_count: int
    estimated_download_bytes: int
    advisory_warnings: list[str]
    selected_manifest_paths: list[str]
    selected_raw_paths: list[str]


def _prefix_ok(prefix: str) -> bool:
    clean = prefix.strip("/")
    return (
        bool(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", clean))
        and all(part not in ("", ".", "..") for part in clean.split("/"))
    )


def _in_era5_region(lat: float, lon: float, region: str) -> bool:
    south, north, west, east = ERA5_REGION_HALF_GRID_BOUNDS[region]
    eps = 1e-8
    return (south - eps) <= lat <= (north + eps) and (west - eps) <= lon <= (east + eps)


def _canonical_input_digest(manifest_checksums: dict[str, str]) -> str:
    payload = json.dumps(manifest_checksums, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _parse_iso_day(text: str) -> date:
    parsed = date.fromisoformat(text)
    if parsed.isoformat() != text:
        raise ValueError(f"Invalid UTC day: {text}")
    return parsed


def _manifest_days_covered(m: dict[str, Any]) -> list[str]:
    start_s, end_s = m.get("start_utc"), m.get("end_utc")
    if not start_s or not end_s:
        return []
    left, right = interval(m)
    cur = datetime(left.year, left.month, left.day, tzinfo=timezone.utc)
    days: list[str] = []
    while cur < right:
        days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return days


def _validate_manifest_basic(mf_rel: str, m: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if not isinstance(m, dict):
        return [f"INVALID_MANIFEST_JSON:{mf_rel}"]
    src = m.get("source")
    product = m.get("source_product")
    if src not in SOURCE_PRODUCTS or product not in SOURCE_PRODUCTS[src]:
        errors.append(f"UNSUPPORTED_SOURCE_PRODUCT:{mf_rel}")
        return errors
    if m.get("schema_version") != "manifest-v1":
        errors.append(f"UNSUPPORTED_SCHEMA:{mf_rel}")
    if m.get("status") not in ("success", "empty"):
        errors.append(f"INVALID_STATUS:{mf_rel}")
    if m.get("format") != FORMATS[src]:
        errors.append(f"INVALID_FORMAT:{mf_rel}")
    raw_rel = m.get("file")
    if not isinstance(raw_rel, str) or "\\" in raw_rel:
        errors.append(f"UNSAFE_RAW_PATH:{mf_rel}")
    else:
        rel = PurePosixPath(raw_rel)
        if rel.is_absolute() or ".." in rel.parts or "." in rel.parts or rel.parts[:3] != ("data", "raw", src):
            errors.append(f"UNSAFE_RAW_PATH:{mf_rel}")
    size = m.get("bytes")
    rows = m.get("row_count")
    sha = m.get("sha256")
    if type(size) is not int or size < 0:
        errors.append(f"INVALID_BYTES:{mf_rel}")
    if type(rows) is not int or rows < 0:
        errors.append(f"INVALID_ROW_COUNT:{mf_rel}")
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", sha):
        errors.append(f"INVALID_SHA256_FIELD:{mf_rel}")
    if m.get("status") == "empty" and rows != 0:
        errors.append(f"EMPTY_STATUS_NONZERO_ROWS:{mf_rel}")
    return errors


def _extract_location_metadata(
    location_records: list[dict[str, Any]],
) -> tuple[dict[tuple[str, str], tuple[str, float, float]], list[str]]:
    """Parse OpenAQ location JSONs matching src/processing/openaq_manifest.py."""
    lookup: dict[tuple[str, str], tuple[str, float, float]] = {}
    errors: list[str] = []
    for rec in location_records:
        raw_path: Path = rec["raw_path"]
        try:
            payload = json.loads(raw_path.read_text(encoding="utf-8-sig"))
        except Exception:
            errors.append(f"INVALID_LOCATION_JSON:{rec['raw_rel']}")
            continue
        results = payload.get("results") if isinstance(payload, dict) else None
        if not isinstance(results, list):
            errors.append(f"INVALID_LOCATION_RESULTS:{rec['raw_rel']}")
            continue
        for loc in results:
            if not isinstance(loc, dict):
                continue
            loc_id = loc.get("id")
            coords = loc.get("coordinates") or {}
            lat = coords.get("latitude")
            lon = coords.get("longitude")
            for sensor in loc.get("sensors") or []:
                if not isinstance(sensor, dict):
                    continue
                sid = sensor.get("id")
                param = (sensor.get("parameter") or {}).get("name")
                if loc_id is None or sid is None or not param:
                    continue
                key = (str(sid), str(param))
                valid_coords = (
                    isinstance(lat, (int, float))
                    and isinstance(lon, (int, float))
                    and not isinstance(lat, bool)
                    and not isinstance(lon, bool)
                    and math.isfinite(lat)
                    and math.isfinite(lon)
                    and -90.0 <= float(lat) <= 90.0
                    and -180.0 <= float(lon) <= 180.0
                )
                if not valid_coords:
                    errors.append(f"INVALID_LOCATION_COORDS:{sid}:{param}")
                    continue
                row = (str(loc_id), float(lat), float(lon))
                if key in lookup and lookup[key] != row:
                    errors.append(f"CONFLICTING_SENSOR_METADATA:{sid}:{param}")
                    continue
                lookup[key] = row
    return lookup, sorted(set(errors))


def _load_openaq_hour_observations(
    hour_records: list[dict[str, Any]],
    sensor_meta: dict[tuple[str, str], tuple[str, float, float]],
) -> tuple[list[dict[str, Any]], list[str]]:
    """Parse OpenAQ hourly observations using exact src/processing/openaq.py rules."""
    obs: list[dict[str, Any]] = []
    missing_meta_keys: set[tuple[str, str]] = set()
    seen_exact: set[tuple[Any, ...]] = set()
    for rec in hour_records:
        m = rec["manifest"]
        if m.get("status") != "success":
            continue
        match = SENSOR_RE.search(rec["raw_rel"])
        if match is None:
            continue
        sensor_id = match.group(1)
        payload = json.loads(rec["raw_path"].read_text(encoding="utf-8-sig"))
        results = payload.get("results") if isinstance(payload, dict) else None
        if not isinstance(results, list):
            continue
        for item in results:
            if not isinstance(item, dict):
                continue
            param_obj = item.get("parameter") or {}
            param = param_obj.get("name")
            units = param_obj.get("units")
            period = item.get("period") or {}
            t0_s = (period.get("datetimeFrom") or {}).get("utc")
            t1_s = (period.get("datetimeTo") or {}).get("utc")
            if not (t0_s and t1_s and param in ("pm25", "pm10") and units == "µg/m³"):
                continue
            try:
                t0 = parse_utc(t0_s)
                t1 = parse_utc(t1_s)
            except ValueError:
                continue
            if t1 <= t0:
                continue
            meta = sensor_meta.get((sensor_id, str(param)))
            if meta is None:
                missing_meta_keys.add((sensor_id, str(param)))
                continue
            loc_id, lat, lon = meta
            val = item.get("value")
            has_flags = (item.get("flagInfo") or {}).get("hasFlags")
            val_float = float(val) if isinstance(val, (int, float)) and not isinstance(val, bool) else None
            dedup_key = (sensor_id, loc_id, t0, t1, lat, lon, str(param), val_float, has_flags)
            if dedup_key in seen_exact:
                continue
            seen_exact.add(dedup_key)
            eligible_baseline = (
                val_float is not None
                and math.isfinite(val_float)
                and val_float >= 0.0
                and has_flags is False
            )
            obs.append(
                {
                    "sensor_id": sensor_id,
                    "location_id": loc_id,
                    "parameter": str(param),
                    "timestamp_utc": t0,
                    "day_utc": t0.strftime("%Y-%m-%d"),
                    "hour_utc": t0.hour,
                    "latitude": lat,
                    "longitude": lon,
                    "eligible_baseline": eligible_baseline,
                }
            )
    return obs, sorted(f"{sid}:{param}" for sid, param in missing_meta_keys)


def _count_firms_for_day(
    firms_records: list[dict[str, Any]], target_day: str, era5_region: str
) -> tuple[int, int]:
    """Count valid target-day FIRMS rows and ERA5 half-grid spatial matches."""
    target_rows = 0
    weather_matched = 0
    for rec in firms_records:
        if rec["manifest"].get("status") != "success":
            continue
        with rec["raw_path"].open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                acq_date = (row.get("acq_date") or "").strip()
                if acq_date != target_day:
                    continue
                try:
                    lat = float(row["latitude"])
                    lon = float(row["longitude"])
                except (KeyError, TypeError, ValueError):
                    continue
                if not (math.isfinite(lat) and math.isfinite(lon) and -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
                    continue
                target_rows += 1
                if _in_era5_region(lat, lon, era5_region):
                    weather_matched += 1
    return target_rows, weather_matched


def _classify_orphans_for_day(
    orphan_rel_paths: list[str], target_day_dt: date, era5_region: str
) -> tuple[list[str], list[str]]:
    """Return (direct_in_scope_orphans, lookback_in_scope_orphans)."""
    direct: list[str] = []
    lookback: list[str] = []
    target_str = target_day_dt.isoformat()
    lookback_start = target_day_dt - timedelta(days=BASELINE_LOOKBACK_DAYS)
    target_ym = (f"{target_day_dt:%Y}", f"{target_day_dt:%m}")

    for rel in sorted(orphan_rel_paths):
        if rel.startswith("data/raw/openaq/locations/"):
            direct.append(rel)
            continue
        if rel.startswith("data/raw/openaq/hours/"):
            m = YMD_RE.search(rel)
            if m is None:
                direct.append(rel)
                continue
            fday = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            if fday == target_day_dt:
                direct.append(rel)
            elif lookback_start <= fday < target_day_dt:
                lookback.append(rel)
            continue
        if rel.startswith("data/raw/nasa_firms/"):
            m_day = YMD_RE.search(rel)
            if m_day is not None:
                fday = date(int(m_day.group(1)), int(m_day.group(2)), int(m_day.group(3)))
                if fday == target_day_dt:
                    direct.append(rel)
                continue
            m_ym = YM_RE.search(rel)
            if m_ym is None or (m_ym.group(1), m_ym.group(2)) == target_ym:
                direct.append(rel)
            continue
        if rel.startswith("data/raw/era5/"):
            if f"/{era5_region}/" not in rel:
                continue
            m_day = YMD_RE.search(rel)
            if m_day is None:
                direct.append(rel)
                continue
            fday = date(int(m_day.group(1)), int(m_day.group(2)), int(m_day.group(3)))
            if fday == target_day_dt:
                direct.append(rel)
            continue
    return direct, lookback


def load_published_packages_local(packages_dir: Path | None) -> list[dict[str, Any]]:
    """Load verified published package metadata from local directory."""
    if packages_dir is None or not packages_dir.is_dir():
        return []
    packages: list[dict[str, Any]] = []
    for run_dir in sorted(p for p in packages_dir.iterdir() if p.is_dir()):
        sel_file = run_dir / "SELECTION.json"
        if not sel_file.is_file():
            continue
        sel = json.loads(sel_file.read_text(encoding="utf-8"))
        prov_file = run_dir / "PROVENANCE.json"
        prov = json.loads(prov_file.read_text(encoding="utf-8")) if prov_file.is_file() else {}
        scope_file = run_dir / "SCOPE_REPORT.json"
        scope = json.loads(scope_file.read_text(encoding="utf-8")) if scope_file.is_file() else {}
        checksums = sel.get("manifest_checksums")
        if not isinstance(checksums, dict):
            continue
        run_id = prov.get("run_id") or run_dir.name
        packages.append(
            {
                "run_id": str(run_id),
                "aq_day": sel.get("aq_day"),
                "firms_day": sel.get("firms_day"),
                "era5_day": sel.get("era5_day"),
                "era5_region": sel.get("era5_region"),
                "manifest_checksums": dict(checksums),
                "input_digest": _canonical_input_digest(checksums),
                "has_scope_report": bool(scope),
            }
        )
    return packages


def _source_freshness_summary(manifest_entries: list[dict[str, Any]]) -> dict[str, dict[str, str | None]]:
    """Compute latest non-empty observation, latest manifest, and latest ingestion per source."""
    summary: dict[str, dict[str, str | None]] = {}
    for src in ("openaq", "nasa_firms", "era5"):
        nonempty_days: list[str] = []
        all_days: list[str] = []
        ingested: list[str] = []
        for entry in manifest_entries:
            m = entry["manifest"]
            if m.get("source") != src:
                continue
            if src == "openaq" and m.get("source_product") != "openaq_v3_hours":
                continue
            ret = m.get("retrieved_at_utc")
            if isinstance(ret, str) and ret:
                ingested.append(ret)
            try:
                covered = _manifest_days_covered(m)
            except Exception:
                covered = []
            all_days.extend(covered)
            if m.get("status") == "success" and isinstance(m.get("row_count"), int) and m["row_count"] > 0:
                nonempty_days.extend(covered)
        summary[src] = {
            "latest_observation_utc": max(nonempty_days) if nonempty_days else None,
            "latest_manifest_utc": max(all_days) if all_days else None,
            "latest_ingestion_utc": max(ingested) if ingested else None,
        }
    return summary


def plan_local(
    raw_dir: Path,
    *,
    packages_dir: Path | None = None,
    published_packages: list[dict[str, Any]] | None = None,
    era5_region: str = "HANOI",
    min_day: str | None = None,
    max_day: str | None = None,
    candidate_days: list[str] | None = None,
    max_days: int = DEFAULT_MAX_DAYS,
    max_raw_mib: int = DEFAULT_MAX_RAW_MIB,
    min_usable_baseline_rows: int = DEFAULT_MIN_USABLE_BASELINE_ROWS,
    allow_revision: bool = False,
    selection_policy: str = "forward_only",
    verify_raw_hashes: bool = True,
    raw_size_overrides: dict[str, int] | None = None,
    extra_orphan_paths: list[str] | None = None,
) -> dict[str, Any]:
    """Evaluate candidate UTC days offline from a local data/raw snapshot."""
    raw_dir = raw_dir.resolve()
    if not raw_dir.is_dir() or raw_dir.name != "raw" or raw_dir.parent.name != "data":
        raise ValueError("raw_dir must be a data/raw directory")
    if era5_region not in ERA5_REGION_HALF_GRID_BOUNDS:
        raise ValueError(f"Unsupported era5_region: {era5_region}")
    if not (1 <= max_days <= 3):
        raise ValueError("max_days must be in 1..3")
    if not (1 <= max_raw_mib <= 512):
        raise ValueError("max_raw_mib must be in 1..512")
    if min_usable_baseline_rows < 0:
        raise ValueError("min_usable_baseline_rows must be >= 0")
    if selection_policy not in ("forward_only", "oldest_ready", "newest_ready"):
        raise ValueError("selection_policy must be forward_only, oldest_ready, or newest_ready")

    min_d = _parse_iso_day(min_day) if min_day else None
    max_d = _parse_iso_day(max_day) if max_day else None
    if min_d and max_d and min_d > max_d:
        raise ValueError("min_day must be <= max_day")

    root = raw_dir.parents[1]
    manifest_files = sorted(raw_dir.rglob("*.manifest.json"))
    raw_files_present = {
        p.relative_to(root).as_posix()
        for p in raw_dir.rglob("*")
        if p.is_file() and not p.name.endswith(".manifest.json")
    }

    manifest_entries: list[dict[str, Any]] = []
    referenced_raw: set[str] = set()
    manifest_parse_errors: list[str] = []

    for mf in manifest_files:
        mf_rel = mf.relative_to(root).as_posix()
        if mf.is_symlink() or not mf.resolve().is_relative_to(raw_dir):
            manifest_parse_errors.append(f"UNSAFE_MANIFEST_SYMLINK:{mf_rel}")
            continue
        try:
            m = json.loads(mf.read_text(encoding="utf-8"))
        except Exception:
            manifest_parse_errors.append(f"UNREADABLE_MANIFEST:{mf_rel}")
            continue
        basic_errors = _validate_manifest_basic(mf_rel, m)
        raw_rel = m.get("file") if isinstance(m, dict) else None
        if isinstance(raw_rel, str):
            referenced_raw.add(raw_rel)
        raw_path = (root / Path(*PurePosixPath(raw_rel).parts)) if isinstance(raw_rel, str) and not basic_errors else None
        manifest_entries.append(
            {
                "mf_path": mf,
                "mf_rel": mf_rel,
                "mf_sha256": sha256_file(mf),
                "mf_bytes": mf.stat().st_size,
                "raw_rel": raw_rel,
                "raw_path": raw_path,
                "manifest": m,
                "basic_errors": basic_errors,
            }
        )

    orphan_raw = sorted((raw_files_present - referenced_raw) | set(extra_orphan_paths or []))
    packages = (
        list(published_packages)
        if published_packages is not None
        else load_published_packages_local(packages_dir)
    )
    packages_by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for pkg in packages:
        if pkg.get("aq_day") and pkg.get("aq_day") == pkg.get("firms_day") == pkg.get("era5_day"):
            packages_by_key.setdefault((str(pkg["aq_day"]), str(pkg.get("era5_region"))), []).append(pkg)

    freshness = _source_freshness_summary(manifest_entries)

    # Determine candidate days inside [min_day, max_day] without mixing eras.
    if candidate_days is not None:
        days_to_eval = sorted({_parse_iso_day(d).isoformat() for d in candidate_days})
    else:
        discovered: set[str] = set()
        for entry in manifest_entries:
            m = entry["manifest"]
            if entry["basic_errors"]:
                continue
            if m.get("source") == "openaq" and m.get("source_product") == "openaq_v3_locations":
                continue
            try:
                discovered.update(_manifest_days_covered(m))
            except Exception:
                continue
        for rel in orphan_raw:
            match = YMD_RE.search(rel)
            if match:
                discovered.add(f"{match.group(1)}-{match.group(2)}-{match.group(3)}")
        filtered = []
        for d_str in sorted(discovered):
            d_obj = _parse_iso_day(d_str)
            if min_d and d_obj < min_d:
                continue
            if max_d and d_obj > max_d:
                continue
            filtered.append(d_str)
        days_to_eval = filtered

    max_raw_bytes = max_raw_mib * 1024 * 1024
    decisions: list[DayDecision] = []
    raw_sha256_cache: dict[Path, str] = {}

    def _cached_sha256(path: Path) -> str:
        cached = raw_sha256_cache.get(path)
        if cached is None:
            cached = sha256_file(path)
            raw_sha256_cache[path] = cached
        return cached

    for d_str in days_to_eval:
        d_dt = parse_day(d_str)
        d_date = d_dt.date()
        reasons: list[str] = []
        advisories: list[str] = []

        # Collect in-scope manifest candidates matching processing_hf_select_batch.py
        aq_locations: list[dict[str, Any]] = []
        aq_hours_window: list[dict[str, Any]] = []
        aq_hours_target: list[dict[str, Any]] = []
        firms_sp: list[dict[str, Any]] = []
        firms_nrt: list[dict[str, Any]] = []
        era5_day_entries: list[dict[str, Any]] = []
        scope_errors: list[str] = list(manifest_parse_errors)

        for entry in manifest_entries:
            m = entry["manifest"]
            src = m.get("source")
            prod = m.get("source_product")
            in_scope = False
            bucket_name = None

            if src == "openaq" and prod == "openaq_v3_locations":
                in_scope = True
                bucket_name = "aq_locations"
            elif src == "openaq" and prod == "openaq_v3_hours":
                if not entry["basic_errors"] and overlaps(m, d_dt - timedelta(days=BASELINE_LOOKBACK_DAYS), d_dt + timedelta(days=1)):
                    in_scope = True
                    bucket_name = "aq_hours"
            elif src == "nasa_firms" and m.get("region_id") == "VN_BBOX":
                if not entry["basic_errors"] and overlaps(m, d_dt, d_dt + timedelta(days=1)):
                    in_scope = True
                    bucket_name = "firms_sp" if prod == "VIIRS_NOAA20_SP" else "firms_nrt"
            elif src == "era5" and m.get("region_id") == era5_region:
                if not entry["basic_errors"] and overlaps(m, d_dt, d_dt + timedelta(days=1)):
                    if interval(m)[1] - interval(m)[0] > timedelta(days=1):
                        scope_errors.append(f"UNSUPPORTED_MONTHLY_ERA5:{entry['mf_rel']}")
                        continue
                    in_scope = True
                    bucket_name = "era5"

            if not in_scope:
                continue
            if entry["basic_errors"]:
                scope_errors.extend(entry["basic_errors"])
                continue

            raw_path: Path | None = entry["raw_path"]
            raw_rel = entry["raw_rel"]
            # Verify raw file existence/size/hash when materialized locally (or size override in manifest-first remote mode)
            if raw_path is not None and raw_path.exists():
                resolved = raw_path.resolve()
                if not resolved.is_relative_to(raw_dir) or raw_path.is_symlink() or not resolved.is_file():
                    scope_errors.append(f"UNSAFE_RAW_FILE:{raw_rel}")
                    continue
                if resolved.stat().st_size != m["bytes"]:
                    scope_errors.append(f"RAW_SIZE_MISMATCH:{raw_rel}")
                    continue
                if verify_raw_hashes and _cached_sha256(resolved).lower() != m["sha256"].lower():
                    scope_errors.append(f"RAW_SHA256_MISMATCH:{raw_rel}")
                    continue
            elif raw_size_overrides is not None and raw_rel in raw_size_overrides:
                if raw_size_overrides[raw_rel] != m["bytes"]:
                    scope_errors.append(f"REMOTE_SIZE_MISMATCH:{raw_rel}")
                    continue
            else:
                scope_errors.append(f"MISSING_RAW_FILE:{raw_rel}")
                continue

            if bucket_name == "aq_locations":
                aq_locations.append(entry)
            elif bucket_name == "aq_hours":
                aq_hours_window.append(entry)
                if overlaps(m, d_dt, d_dt + timedelta(days=1)):
                    aq_hours_target.append(entry)
            elif bucket_name == "firms_sp":
                firms_sp.append(entry)
            elif bucket_name == "firms_nrt":
                firms_nrt.append(entry)
            elif bucket_name == "era5":
                era5_day_entries.append(entry)

        # Canonical non-overlapping resolution matching processing_hf_select_batch.py
        firms_product = "VIIRS_NOAA20_SP" if firms_sp else ("VIIRS_NOAA20_NRT" if firms_nrt else None)
        firms_raw_list = firms_sp if firms_sp else firms_nrt
        chosen_era5: list[dict[str, Any]] = []
        chosen_firms: list[dict[str, Any]] = []
        try:
            era5_rows = [{"relative": e["raw_rel"], "manifest": e["manifest"], "entry": e} for e in era5_day_entries]
            chosen_era5 = [r["entry"] for r in canonical_nonoverlapping(era5_rows, "ERA5")[0]]
        except ValueError:
            scope_errors.append("CONFLICTING_ERA5_MANIFESTS")
        try:
            firms_rows = [{"relative": e["raw_rel"], "manifest": e["manifest"], "entry": e} for e in firms_raw_list]
            chosen_firms = [r["entry"] for r in canonical_nonoverlapping(firms_rows, f"FIRMS {firms_product}")[0]]
        except ValueError:
            scope_errors.append("CONFLICTING_FIRMS_MANIFESTS")

        selected_entries = aq_hours_window + aq_locations + chosen_era5 + chosen_firms
        manifest_checksums = {e["mf_rel"]: e["mf_sha256"] for e in selected_entries}
        input_digest = _canonical_input_digest(manifest_checksums) if manifest_checksums else None
        est_bytes = sum(e["mf_bytes"] + int(e["manifest"]["bytes"]) for e in selected_entries)
        sel_mf_paths = sorted(e["mf_rel"] for e in selected_entries)
        sel_raw_paths = sorted(e["raw_rel"] for e in selected_entries)

        direct_orphans, lookback_orphans = _classify_orphans_for_day(orphan_raw, d_date, era5_region)

        # 1. Integrity errors fail closed first.
        if scope_errors:
            decisions.append(
                DayDecision(
                    day_utc=d_str,
                    era5_region=era5_region,
                    status=STATUS_BLOCKED,
                    reason_codes=sorted(set(scope_errors)),
                    should_run=False,
                    input_digest=input_digest,
                    existing_run_id=None,
                    firms_product=firms_product,
                    aq_valid_rows=0,
                    aq_usable_baseline_rows=0,
                    aq_weather_matched_rows=0,
                    firms_target_rows=0,
                    fire_weather_matched_rows=0,
                    era5_manifest_count=len(chosen_era5),
                    estimated_download_bytes=est_bytes,
                    advisory_warnings=[],
                    selected_manifest_paths=sel_mf_paths,
                    selected_raw_paths=sel_raw_paths,
                )
            )
            continue

        # 2. Check existing published packages for idempotence / revision policy.
        existing_pkgs = packages_by_key.get((d_str, era5_region), [])
        exact_match = next((p for p in existing_pkgs if p["input_digest"] == input_digest), None)
        if exact_match is not None:
            if lookback_orphans:
                advisories.append(f"ORPHAN_RAW_IN_LOOKBACK_WINDOW:{len(lookback_orphans)}")
            decisions.append(
                DayDecision(
                    day_utc=d_str,
                    era5_region=era5_region,
                    status=STATUS_ALREADY,
                    reason_codes=["ALREADY_PUBLISHED_IDENTICAL_INPUT"],
                    should_run=False,
                    input_digest=input_digest,
                    existing_run_id=exact_match["run_id"],
                    firms_product=firms_product,
                    aq_valid_rows=0,
                    aq_usable_baseline_rows=0,
                    aq_weather_matched_rows=0,
                    firms_target_rows=0,
                    fire_weather_matched_rows=0,
                    era5_manifest_count=len(chosen_era5),
                    estimated_download_bytes=est_bytes,
                    advisory_warnings=advisories,
                    selected_manifest_paths=sel_mf_paths,
                    selected_raw_paths=sel_raw_paths,
                )
            )
            continue

        revision_of: str | None = None
        if existing_pkgs:
            revision_of = existing_pkgs[-1]["run_id"]
            if not allow_revision:
                decisions.append(
                    DayDecision(
                        day_utc=d_str,
                        era5_region=era5_region,
                        status=STATUS_BLOCKED,
                        reason_codes=["SOURCE_REVISION_DETECTED"],
                        should_run=False,
                        input_digest=input_digest,
                        existing_run_id=revision_of,
                        firms_product=firms_product,
                        aq_valid_rows=0,
                        aq_usable_baseline_rows=0,
                        aq_weather_matched_rows=0,
                        firms_target_rows=0,
                        fire_weather_matched_rows=0,
                        era5_manifest_count=len(chosen_era5),
                        estimated_download_bytes=est_bytes,
                        advisory_warnings=[
                            f"EXISTING_PACKAGE_IMMUTABLE:{revision_of}; pass --allow-revision for new run"
                        ],
                        selected_manifest_paths=sel_mf_paths,
                        selected_raw_paths=sel_raw_paths,
                    )
                )
                continue
            advisories.append(f"APPROVED_REVISION_OF:{revision_of}")

        # 3. Direct target-day or location metadata orphans fail closed.
        if direct_orphans:
            decisions.append(
                DayDecision(
                    day_utc=d_str,
                    era5_region=era5_region,
                    status=STATUS_BLOCKED,
                    reason_codes=["ORPHAN_RAW_IN_SCOPE"],
                    should_run=False,
                    input_digest=input_digest,
                    existing_run_id=revision_of,
                    firms_product=firms_product,
                    aq_valid_rows=0,
                    aq_usable_baseline_rows=0,
                    aq_weather_matched_rows=0,
                    firms_target_rows=0,
                    fire_weather_matched_rows=0,
                    era5_manifest_count=len(chosen_era5),
                    estimated_download_bytes=est_bytes,
                    advisory_warnings=[f"ORPHAN_PATHS:{','.join(direct_orphans)}"],
                    selected_manifest_paths=sel_mf_paths,
                    selected_raw_paths=sel_raw_paths,
                )
            )
            continue

        # 4. Source availability checks (empty OpenAQ is NEVER valid observation).
        wait_reasons: list[str] = []
        if not aq_hours_target:
            wait_reasons.append("MISSING_OPENAQ_TARGET_DAY")
        else:
            nonempty_aq = [
                e for e in aq_hours_target
                if e["manifest"].get("status") == "success" and e["manifest"].get("row_count", 0) > 0
            ]
            if not nonempty_aq:
                wait_reasons.append("OPENAQ_EMPTY_OBSERVATIONS")

        if not chosen_firms:
            wait_reasons.append("MISSING_FIRMS_TARGET_DAY")
        elif all(e["manifest"].get("status") != "success" or e["manifest"].get("row_count", 0) == 0 for e in chosen_firms):
            wait_reasons.append("FIRMS_EMPTY_OBSERVATIONS")

        if not chosen_era5:
            wait_reasons.append(f"MISSING_ERA5_{era5_region}")
        elif all(e["manifest"].get("status") != "success" or e["manifest"].get("row_count", 0) == 0 for e in chosen_era5):
            wait_reasons.append(f"ERA5_EMPTY_{era5_region}")

        if wait_reasons:
            if lookback_orphans:
                advisories.append(f"ORPHAN_RAW_IN_LOOKBACK_WINDOW:{len(lookback_orphans)}")
            decisions.append(
                DayDecision(
                    day_utc=d_str,
                    era5_region=era5_region,
                    status=STATUS_WAIT,
                    reason_codes=wait_reasons,
                    should_run=False,
                    input_digest=input_digest,
                    existing_run_id=revision_of,
                    firms_product=firms_product,
                    aq_valid_rows=0,
                    aq_usable_baseline_rows=0,
                    aq_weather_matched_rows=0,
                    firms_target_rows=0,
                    fire_weather_matched_rows=0,
                    era5_manifest_count=len(chosen_era5),
                    estimated_download_bytes=est_bytes,
                    advisory_warnings=advisories,
                    selected_manifest_paths=sel_mf_paths,
                    selected_raw_paths=sel_raw_paths,
                )
            )
            continue

        # 5. Lookback-window orphans fail closed for unprocessed days.
        if lookback_orphans:
            reasons.append("ORPHAN_RAW_IN_LOOKBACK_SCOPE")
            advisories.append(f"ORPHAN_LOOKBACK_PATHS:{','.join(lookback_orphans)}")

        # 6. Location metadata & OpenAQ observation validation.
        if not aq_locations:
            reasons.append("MISSING_OPENAQ_LOCATIONS_MANIFEST")
            sensor_meta: dict[tuple[str, str], tuple[str, float, float]] = {}
            loc_errors: list[str] = []
        else:
            sensor_meta, loc_errors = _extract_location_metadata(aq_locations)
            if loc_errors:
                reasons.append("INVALID_SENSOR_METADATA")
                advisories.extend(loc_errors)

        all_obs, missing_meta_keys = _load_openaq_hour_observations(aq_hours_window, sensor_meta)
        target_obs = [o for o in all_obs if o["day_utc"] == d_str]
        if missing_meta_keys:
            reasons.append("MISSING_SENSOR_METADATA")
            advisories.append(f"MISSING_METADATA_SENSORS:{','.join(missing_meta_keys)}")
        if not target_obs:
            reasons.append("INVALID_AQ_OBSERVATIONS")

        # 7. Exact 30-day same-UTC-hour baseline lookback calculation (no cross-sensor mixing).
        by_group: dict[tuple[str, str, int], list[datetime]] = {}
        for o in all_obs:
            if o["eligible_baseline"]:
                by_group.setdefault((o["sensor_id"], o["parameter"], o["hour_utc"]), []).append(o["timestamp_utc"])

        usable_baseline_rows = 0
        aq_weather_matched = 0
        for o in target_obs:
            t0 = o["timestamp_utc"]
            hist = by_group.get((o["sensor_id"], o["parameter"], o["hour_utc"]), [])
            valid_prior = sum(1 for h in hist if (t0 - timedelta(days=BASELINE_LOOKBACK_DAYS)) <= h < t0)
            if valid_prior >= BASELINE_MIN_VALID_SAMPLES:
                usable_baseline_rows += 1
            if _in_era5_region(o["latitude"], o["longitude"], era5_region):
                aq_weather_matched += 1

        # 8. FIRMS target-day count & ERA5 half-grid spatial overlap.
        firms_target_rows, fire_weather_matched = _count_firms_for_day(chosen_firms, d_str, era5_region)

        if firms_target_rows == 0:
            reasons.append("EMPTY_FIRMS_TARGET_DAY")
        if target_obs and aq_weather_matched < 1:
            reasons.append("INSUFFICIENT_AQ_WEATHER_COVERAGE")
        if firms_target_rows > 0 and fire_weather_matched < 1:
            reasons.append("INSUFFICIENT_FIRE_WEATHER_COVERAGE")
        if target_obs and usable_baseline_rows < min_usable_baseline_rows:
            reasons.append("INSUFFICIENT_BASELINE_LOOKBACK")
        if est_bytes > max_raw_bytes:
            reasons.append("EXCEEDS_DOWNLOAD_BUDGET")

        status = STATUS_BLOCKED if reasons else STATUS_READY
        if not reasons:
            reasons = ["ALL_PREFLIGHT_CHECKS_PASSED"]
            if firms_target_rows > 0 and (fire_weather_matched / firms_target_rows) < 0.5:
                advisories.append(
                    f"LOW_FIRE_WEATHER_MATCH_RATE:{fire_weather_matched}/{firms_target_rows}"
                )

        decisions.append(
            DayDecision(
                day_utc=d_str,
                era5_region=era5_region,
                status=status,
                reason_codes=reasons,
                should_run=(status == STATUS_READY),
                input_digest=input_digest,
                existing_run_id=revision_of,
                firms_product=firms_product,
                aq_valid_rows=len(target_obs),
                aq_usable_baseline_rows=usable_baseline_rows,
                aq_weather_matched_rows=aq_weather_matched,
                firms_target_rows=firms_target_rows,
                fire_weather_matched_rows=fire_weather_matched,
                era5_manifest_count=len(chosen_era5),
                estimated_download_bytes=est_bytes,
                advisory_warnings=advisories,
                selected_manifest_paths=sel_mf_paths,
                selected_raw_paths=sel_raw_paths,
            )
        )

    ready_days = [d for d in decisions if d.status == STATUS_READY]
    already_days = [d for d in decisions if d.status == STATUS_ALREADY]
    wait_days = [d for d in decisions if d.status == STATUS_WAIT]
    blocked_days = [d for d in decisions if d.status == STATUS_BLOCKED]

    latest_processed = already_days[-1].day_utc if already_days else None
    if selection_policy == "forward_only":
        eligible_ready = (
            [d for d in ready_days if latest_processed is None or d.day_utc > latest_processed]
        )
        selected_batches = eligible_ready[:max_days]
    elif selection_policy == "newest_ready":
        selected_batches = list(reversed(ready_days))[:max_days]
    else:
        selected_batches = ready_days[:max_days]

    newer_blocked = [d for d in blocked_days if latest_processed is None or d.day_utc > latest_processed]
    newer_wait = [d for d in wait_days if latest_processed is None or d.day_utc > latest_processed]

    if selected_batches:
        overall_status = STATUS_READY
        overall_reason = f"SELECTED_{len(selected_batches)}_READY_BATCH"
    elif newer_blocked and not newer_wait:
        overall_status = STATUS_BLOCKED
        overall_reason = "NEWER_UNPROCESSED_DAYS_BLOCKED" if latest_processed else "ALL_CANDIDATE_DAYS_BLOCKED"
    elif newer_wait:
        overall_status = STATUS_WAIT
        overall_reason = "NO_READY_DAY_WAITING_FOR_DATA"
    elif already_days and not newer_blocked and not newer_wait:
        overall_status = STATUS_ALREADY
        overall_reason = "ALL_CANDIDATE_DAYS_ALREADY_PROCESSED"
    else:
        overall_status = STATUS_WAIT
        overall_reason = "NO_CANDIDATE_DAYS_IN_RANGE"

    # Compute latest day where all 3 sources have non-empty verified manifests for era5_region
    common_nonempty_days = [
        d.day_utc for d in decisions
        if d.status in (STATUS_READY, STATUS_ALREADY)
        or (
            d.status == STATUS_BLOCKED
            and d.aq_valid_rows > 0
            and d.firms_target_rows > 0
            and d.era5_manifest_count > 0
        )
    ]

    return {
        "schema_version": "processing-plan-v1",
        "era5_region": era5_region,
        "min_day": min_day,
        "max_day": max_day,
        "max_days": max_days,
        "max_raw_mib": max_raw_mib,
        "allow_revision": allow_revision,
        "selection_policy": selection_policy,
        "overall_status": overall_status,
        "overall_reason": overall_reason,
        "should_run": bool(selected_batches),
        "source_freshness": freshness,
        "latest_common_nonempty_day": max(common_nonempty_days) if common_nonempty_days else None,
        "latest_already_processed_day": latest_processed,
        "latest_processable_day": selected_batches[-1].day_utc if selected_batches else None,
        "global_orphan_count": len(orphan_raw),
        "selected_batch": asdict(selected_batches[0]) if selected_batches else None,
        "selected_batches": [asdict(b) for b in selected_batches],
        "counts": {
            STATUS_READY: len(ready_days),
            STATUS_ALREADY: len(already_days),
            STATUS_WAIT: len(wait_days),
            STATUS_BLOCKED: len(blocked_days),
        },
        "decisions": [asdict(d) for d in decisions],
    }


def plan_remote(
    *,
    bucket: str = DEFAULT_BUCKET,
    raw_prefix: str = DEFAULT_RAW_PREFIX,
    packages_prefix: str = DEFAULT_PACKAGES_PREFIX,
    token: str,
    get_info: Callable,
    list_tree: Callable,
    download: Callable,
    era5_region: str = "HANOI",
    min_day: str | None = None,
    max_day: str | None = None,
    candidate_days: list[str] | None = None,
    max_days: int = DEFAULT_MAX_DAYS,
    max_raw_mib: int = DEFAULT_MAX_RAW_MIB,
    min_usable_baseline_rows: int = DEFAULT_MIN_USABLE_BASELINE_ROWS,
    allow_revision: bool = False,
    selection_policy: str = "forward_only",
    download_selected_to: Path | None = None,
) -> dict[str, Any]:
    """Manifest-first remote read-only planning (skips full GRIB history downloads).

    Downloads ONLY:
      1. Remote Raw .manifest.json files
      2. Remote OpenAQ location JSON + candidate-window OpenAQ hours JSON + FIRMS CSV
      3. Remote published package SELECTION.json / PROVENANCE.json / SCOPE_REPORT.json
    Never downloads large ERA5 GRIB binaries during planning; if download_selected_to
    is set and a batch is READY, downloads ONLY that batch's manifest-selected files
    (including the single target-day ERA5 GRIB) under the max_raw_mib cap.
    """
    if not re.fullmatch(r"[^/\s]+/[^/\s]+", bucket) or not _prefix_ok(raw_prefix) or not _prefix_ok(packages_prefix):
        raise ValueError("Invalid bucket or prefix")
    if not token or not token.strip():
        raise ValueError("Explicit HF_READ_TOKEN required")

    info = get_info(bucket, token=token)
    if getattr(info, "private", None) is not True:
        raise ValueError("Target HF bucket must be private")

    clean_raw_prefix = raw_prefix.strip("/")
    if not clean_raw_prefix.endswith("/data/raw"):
        raise ValueError("raw_prefix must end with /data/raw")
    lake_prefix = clean_raw_prefix[: -len("/data/raw")]
    clean_pkg_prefix = packages_prefix.strip("/")

    # 1. List Raw tree metadata only
    raw_nodes: dict[str, int] = {}
    for node in list_tree(bucket, prefix=clean_raw_prefix + "/", recursive=True, token=token):
        if getattr(node, "type", None) != "file":
            continue
        key = getattr(node, "path", "")
        size = getattr(node, "size", None)
        if not isinstance(key, str) or not key.startswith(clean_raw_prefix + "/") or type(size) is not int or size < 0:
            raise ValueError("Unexpected remote Raw object metadata")
        raw_nodes[key] = size
        if len(raw_nodes) > MAX_LISTED_OBJECTS:
            raise ValueError("Remote Raw object limit exceeded")

    manifest_keys = sorted(k for k in raw_nodes if k.endswith(".manifest.json"))
    raw_obj_keys = sorted(k for k in raw_nodes if not k.endswith(".manifest.json"))
    if sum(raw_nodes[k] for k in manifest_keys) > max_raw_mib * 1024 * 1024:
        raise ValueError("Remote manifest bytes exceed download budget")

    # 2. List published package metadata JSONs only (never Parquet)
    pkg_meta_keys: list[str] = []
    for node in list_tree(bucket, prefix=clean_pkg_prefix + "/", recursive=True, token=token):
        if getattr(node, "type", None) != "file":
            continue
        key = getattr(node, "path", "")
        if key.endswith(("/SELECTION.json", "/PROVENANCE.json", "/SCOPE_REPORT.json")):
            pkg_meta_keys.append(key)

    with tempfile.TemporaryDirectory(prefix="processing-hf-plan-") as tmp_str:
        tmp_root = Path(tmp_str)
        work_raw_root = tmp_root / "work"
        (work_raw_root / "data" / "raw").mkdir(parents=True)
        pkg_root = tmp_root / "packages"
        pkg_root.mkdir(parents=True)

        # Download manifests in bounded chunks
        for start in range(0, len(manifest_keys), 40):
            chunk = manifest_keys[start : start + 40]
            pairs = []
            for key in chunk:
                rel = key[len(lake_prefix) + 1 :]
                dest = work_raw_root / Path(*PurePosixPath(rel).parts)
                dest.parent.mkdir(parents=True, exist_ok=True)
                pairs.append((key, str(dest)))
            if pairs:
                download(bucket, files=pairs, token=token, raise_on_missing_files=True)

        # Download published package SELECTION/PROVENANCE/SCOPE_REPORT JSONs
        for start in range(0, len(pkg_meta_keys), 40):
            chunk = pkg_meta_keys[start : start + 40]
            pairs = []
            for key in chunk:
                rel_pkg = key[len(clean_pkg_prefix) + 1 :]
                dest = pkg_root / Path(*PurePosixPath(rel_pkg).parts)
                dest.parent.mkdir(parents=True, exist_ok=True)
                pairs.append((key, str(dest)))
            if pairs:
                download(bucket, files=pairs, token=token, raise_on_missing_files=True)

        # Inspect manifests to download ONLY lightweight OpenAQ/FIRMS raw files needed for candidate window
        min_d = _parse_iso_day(min_day) if min_day else None
        max_d = _parse_iso_day(max_day) if max_day else None
        cand_set = {_parse_iso_day(d) for d in candidate_days} if candidate_days else None
        aq_min_d = (min(cand_set) if cand_set else min_d)
        if aq_min_d is not None:
            aq_min_d = aq_min_d - timedelta(days=BASELINE_LOOKBACK_DAYS)
        aq_max_d = max(cand_set) if cand_set else max_d

        lightweight_keys: list[str] = []
        raw_size_overrides: dict[str, int] = {}
        referenced_rel: set[str] = set()
        for key in raw_obj_keys:
            rel = key[len(lake_prefix) + 1 :]
            raw_size_overrides[rel] = raw_nodes[key]

        for mf in sorted((work_raw_root / "data" / "raw").rglob("*.manifest.json")):
            try:
                m = json.loads(mf.read_text(encoding="utf-8"))
            except Exception:
                continue
            raw_rel = m.get("file")
            if not isinstance(raw_rel, str):
                continue
            referenced_rel.add(raw_rel)
            remote_key = lake_prefix + "/" + raw_rel
            if remote_key not in raw_nodes:
                continue
            src = m.get("source")
            prod = m.get("source_product")
            if src == "era5":
                # Never download large ERA5 GRIB files during read-only planning!
                continue
            if src == "openaq" and prod == "openaq_v3_locations":
                lightweight_keys.append(remote_key)
                continue
            try:
                days = [_parse_iso_day(d) for d in _manifest_days_covered(m)]
            except Exception:
                continue
            if not days:
                continue
            if src == "openaq" and prod == "openaq_v3_hours":
                if aq_min_d and max(days) < aq_min_d:
                    continue
                if aq_max_d and min(days) > aq_max_d:
                    continue
                lightweight_keys.append(remote_key)
            elif src == "nasa_firms":
                if min_d and max(days) < min_d:
                    continue
                if max_d and min(days) > max_d:
                    continue
                if cand_set and not any(d in cand_set for d in days):
                    continue
                lightweight_keys.append(remote_key)

        lightweight_keys = sorted(set(lightweight_keys))
        plan_download_bytes = sum(raw_nodes[k] for k in manifest_keys) + sum(raw_nodes[k] for k in lightweight_keys)
        if plan_download_bytes > max_raw_mib * 1024 * 1024:
            raise ValueError("Manifest-first planning download exceeds max_raw_mib budget")

        for start in range(0, len(lightweight_keys), 40):
            chunk = lightweight_keys[start : start + 40]
            pairs = []
            for key in chunk:
                rel = key[len(lake_prefix) + 1 :]
                dest = work_raw_root / Path(*PurePosixPath(rel).parts)
                dest.parent.mkdir(parents=True, exist_ok=True)
                pairs.append((key, str(dest)))
            if pairs:
                download(bucket, files=pairs, token=token, raise_on_missing_files=True)

        remote_orphans = sorted(
            key[len(lake_prefix) + 1 :]
            for key in raw_obj_keys
            if key[len(lake_prefix) + 1 :] not in referenced_rel
        )

        plan = plan_local(
            work_raw_root / "data" / "raw",
            packages_dir=pkg_root,
            era5_region=era5_region,
            min_day=min_day,
            max_day=max_day,
            candidate_days=candidate_days,
            max_days=max_days,
            max_raw_mib=max_raw_mib,
            min_usable_baseline_rows=min_usable_baseline_rows,
            allow_revision=allow_revision,
            selection_policy=selection_policy,
            verify_raw_hashes=True,
            raw_size_overrides=raw_size_overrides,
            extra_orphan_paths=remote_orphans,
        )
        plan["remote_planning_bytes_downloaded"] = plan_download_bytes
        plan["remote_total_raw_bytes"] = sum(raw_nodes.values())

        # Optional bounded scoped sync of ONLY the selected READY batch
        if download_selected_to is not None and plan["selected_batch"] is not None:
            batch = plan["selected_batch"]
            dest_root = download_selected_to.resolve()
            if dest_root.name != "raw" or dest_root.parent.name != "data":
                raise ValueError("download_selected_to must end with data/raw")
            dest_workspace = dest_root.parents[1]
            needed_rels = sorted(set(batch["selected_manifest_paths"] + batch["selected_raw_paths"]))
            needed_keys = [lake_prefix + "/" + rel for rel in needed_rels]
            total_needed = sum(raw_nodes[k] for k in needed_keys)
            if total_needed > max_raw_mib * 1024 * 1024:
                raise ValueError("Scoped batch download exceeds max_raw_mib budget")
            for start in range(0, len(needed_keys), 40):
                chunk = needed_keys[start : start + 40]
                pairs = []
                for key in chunk:
                    rel = key[len(lake_prefix) + 1 :]
                    out_file = dest_workspace / Path(*PurePosixPath(rel).parts)
                    out_file.parent.mkdir(parents=True, exist_ok=True)
                    pairs.append((key, str(out_file)))
                if pairs:
                    download(bucket, files=pairs, token=token, raise_on_missing_files=True)
            plan["scoped_download_bytes"] = total_needed
            plan["scoped_download_files"] = len(needed_keys)

        return plan


def resolve_scheduler_runtime(
    *,
    event_name: str,
    input_mode: str = "",
    input_era5_region: str = "",
    input_min_day: str = "",
    input_selection_policy: str = "",
    var_schedule_enabled: str = "",
    var_schedule_publish_enabled: str = "",
    var_publish_enabled: str = "",
    var_era5_region: str = "",
    var_min_day: str = "",
    has_write_token: bool = False,
) -> dict[str, Any]:
    """Resolve safe runtime parameters for both schedule and workflow_dispatch.

    Crucially, GitHub Actions schedule runs have NO workflow_dispatch inputs
    (all input_* strings are empty). Scheduled runs remain disabled by default
    unless var_schedule_enabled == 'true', and scheduled publication remains
    disabled unless BOTH var_schedule_publish_enabled == 'true' AND
    var_publish_enabled == 'true' AND a write token is configured.
    """
    if event_name not in ("schedule", "workflow_dispatch"):
        raise ValueError(f"Unsupported scheduler event_name: {event_name}")

    schedule_enabled = var_schedule_enabled.strip().lower() == "true"
    schedule_publish_enabled = var_schedule_publish_enabled.strip().lower() == "true"
    publish_enabled = var_publish_enabled.strip().lower() == "true"

    if event_name == "schedule":
        if not schedule_enabled:
            return {
                "allowed": False,
                "reason": "SCHEDULE_DISABLED_BY_DEFAULT",
                "mode": "disabled",
                "era5_region": (var_era5_region.strip() or "HANOI"),
                "min_day": (var_min_day.strip() or "2026-01-01"),
                "selection_policy": "forward_only",
                "publish_authorized": False,
            }
        # Schedule events never carry workflow_dispatch inputs; ignore any stray values.
        era5_region = var_era5_region.strip() or "HANOI"
        min_day = var_min_day.strip() or "2026-01-01"
        selection_policy = "forward_only"
        mode = "publish" if (schedule_publish_enabled and publish_enabled) else "preview"
        publish_authorized = bool(
            mode == "publish"
            and schedule_enabled
            and schedule_publish_enabled
            and publish_enabled
            and has_write_token
        )
        reason = (
            "SCHEDULED_PUBLISH_AUTHORIZED"
            if publish_authorized
            else (
                "MISSING_WRITE_TOKEN_DOWNGRADED_TO_PREVIEW"
                if (mode == "publish" and not has_write_token)
                else "SCHEDULED_PREVIEW_ONLY"
            )
        )
    else:
        era5_region = input_era5_region.strip() or var_era5_region.strip() or "HANOI"
        min_day = input_min_day.strip() or var_min_day.strip() or "2026-01-01"
        selection_policy = input_selection_policy.strip() or "forward_only"
        mode = input_mode.strip() or "preview"
        if mode not in ("preview", "publish"):
            raise ValueError(f"Unsupported mode: {mode}")
        publish_authorized = bool(mode == "publish" and publish_enabled and has_write_token)
        if mode == "publish" and not publish_enabled:
            reason = "PUBLISH_BLOCKED_MISSING_REPO_VAR"
        elif mode == "publish" and not has_write_token:
            reason = "PUBLISH_BLOCKED_MISSING_WRITE_TOKEN"
        elif publish_authorized:
            reason = "MANUAL_PUBLISH_AUTHORIZED"
        else:
            reason = "MANUAL_PREVIEW_ONLY"

    if era5_region not in ERA5_REGION_HALF_GRID_BOUNDS:
        raise ValueError(f"Unsupported resolved era5_region: {era5_region}")
    _parse_iso_day(min_day)
    if selection_policy not in ("forward_only", "oldest_ready", "newest_ready"):
        raise ValueError(f"Unsupported resolved selection_policy: {selection_policy}")

    return {
        "allowed": True,
        "reason": reason,
        "mode": mode,
        "era5_region": era5_region,
        "min_day": min_day,
        "selection_policy": selection_policy,
        "publish_authorized": publish_authorized,
    }


def sync_scoped_batch_remote(
    *,
    bucket: str = DEFAULT_BUCKET,
    raw_prefix: str = DEFAULT_RAW_PREFIX,
    token: str,
    get_info: Callable,
    list_tree: Callable,
    download: Callable,
    aq_date: str,
    firms_date: str,
    era5_date: str,
    era5_region: str,
    dest_raw: Path,
    max_raw_mib: int = DEFAULT_MAX_RAW_MIB,
) -> dict[str, Any]:
    """Download ONLY manifest-selected Raw files for one bounded batch (read-only).

    Fails closed if any in-scope orphan exists or if total download exceeds max_raw_mib.
    """
    if not re.fullmatch(r"[^/\s]+/[^/\s]+", bucket) or not _prefix_ok(raw_prefix):
        raise ValueError("Invalid bucket or raw_prefix")
    if not token or not token.strip():
        raise ValueError("Explicit HF_READ_TOKEN required")
    if era5_region not in ERA5_REGION_HALF_GRID_BOUNDS:
        raise ValueError(f"Unsupported era5_region: {era5_region}")
    if not (1 <= max_raw_mib <= 512):
        raise ValueError("max_raw_mib must be in 1..512")

    dest_raw = dest_raw.resolve()
    if dest_raw.name != "raw" or dest_raw.parent.name != "data":
        raise ValueError("dest_raw must end with data/raw")

    aq_dt, firms_dt, era5_dt = parse_day(aq_date), parse_day(firms_date), parse_day(era5_date)
    info = get_info(bucket, token=token)
    if getattr(info, "private", None) is not True:
        raise ValueError("Target HF bucket must be private")

    clean_raw_prefix = raw_prefix.strip("/")
    if not clean_raw_prefix.endswith("/data/raw"):
        raise ValueError("raw_prefix must end with /data/raw")
    lake_prefix = clean_raw_prefix[: -len("/data/raw")]

    raw_nodes: dict[str, int] = {}
    for node in list_tree(bucket, prefix=clean_raw_prefix + "/", recursive=True, token=token):
        if getattr(node, "type", None) != "file":
            continue
        key = getattr(node, "path", "")
        size = getattr(node, "size", None)
        if not isinstance(key, str) or not key.startswith(clean_raw_prefix + "/") or type(size) is not int or size < 0:
            raise ValueError("Unexpected remote Raw object metadata")
        raw_nodes[key] = size
        if len(raw_nodes) > MAX_LISTED_OBJECTS:
            raise ValueError("Remote Raw object limit exceeded")

    manifest_keys = sorted(k for k in raw_nodes if k.endswith(".manifest.json"))
    raw_obj_keys = sorted(k for k in raw_nodes if not k.endswith(".manifest.json"))

    with tempfile.TemporaryDirectory(prefix="processing-hf-scoped-sync-") as tmp_str:
        tmp_root = Path(tmp_str)
        for start in range(0, len(manifest_keys), 40):
            chunk = manifest_keys[start : start + 40]
            pairs = []
            for key in chunk:
                rel = key[len(lake_prefix) + 1 :]
                dest = tmp_root / Path(*PurePosixPath(rel).parts)
                dest.parent.mkdir(parents=True, exist_ok=True)
                pairs.append((key, str(dest)))
            if pairs:
                download(bucket, files=pairs, token=token, raise_on_missing_files=True)

        referenced_rel: set[str] = set()
        candidates: dict[str, list[dict[str, Any]]] = {
            k: [] for k in ("aq_hours", "aq_locations", "firms_sp", "firms_nrt", "era5")
        }
        for mf in sorted((tmp_root / "data" / "raw").rglob("*.manifest.json")):
            mf_rel = mf.relative_to(tmp_root).as_posix()
            m = json.loads(mf.read_text(encoding="utf-8"))
            errs = _validate_manifest_basic(mf_rel, m)
            if errs:
                continue
            raw_rel = m["file"]
            referenced_rel.add(raw_rel)
            src, prod = m["source"], m["source_product"]
            key = None
            if src == "openaq" and prod == "openaq_v3_locations":
                key = "aq_locations"
            elif src == "openaq" and prod == "openaq_v3_hours":
                if overlaps(m, aq_dt - timedelta(days=BASELINE_LOOKBACK_DAYS), aq_dt + timedelta(days=1)):
                    key = "aq_hours"
            elif src == "nasa_firms" and m.get("region_id") == "VN_BBOX":
                if overlaps(m, firms_dt, firms_dt + timedelta(days=1)):
                    key = "firms_sp" if prod == "VIIRS_NOAA20_SP" else "firms_nrt"
            elif src == "era5" and m.get("region_id") == era5_region:
                if overlaps(m, era5_dt, era5_dt + timedelta(days=1)):
                    if interval(m)[1] - interval(m)[0] > timedelta(days=1):
                        raise ValueError("Overlapping ERA5 monthly GRIB is not supported")
                    key = "era5"
            if key is not None:
                candidates[key].append({"mf_rel": mf_rel, "relative": raw_rel, "manifest": m})

        remote_orphans = sorted(
            k[len(lake_prefix) + 1 :]
            for k in raw_obj_keys
            if k[len(lake_prefix) + 1 :] not in referenced_rel
        )
        direct_orphans, lookback_orphans = _classify_orphans_for_day(remote_orphans, aq_dt.date(), era5_region)
        if direct_orphans or lookback_orphans:
            raise ValueError(
                "In-scope Raw orphan detected during scoped sync: "
                + ", ".join(direct_orphans + lookback_orphans)
            )

        chosen_era5, _ = canonical_nonoverlapping(candidates["era5"], "ERA5")
        firms_key = "firms_sp" if candidates["firms_sp"] else "firms_nrt"
        chosen_firms, _ = canonical_nonoverlapping(candidates[firms_key], f"FIRMS {firms_key}")
        chosen = candidates["aq_hours"] + candidates["aq_locations"] + chosen_era5 + chosen_firms
        if not (candidates["aq_hours"] and candidates["aq_locations"] and chosen_era5 and chosen_firms):
            raise ValueError("Incomplete scoped batch inputs on remote HF")

        needed_rels = sorted({r["mf_rel"] for r in chosen} | {r["relative"] for r in chosen})
        needed_keys = [lake_prefix + "/" + rel for rel in needed_rels]
        for k in needed_keys:
            if k not in raw_nodes:
                raise ValueError(f"Selected remote object missing: {k}")
        total_bytes = sum(raw_nodes[k] for k in needed_keys)
        if total_bytes > max_raw_mib * 1024 * 1024:
            raise ValueError(f"Scoped batch bytes ({total_bytes}) exceed max_raw_mib ({max_raw_mib})")

        dest_workspace = dest_raw.parents[1]
        for start in range(0, len(needed_keys), 40):
            chunk = needed_keys[start : start + 40]
            pairs = []
            for k in chunk:
                rel = k[len(lake_prefix) + 1 :]
                out_path = dest_workspace / Path(*PurePosixPath(rel).parts)
                out_path.parent.mkdir(parents=True, exist_ok=True)
                pairs.append((k, str(out_path)))
            if pairs:
                download(bucket, files=pairs, token=token, raise_on_missing_files=True)

        return {
            "files_downloaded": len(needed_keys),
            "bytes_downloaded": total_bytes,
            "total_remote_raw_bytes": sum(raw_nodes.values()),
            "aq_date": aq_date,
            "firms_date": firms_date,
            "era5_date": era5_date,
            "era5_region": era5_region,
        }


def write_decisions_csv(plan: dict[str, Any], csv_path: Path) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "day_utc",
        "era5_region",
        "status",
        "should_run",
        "reason_codes",
        "existing_run_id",
        "input_digest",
        "firms_product",
        "aq_valid_rows",
        "aq_usable_baseline_rows",
        "aq_weather_matched_rows",
        "firms_target_rows",
        "fire_weather_matched_rows",
        "era5_manifest_count",
        "estimated_download_bytes",
        "advisory_warnings",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for item in plan["decisions"]:
            row = {k: item.get(k) for k in fields}
            row["reason_codes"] = ";".join(item.get("reason_codes") or [])
            row["advisory_warnings"] = ";".join(item.get("advisory_warnings") or [])
            writer.writerow(row)


def write_github_outputs(plan: dict[str, Any], output_path: Path) -> None:
    batch = plan.get("selected_batch")
    lines = [
        f"should_run={'true' if plan.get('should_run') else 'false'}",
        f"overall_status={plan.get('overall_status', STATUS_BLOCKED)}",
        f"overall_reason={plan.get('overall_reason', '')}",
        f"aq_day={batch['day_utc'] if batch else ''}",
        f"firms_day={batch['day_utc'] if batch else ''}",
        f"era5_day={batch['day_utc'] if batch else ''}",
        f"era5_region={batch['era5_region'] if batch else plan.get('era5_region', 'HANOI')}",
        f"input_digest={batch['input_digest'] if batch else ''}",
        f"estimated_download_bytes={batch['estimated_download_bytes'] if batch else 0}",
    ]
    with output_path.open("a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, help="Local data/raw directory (offline mode)")
    parser.add_argument("--packages-dir", type=Path, help="Local published packages dir (offline mode)")
    parser.add_argument("--remote", action="store_true", help="Use read-only manifest-first HF bucket planning")
    parser.add_argument("--sync-batch-only", action="store_true", help="Scoped read-only download for one batch")
    parser.add_argument("--resolve-workflow-env", action="store_true", help="Resolve workflow schedule/dispatch env")
    parser.add_argument("--aq-date", help="UTC AQ day for --sync-batch-only")
    parser.add_argument("--firms-date", help="UTC FIRMS day for --sync-batch-only")
    parser.add_argument("--era5-date", help="UTC ERA5 day for --sync-batch-only")
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument("--raw-prefix", default=DEFAULT_RAW_PREFIX)
    parser.add_argument("--packages-prefix", default=DEFAULT_PACKAGES_PREFIX)
    parser.add_argument("--era5-region", choices=("HANOI", "VN_BBOX"), default="HANOI")
    parser.add_argument("--min-day", help="Minimum UTC day YYYY-MM-DD (prevents mixing historical eras)")
    parser.add_argument("--max-day", help="Maximum UTC day YYYY-MM-DD")
    parser.add_argument("--days", help="Comma-separated explicit UTC days to evaluate")
    parser.add_argument("--max-days", type=int, default=DEFAULT_MAX_DAYS)
    parser.add_argument("--max-raw-mib", type=int, default=DEFAULT_MAX_RAW_MIB)
    parser.add_argument("--min-usable-baseline-rows", type=int, default=DEFAULT_MIN_USABLE_BASELINE_ROWS)
    parser.add_argument("--allow-revision", action="store_true")
    parser.add_argument(
        "--selection-policy",
        choices=("forward_only", "oldest_ready", "newest_ready"),
        default="forward_only",
    )
    parser.add_argument("--download-selected-to", type=Path, help="Scoped data/raw destination (remote mode)")
    parser.add_argument("--plan-json", type=Path, help="Optional path to write full JSON plan")
    parser.add_argument("--decisions-csv", type=Path, help="Optional path to write per-day CSV")
    parser.add_argument("--github-output", type=Path, help="Optional GITHUB_OUTPUT file")
    args = parser.parse_args(argv)

    if args.resolve_workflow_env:
        try:
            resolved = resolve_scheduler_runtime(
                event_name=os.environ.get("SCHED_EVENT_NAME", ""),
                input_mode=os.environ.get("SCHED_INPUT_MODE", ""),
                input_era5_region=os.environ.get("SCHED_INPUT_ERA5_REGION", ""),
                input_min_day=os.environ.get("SCHED_INPUT_MIN_DAY", ""),
                input_selection_policy=os.environ.get("SCHED_INPUT_SELECTION_POLICY", ""),
                var_schedule_enabled=os.environ.get("SCHED_VAR_SCHEDULE_ENABLED", ""),
                var_schedule_publish_enabled=os.environ.get("SCHED_VAR_SCHEDULE_PUBLISH_ENABLED", ""),
                var_publish_enabled=os.environ.get("SCHED_VAR_PUBLISH_ENABLED", ""),
                var_era5_region=os.environ.get("SCHED_VAR_ERA5_REGION", ""),
                var_min_day=os.environ.get("SCHED_VAR_MIN_DAY", ""),
                has_write_token=bool(os.environ.get("SCHED_HAS_WRITE_TOKEN", "").strip().lower() == "true"),
            )
        except Exception as exc:
            print(f"SCHEDULER RUNTIME: STOP ({type(exc).__name__}: {str(exc)[:200]})", file=sys.stderr)
            return 2
        if args.github_output:
            with args.github_output.open("a", encoding="utf-8") as handle:
                for key in ("allowed", "reason", "mode", "era5_region", "min_day", "selection_policy", "publish_authorized"):
                    val = resolved[key]
                    text = ("true" if val else "false") if isinstance(val, bool) else str(val)
                    handle.write(f"{key}={text}\n")
        print("SCHEDULER RUNTIME:", json.dumps(resolved, sort_keys=True))
        return 0

    if args.sync_batch_only:
        if not (args.aq_date and args.firms_date and args.era5_date and args.download_selected_to):
            parser.error("--sync-batch-only requires --aq-date --firms-date --era5-date --download-selected-to")
        try:
            token = os.environ.get("HF_READ_TOKEN") or os.environ.get("HF_TOKEN") or ""
            from huggingface_hub import bucket_info, download_bucket_files, list_bucket_tree

            summary = sync_scoped_batch_remote(
                bucket=args.bucket,
                raw_prefix=args.raw_prefix,
                token=token,
                get_info=bucket_info,
                list_tree=list_bucket_tree,
                download=download_bucket_files,
                aq_date=args.aq_date,
                firms_date=args.firms_date,
                era5_date=args.era5_date,
                era5_region=args.era5_region,
                dest_raw=args.download_selected_to,
                max_raw_mib=args.max_raw_mib,
            )
        except Exception as exc:
            print(f"SCOPED RAW SYNC: STOP ({type(exc).__name__}: {str(exc)[:200]})", file=sys.stderr)
            return 2
        print("SCOPED RAW SYNC: PASS", json.dumps(summary, sort_keys=True))
        return 0

    if bool(args.raw_dir) == bool(args.remote):
        parser.error("Provide exactly one of --raw-dir (offline) or --remote (HF read-only)")

    cand_days = [d.strip() for d in args.days.split(",") if d.strip()] if args.days else None

    try:
        if args.remote:
            # Least privilege: never read HF_WRITE_TOKEN or provider keys.
            token = os.environ.get("HF_READ_TOKEN") or os.environ.get("HF_TOKEN") or ""
            if not token.strip():
                raise ValueError("Missing HF_READ_TOKEN for read-only remote planning")
            from huggingface_hub import bucket_info, download_bucket_files, list_bucket_tree

            plan = plan_remote(
                bucket=args.bucket,
                raw_prefix=args.raw_prefix,
                packages_prefix=args.packages_prefix,
                token=token,
                get_info=bucket_info,
                list_tree=list_bucket_tree,
                download=download_bucket_files,
                era5_region=args.era5_region,
                min_day=args.min_day,
                max_day=args.max_day,
                candidate_days=cand_days,
                max_days=args.max_days,
                max_raw_mib=args.max_raw_mib,
                min_usable_baseline_rows=args.min_usable_baseline_rows,
                allow_revision=args.allow_revision,
                selection_policy=args.selection_policy,
                download_selected_to=args.download_selected_to,
            )
        else:
            plan = plan_local(
                args.raw_dir,
                packages_dir=args.packages_dir,
                era5_region=args.era5_region,
                min_day=args.min_day,
                max_day=args.max_day,
                candidate_days=cand_days,
                max_days=args.max_days,
                max_raw_mib=args.max_raw_mib,
                min_usable_baseline_rows=args.min_usable_baseline_rows,
                allow_revision=args.allow_revision,
                selection_policy=args.selection_policy,
            )
    except Exception as exc:
        print(f"PROCESSING PLAN: STOP ({type(exc).__name__}: {str(exc)[:200]})", file=sys.stderr)
        return 2

    if args.plan_json:
        args.plan_json.parent.mkdir(parents=True, exist_ok=True)
        args.plan_json.write_text(json.dumps(plan, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    if args.decisions_csv:
        write_decisions_csv(plan, args.decisions_csv)
    if args.github_output:
        write_github_outputs(plan, args.github_output)

    print(
        f"PROCESSING PLAN: {plan['overall_status']} "
        f"(should_run={plan['should_run']}, counts={json.dumps(plan['counts'], sort_keys=True)})"
    )
    if plan["selected_batch"]:
        b = plan["selected_batch"]
        print(
            f"SELECTED BATCH: day={b['day_utc']} region={b['era5_region']} "
            f"firms={b['firms_product']} est_bytes={b['estimated_download_bytes']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
