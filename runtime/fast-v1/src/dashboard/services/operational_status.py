"""Read-only operational status, freshness provenance, and dataset routing for Dashboard.

Zero network calls, zero provider API calls, zero credential reads or logs.
Reuses configs/cloud_sync.yaml namespaces, sync_state.json, heartbeat.json,
adapter ledger.json, and Event Pipeline checkpoint.json cleanly.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
from typing import Any

from src.common.validation import read_json, validate_config, validate_events
from src.events.cloud_sync import NamespaceSpec, load_sync_config
from src.events.handoff import sha


SECRET_PATTERNS = (
    re.compile(r"hf_[A-Za-z0-9]{8,}"),
    re.compile(r"AIza[0-9A-Za-z_-]{16,}"),
    re.compile(r"gsk_[A-Za-z0-9]{16,}"),
    re.compile(r"ghp_[A-Za-z0-9]{16,}"),
    re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._\-+/=]{8,}"),
    re.compile(r"(?i)((?:token|api_key|apikey|secret|password)\s*[=:]\s*)[^\s,;\"']+"),
)

SYNC_STATE_LABELS = {
    "RUNNING": "Đang chạy (Running)",
    "IDLE_UP_TO_DATE": "Đang chạy · Đã đồng bộ (Idle / Up to date)",
    "SYNCING": "Đang đồng bộ (Syncing)",
    "WAITING_FOR_DATA": "Đang chờ dữ liệu nguồn (Waiting for data)",
    "BLOCKED_ERROR": "Bị chặn / Lỗi (Blocked / Error)",
    "STOPPED": "Đã dừng (Stopped)",
    "UNKNOWN": "Chưa xác minh (Unknown)",
}


@dataclass(frozen=True)
class DatasetOption:
    key: str
    mode_label: str
    short_label: str
    description: str
    era5_region: str
    min_day_utc: str | None
    max_day_utc: str | None
    window_days: int | None
    project_config: Path
    events_file: Path
    events_dir: Path
    adapter_state_dir: Path | None
    sync_state_dir: Path | None
    is_unified_namespace: bool
    is_fixture: bool = False


def redact_sensitive_text(value: str | None) -> str | None:
    if value is None:
        return None
    text = str(value)
    for pat in SECRET_PATTERNS:
        if pat.groups:
            text = pat.sub(r"\1[REDACTED]", text)
        else:
            text = pat.sub("[REDACTED]", text)
    return text


def _parse_utc(value: str | None) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _is_pid_alive(pid: int | None) -> bool:
    if type(pid) is not int or pid <= 0:
        return False
    if os.name == "nt":
        try:
            import ctypes

            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            STILL_ACTIVE = 259
            kernel32 = ctypes.windll.kernel32
            handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
            if not handle:
                return False
            try:
                exit_code = ctypes.c_ulong()
                if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return exit_code.value == STILL_ACTIVE
                return False
            finally:
                kernel32.CloseHandle(handle)
        except Exception:
            return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _safe_read_json(path: Path | None) -> dict[str, Any] | None:
    if path is None or not path.is_file():
        return None
    try:
        doc = read_json(path)
        return doc if isinstance(doc, dict) else None
    except Exception:
        return None


def _dataset_from_namespace(ns: NamespaceSpec) -> DatasetOption:
    if ns.name.startswith("recent"):
        mode_label = "Dữ liệu khả dụng gần đây"
        short_label = f"Gần đây · {ns.era5_region} (rolling {ns.window_days} ngày)"
    elif ns.name.startswith("historical"):
        mode_label = "Dữ liệu lịch sử"
        short_label = f"Lịch sử · {ns.era5_region}"
    else:
        mode_label = ns.name
        short_label = f"{ns.name} · {ns.era5_region}"
    return DatasetOption(
        key=ns.name,
        mode_label=mode_label,
        short_label=short_label,
        description=ns.description,
        era5_region=ns.era5_region,
        min_day_utc=ns.min_day_utc,
        max_day_utc=ns.max_day_utc,
        window_days=ns.window_days,
        project_config=ns.project_config,
        events_file=ns.events_dir / "events.json",
        events_dir=ns.events_dir,
        adapter_state_dir=ns.adapter_state_dir,
        sync_state_dir=ns.sync_state_dir,
        is_unified_namespace=True,
        is_fixture=False,
    )


def resolve_dashboard_datasets(
    repo_root: Path,
    *,
    env: dict[str, str] | os._Environ[str] | None = None,
) -> tuple[list[DatasetOption], str, bool]:
    """Resolve available datasets and default key while preserving EVENT_PROJECT_CONFIG compatibility.

    Returns (datasets, default_key, unified_mode_active).
    """
    env_map = os.environ if env is None else env
    is_fixture = env_map.get("EVENT_DASHBOARD_FIXTURE") == "1"
    explicit_cfg = (env_map.get("EVENT_PROJECT_CONFIG") or "").strip()
    explicit_sync_cfg = (env_map.get("EVENT_CLOUD_SYNC_CONFIG") or "").strip()
    force_unified = env_map.get("EVENT_DASHBOARD_UNIFIED") == "1"
    requested_default = (env_map.get("EVENT_DEFAULT_DATASET") or "").strip()

    # 1. Explicit synthetic fixture mode or explicit single EVENT_PROJECT_CONFIG (unless unified forced)
    if is_fixture or (explicit_cfg and not force_unified and not explicit_sync_cfg):
        cfg_rel = explicit_cfg or "configs/project.yaml"
        cfg_path = (repo_root / cfg_rel).resolve() if not Path(cfg_rel).is_absolute() else Path(cfg_rel).resolve()
        cfg = validate_config(cfg_path)
        events_dir = (repo_root / cfg["storage"]["events"]).resolve()
        events_file = (
            (repo_root / cfg["storage"]["demo"] / "events_synthetic_pipeline.json").resolve()
            if is_fixture
            else events_dir / "events.json"
        )
        # Detect sibling operational dirs if present (read-only provenance discovery)
        parent = events_dir.parent
        adapter_dir = (parent / "adapter_state") if (parent / "adapter_state").is_dir() else None
        sync_dir = (parent / "cloud_sync" / "state") if (parent / "cloud_sync" / "state").is_dir() else None
        opt = DatasetOption(
            key="explicit_config",
            mode_label="Cấu hình chỉ định" if not is_fixture else "Dữ liệu giả lập (Fixture)",
            short_label=cfg_path.name,
            description=f"Explicit config: {cfg_path}",
            era5_region=cfg.get("integration", {}).get("region_id", "VN_BBOX"),
            min_day_utc=None,
            max_day_utc=None,
            window_days=None,
            project_config=cfg_path,
            events_file=events_file,
            events_dir=events_dir,
            adapter_state_dir=adapter_dir,
            sync_state_dir=sync_dir,
            is_unified_namespace=False,
            is_fixture=is_fixture,
        )
        return [opt], opt.key, False

    # 2. Unified mode via configs/cloud_sync.yaml (or EVENT_CLOUD_SYNC_CONFIG)
    sync_cfg_path = (
        Path(explicit_sync_cfg).resolve()
        if explicit_sync_cfg and Path(explicit_sync_cfg).is_absolute()
        else (repo_root / (explicit_sync_cfg or "configs/cloud_sync.yaml")).resolve()
    )
    if sync_cfg_path.is_file():
        try:
            sync_cfg = load_sync_config(sync_cfg_path, repo_root=repo_root)
            options = [_dataset_from_namespace(ns) for ns in sync_cfg.namespaces if ns.enabled]
            # Order Recent first so UI defaults to recent verified dataset
            options.sort(key=lambda o: (0 if o.key.startswith("recent") else 1, o.key))
            any_valid = any(o.events_file.is_file() for o in options)
            if options and (force_unified or explicit_sync_cfg or any_valid):
                if requested_default and any(o.key == requested_default for o in options):
                    default_key = requested_default
                else:
                    valid_recent = next((o.key for o in options if o.key.startswith("recent") and o.events_file.is_file()), None)
                    first_valid = next((o.key for o in options if o.events_file.is_file()), None)
                    default_key = valid_recent or first_valid or options[0].key
                return options, default_key, True
        except Exception:
            pass

    # 3. Fallback to default configs/project.yaml (preserving legacy missing-file guidance)
    cfg_path = (repo_root / "configs/project.yaml").resolve()
    cfg = validate_config(cfg_path)
    events_dir = (repo_root / cfg["storage"]["events"]).resolve()
    opt = DatasetOption(
        key="default_config",
        mode_label="Dữ liệu mặc định",
        short_label="configs/project.yaml",
        description="Default project.yaml configuration",
        era5_region=cfg.get("integration", {}).get("region_id", "VN_BBOX"),
        min_day_utc=None,
        max_day_utc=None,
        window_days=None,
        project_config=cfg_path,
        events_file=events_dir / "events.json",
        events_dir=events_dir,
        adapter_state_dir=None,
        sync_state_dir=None,
        is_unified_namespace=False,
        is_fixture=False,
    )
    return [opt], opt.key, False


def inspect_dataset_events_state(dataset: DatasetOption) -> dict[str, Any]:
    """Distinguish MISSING vs VALID_EMPTY vs VALID_NONEMPTY vs INVALID without synthetic fallback."""
    if not dataset.events_file.is_file():
        return {
            "state": "MISSING",
            "events": [],
            "event_count": 0,
            "events_sha256": None,
            "error": f"Chưa tìm thấy {dataset.events_file}.",
        }
    try:
        events = read_json(dataset.events_file)
        validate_events(events)
        return {
            "state": "VALID_EMPTY" if len(events) == 0 else "VALID_NONEMPTY",
            "events": events,
            "event_count": len(events),
            "events_sha256": sha(dataset.events_file),
            "error": None,
        }
    except Exception as exc:
        return {
            "state": "INVALID",
            "events": [],
            "event_count": 0,
            "events_sha256": None,
            "error": redact_sensitive_text(f"{type(exc).__name__}: {exc}"),
        }


def load_cloud_sync_status(
    dataset: DatasetOption,
    *,
    now_utc: datetime | None = None,
    pid_alive_fn=None,
) -> dict[str, Any]:
    """Compute honest Cloud Sync runtime status (never assumes Running from sync_state.json alone)."""
    now_dt = now_utc or datetime.now(timezone.utc)
    check_alive = pid_alive_fn or _is_pid_alive

    sync_state = _safe_read_json(dataset.sync_state_dir / "sync_state.json" if dataset.sync_state_dir else None)
    heartbeat = _safe_read_json(dataset.sync_state_dir / "heartbeat.json" if dataset.sync_state_dir else None)
    ledger = _safe_read_json(dataset.adapter_state_dir / "ledger.json" if dataset.adapter_state_dir else None)
    ckpt = _safe_read_json(dataset.events_dir / "checkpoint.json")

    freshness_block = (sync_state or {}).get("freshness") or {}
    prov_block = (sync_state or {}).get("source_provenance") or {}
    active_block = (sync_state or {}).get("active_rolling_events") or {}

    # Live process check requires ALL three: heartbeat.running==True, live OS PID, and fresh timestamp
    hb_pid = (heartbeat or {}).get("pid")
    hb_running = bool((heartbeat or {}).get("running"))
    hb_phase = str((heartbeat or {}).get("phase") or "").upper()
    hb_interval = float((heartbeat or {}).get("interval_seconds") or 60.0)
    hb_dt = _parse_utc((heartbeat or {}).get("heartbeat_utc"))
    max_hb_age = max(hb_interval * 3.0, 120.0)
    hb_fresh = hb_dt is not None and (now_dt - hb_dt).total_seconds() <= max_hb_age
    is_live = bool(hb_running and check_alive(hb_pid) and hb_fresh)

    last_cycle_status = str(freshness_block.get("last_cycle_status") or "").upper()
    raw_err = freshness_block.get("last_sync_error")
    if isinstance(raw_err, dict):
        err_text = f"{raw_err.get('run_id', '')} ({raw_err.get('day_utc', '')}): {raw_err.get('error', '')}".strip(": ")
    elif isinstance(raw_err, str) and raw_err.strip():
        err_text = raw_err.strip()
    elif heartbeat and heartbeat.get("last_error"):
        err_text = str(heartbeat["last_error"])
    else:
        err_text = None
    last_error_redacted = redact_sensitive_text(err_text)

    if is_live:
        if hb_phase == "SYNCING":
            state_code = "SYNCING"
        elif hb_phase in ("BLOCKED_ERROR", "ERROR") or last_cycle_status in ("ERROR", "BLOCKED"):
            state_code = "BLOCKED_ERROR"
        elif last_cycle_status in ("WAIT_FOR_DATA", "PLAN_WAIT"):
            state_code = "WAITING_FOR_DATA"
        elif last_cycle_status in ("NOOP_UP_TO_DATE", "SYNCED", "PLAN_UP_TO_DATE") or hb_phase == "IDLE":
            state_code = "IDLE_UP_TO_DATE"
        else:
            state_code = "RUNNING"
    else:
        if last_cycle_status in ("ERROR", "BLOCKED") and last_error_redacted:
            state_code = "BLOCKED_ERROR"
        elif sync_state is not None or heartbeat is not None:
            state_code = "STOPPED"
        else:
            state_code = "UNKNOWN"

    # Package provenance from sync_state or fallback to adapter ledger
    packages_active = list(prov_block.get("packages_in_active_window") or [])
    if not packages_active and isinstance(ledger, dict):
        for d in ledger.get("active_window") or []:
            rec = (ledger.get("days") or {}).get(d)
            if isinstance(rec, dict):
                packages_active.append(
                    {
                        "day_utc": d,
                        "run_id": rec.get("run_id"),
                        "package_digest": rec.get("package_digest"),
                        "git_commit": rec.get("git_commit"),
                        "era5_region": rec.get("era5_region"),
                        "firms_preferred_product": rec.get("firms_preferred_product"),
                    }
                )

    active_window_days = list(
        active_block.get("active_window_days")
        or (ledger.get("active_window") if isinstance(ledger, dict) else [])
        or []
    )
    last_seq = (
        ckpt.get("sequence")
        if isinstance(ckpt, dict) and isinstance(ckpt.get("sequence"), int)
        else (active_block.get("sequence") or (ledger.get("last_sequence") if isinstance(ledger, dict) else None))
    )

    return {
        "state_code": state_code,
        "state_label": SYNC_STATE_LABELS[state_code],
        "is_live_process": is_live,
        "pid": hb_pid if is_live else None,
        "heartbeat_utc": (heartbeat or {}).get("heartbeat_utc"),
        "heartbeat_is_fresh": hb_fresh,
        "last_poll_utc": freshness_block.get("last_poll_utc"),
        "last_successful_sync_utc": freshness_block.get("last_successful_sync_utc"),
        "last_discovered_package": freshness_block.get("last_observed_remote_package")
        or (packages_active[-1].get("run_id") if packages_active else None),
        "last_observed_remote_day_utc": freshness_block.get("last_observed_remote_day_utc")
        or (active_window_days[-1] if active_window_days else None),
        "active_namespace": dataset.key,
        "active_window_days": active_window_days,
        "window_days": dataset.window_days,
        "last_verified_sequence": last_seq,
        "batch_id": (ckpt or {}).get("batch_id") or active_block.get("batch_id"),
        "packages_in_active_window": packages_active,
        "last_error_redacted": last_error_redacted,
        "transport_mode": prov_block.get("transport_mode") or (heartbeat or {}).get("transport_mode") or "offline_saved_data",
    }


def load_freshness_summary(
    dataset: DatasetOption,
    events: list[dict[str, Any]],
    *,
    now_utc: datetime | None = None,
    stale_after_hours: float = 24.0,
) -> dict[str, Any]:
    """Build provenance-backed freshness summary without ever treating download/mtime as observation time."""
    now_dt = now_utc or datetime.now(timezone.utc)
    sync_status = load_cloud_sync_status(dataset, now_utc=now_dt)
    ckpt = _safe_read_json(dataset.events_dir / "checkpoint.json")
    # Optional read-only source audit snapshot (produced by offline planner or read-only audit; never live API)
    source_audit = _safe_read_json(dataset.sync_state_dir / "source_freshness.json" if dataset.sync_state_dir else None)
    if source_audit is None:
        source_audit = _safe_read_json(dataset.events_dir / "source_freshness.json")

    audit_ts = (source_audit or {}).get("audited_at_utc")
    audit_dt = _parse_utc(audit_ts)
    audit_age_hours = round((now_dt - audit_dt).total_seconds() / 3600.0, 1) if audit_dt else None
    audit_is_stale = bool(audit_age_hours is not None and audit_age_hours > stale_after_hours)

    raw_sources = (source_audit or {}).get("sources") if isinstance((source_audit or {}).get("sources"), dict) else {}
    sources_out: dict[str, dict[str, Any]] = {}
    for src_key in ("openaq", "nasa_firms", "era5"):
        entry = raw_sources.get(src_key) if isinstance(raw_sources.get(src_key), dict) else {}
        # Never treat status="empty" as valid observation: only read explicit latest_nonempty_observation_utc / latest_observation_utc
        latest_obs = entry.get("latest_observation_utc")
        if entry.get("latest_status") == "empty":
            latest_obs = entry.get("latest_nonempty_observation_utc")
        sources_out[src_key] = {
            "latest_nonempty_observation_utc": latest_obs or None,
            "latest_manifest_utc": entry.get("latest_manifest_utc") or None,
            "latest_ingestion_utc": entry.get("latest_ingestion_utc") or None,
            "note": redact_sensitive_text(entry.get("note")),
        }

    # Latest processed target day comes strictly from package provenance / adapter active window
    active_window = sync_status["active_window_days"]
    latest_processed_day = active_window[-1] if active_window else None
    if latest_processed_day is None and sync_status["packages_in_active_window"]:
        latest_processed_day = max(
            p["day_utc"] for p in sync_status["packages_in_active_window"] if p.get("day_utc")
        )

    event_start = min((e["start_time_utc"][:10] for e in events), default=None)
    event_end = max((e["end_time_utc"][:10] for e in events), default=None)

    era5_region = dataset.era5_region
    if sync_status["packages_in_active_window"]:
        era5_region = sync_status["packages_in_active_window"][-1].get("era5_region") or era5_region

    if era5_region == "HANOI":
        era5_note = "ERA5 phạm vi HANOI (lưới 9 điểm 20.75–21.25°N, 105.5–106.0°E); hotspot ngoài Hà Nội có weather_context=null."
    else:
        era5_note = "ERA5 phạm vi VN_BBOX (toàn Việt Nam, lưới 0.25°)."

    utc_lag_note = (
        "Độ trễ nguồn chuẩn UTC: OpenAQ lag ~2 ngày, NASA FIRMS NRT lag ~2 ngày, "
        "ERA5 CDS reanalysis lag ~7 ngày. Manifest status=empty không được tính là quan trắc mới."
    )

    # Determine honest headline for KPI card (never uses download time as observation time)
    if latest_processed_day:
        kpi_headline = latest_processed_day
        if source_audit and audit_is_stale:
            kpi_delta = f"UTC ({era5_region}) · kiểm kê cũ (stale)"
        elif source_audit:
            kpi_delta = f"UTC · gói xử lý ({era5_region})"
        else:
            kpi_delta = f"UTC ({era5_region}) · nguồn chưa kiểm kê"
    else:
        kpi_headline = "Chưa xác minh"
        kpi_delta = "Không có provenance gói/nguồn"

    return {
        "kpi_headline": kpi_headline,
        "kpi_delta": kpi_delta,
        "has_source_audit": source_audit is not None,
        "audit_timestamp_utc": audit_ts,
        "audit_age_hours": audit_age_hours,
        "audit_is_stale": audit_is_stale,
        "sources": sources_out,
        "latest_processed_target_day": latest_processed_day,
        "latest_successful_local_sync_utc": sync_status["last_successful_sync_utc"],
        "latest_batch_completed_utc": (ckpt or {}).get("completed_at_utc"),
        "dashboard_event_window": {
            "start_day_utc": event_start,
            "end_day_utc": event_end,
            "active_window_days": active_window,
            "window_days": dataset.window_days,
            "is_bounded_rolling_window": dataset.window_days is not None and dataset.window_days > 1,
        },
        "era5_region": era5_region,
        "era5_coverage_note": era5_note,
        "utc_lag_note": utc_lag_note,
    }


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Read-only operational status preflight for Dashboard & Launcher.")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[3])
    parser.add_argument("--sync-config", type=Path, required=True)
    parser.add_argument("--default-dataset", default="")
    args = parser.parse_args(argv)

    repo = args.repo_root.resolve()
    env_overlay = {
        "EVENT_DASHBOARD_UNIFIED": "1",
        "EVENT_CLOUD_SYNC_CONFIG": str(args.sync_config.resolve()),
    }
    if args.default_dataset:
        env_overlay["EVENT_DEFAULT_DATASET"] = args.default_dataset

    datasets, default_key, unified = resolve_dashboard_datasets(repo, env=env_overlay)
    summary: dict[str, Any] = {"unified_mode": unified, "default_dataset": default_key, "datasets": {}}
    valid_count = 0
    for ds in datasets:
        st = inspect_dataset_events_state(ds)
        sync_st = load_cloud_sync_status(ds)
        fresh = load_freshness_summary(ds, st["events"])
        if st["state"] in ("VALID_NONEMPTY", "VALID_EMPTY"):
            valid_count += 1
        summary["datasets"][ds.key] = {
            "mode_label": ds.mode_label,
            "events_state": st["state"],
            "event_count": st["event_count"],
            "events_sha256": st["events_sha256"],
            "era5_region": fresh["era5_region"],
            "latest_processed_target_day": fresh["latest_processed_target_day"],
            "cloud_sync_state": sync_st["state_code"],
            "cloud_sync_live": sync_st["is_live_process"],
            "cloud_sync_pid": sync_st["pid"],
        }
    summary["valid_dataset_count"] = valid_count
    print(json.dumps(summary, indent=2, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

