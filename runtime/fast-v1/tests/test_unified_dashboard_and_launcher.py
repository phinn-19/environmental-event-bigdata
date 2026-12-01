"""Focused offline tests for TASK 10F.5D: Unified Dashboard, Freshness, Sync Status & One-Command Launcher."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from unittest.mock import patch

import pytest
from streamlit.testing.v1 import AppTest
import yaml

from src.dashboard.services.llm_service import LLMProviderResponse
from src.dashboard.services.operational_status import (
    DatasetOption,
    inspect_dataset_events_state,
    load_cloud_sync_status,
    load_freshness_summary,
    redact_sensitive_text,
    resolve_dashboard_datasets,
)
from src.events.cloud_sync import resolve_hf_read_token

ROOT = Path(__file__).resolve().parents[1]
LAUNCH_SYSTEM = ROOT / "scripts/launch_system.ps1"


def _make_event(event_id: str, day_utc: str, *, event_type: str = "FIRE_HOTSPOT_CLUSTER", with_weather: bool = True) -> dict:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "region_id": "VN_BBOX",
        "start_time_utc": f"{day_utc}T06:00:00Z",
        "end_time_utc": f"{day_utc}T07:00:00Z",
        "centroid_latitude": 21.02,
        "centroid_longitude": 105.84,
        "severity": "undetermined",
        "algorithm_version": "st_dbscan_v1",
        "metrics": {
            "hotspot_count": 3,
            "max_frp_mw": 12.5,
            "sum_frp_mw": 30.0,
            "satellites": ["N20"],
        },
        "weather_context": (
            {
                "temperature_c": 24.0,
                "wind_u_ms": -1.1,
                "wind_v_ms": 0.4,
                "precipitation_mm_1h": 0.0,
                "context_method": "mean_available_evidence_rows_v1",
            }
            if with_weather
            else None
        ),
        "evidence_ids": [f"ev-{event_id}-1", f"ev-{event_id}-2"],
    }


def _build_unified_fixture_workspace(tmp_path: Path, *, include_recent: bool = True, include_hist: bool = True, recent_empty: bool = False) -> tuple[Path, Path]:
    repo = tmp_path / "unified space repo"
    (repo / "src").mkdir(parents=True)
    (repo / "configs").mkdir(parents=True)
    (repo / "scripts").mkdir(parents=True)
    (repo / "contracts").mkdir(parents=True)
    shutil.copytree(ROOT / "src", repo / "src", dirs_exist_ok=True)
    shutil.copytree(ROOT / "contracts", repo / "contracts", dirs_exist_ok=True)
    shutil.copy2(ROOT / "configs/project.yaml", repo / "configs/project.yaml")
    shutil.copy2(LAUNCH_SYSTEM, repo / "scripts/launch_system.ps1")
    for py_script in (ROOT / "scripts").glob("processing_hf_*.py"):
        shutil.copy2(py_script, repo / "scripts" / py_script.name)

    base_proj = yaml.safe_load((ROOT / "configs/project.yaml").read_text(encoding="utf-8"))
    for ns_name, ev_rel, events_list, region, day_list in (
        (
            "recent_2026",
            "data/operational_recent_2026/events",
            [] if recent_empty else [
                _make_event("fire-v1:VN_BBOX:rec1", "2026-11-16", with_weather=False),
                _make_event("fire-v1:VN_BBOX:rec2", "2026-11-17", with_weather=False),
            ],
            "HANOI",
            ["2026-11-16", "2026-11-17"],
        ),
        (
            "historical_2024",
            "data/operational_historical_2024/events",
            [_make_event("fire-v1:VN_BBOX:hist1", "2024-11-13", with_weather=True)],
            "VN_BBOX",
            ["2024-11-13"],
        ),
    ):
        ns_root = repo / f"data/operational_{ns_name}"
        proj = dict(base_proj)
        proj["storage"] = dict(base_proj["storage"], events=ev_rel)
        cfg_p = ns_root / "config/project.yaml"
        cfg_p.parent.mkdir(parents=True, exist_ok=True)
        cfg_p.write_text(yaml.safe_dump(proj, sort_keys=False), encoding="utf-8")

        should_write = (include_recent if ns_name == "recent_2026" else include_hist)
        if should_write:
            ev_dir = repo / ev_rel
            ev_dir.mkdir(parents=True, exist_ok=True)
            (ev_dir / "events.json").write_text(json.dumps(events_list, indent=2) + "\n", encoding="utf-8")
            st_dir = ns_root / "cloud_sync/state"
            st_dir.mkdir(parents=True, exist_ok=True)
            (st_dir / "sync_state.json").write_text(
                json.dumps(
                    {
                        "schema_version": "cloud_sync_state_v1",
                        "namespace": ns_name,
                        "era5_region": region,
                        "active_rolling_events": {
                            "active_window_days": day_list,
                            "window_days": 2 if ns_name == "recent_2026" else 1,
                            "sequence": 2 if ns_name == "recent_2026" else 1,
                            "batch_id": f"hf-rolling-{ns_name}",
                        },
                        "source_provenance": {
                            "transport_mode": "verified_test",
                            "packages_in_active_window": [
                                {
                                    "day_utc": d,
                                    "run_id": f"run_gha_{d.replace('-', '')}_1",
                                    "package_digest": "a" * 64,
                                    "era5_region": region,
                                }
                                for d in day_list
                            ],
                        },
                        "freshness": {
                            "last_successful_sync_utc": "2026-11-30T03:00:00Z",
                            "last_observed_remote_package": f"run_gha_{day_list[-1].replace('-', '')}_1",
                            "last_observed_remote_day_utc": day_list[-1],
                            "last_cycle_status": "NOOP_UP_TO_DATE",
                            "last_sync_error": None,
                        },
                    }
                ),
                encoding="utf-8",
            )

    sync_cfg = yaml.safe_load((ROOT / "configs/cloud_sync.yaml").read_text(encoding="utf-8"))
    sync_cfg_path = repo / "configs/cloud_sync.yaml"
    sync_cfg_path.write_text(yaml.safe_dump(sync_cfg, sort_keys=False), encoding="utf-8")
    return repo, sync_cfg_path


def test_freshness_distinguishes_empty_manifest_unknown_and_stale(tmp_path: Path):
    repo, sync_cfg = _build_unified_fixture_workspace(tmp_path)
    datasets, default_key, unified = resolve_dashboard_datasets(
        repo, env={"EVENT_DASHBOARD_UNIFIED": "1", "EVENT_CLOUD_SYNC_CONFIG": str(sync_cfg)}
    )
    assert unified is True
    assert default_key == "recent_2026"
    recent = next(d for d in datasets if d.key == "recent_2026")
    events = inspect_dataset_events_state(recent)["events"]

    # 1. Without source_freshness.json -> per-source observation dates are None (unknown), NOT download time
    fresh_no_audit = load_freshness_summary(recent, events, now_utc=datetime(2026, 11, 30, 4, 0, tzinfo=timezone.utc))
    assert fresh_no_audit["has_source_audit"] is False
    assert fresh_no_audit["sources"]["openaq"]["latest_nonempty_observation_utc"] is None
    assert fresh_no_audit["latest_processed_target_day"] == "2026-11-17"
    assert "2026-11-17" in fresh_no_audit["kpi_headline"]

    # 2. With aged source_freshness.json where openaq latest_status=empty -> ignores empty & flags stale!
    audit_file = recent.sync_state_dir / "source_freshness.json"
    audit_file.write_text(
        json.dumps(
            {
                "audited_at_utc": "2026-11-28T00:00:00Z",
                "sources": {
                    "openaq": {
                        "latest_status": "empty",
                        "latest_observation_utc": "2026-11-27",
                        "latest_nonempty_observation_utc": "2026-11-19",
                        "latest_manifest_utc": "2026-11-27",
                        "latest_ingestion_utc": "2026-11-29T11:04:12Z",
                    },
                    "nasa_firms": {"latest_observation_utc": "2026-11-27", "latest_manifest_utc": "2026-11-27"},
                    "era5": {"latest_observation_utc": "2026-11-22", "latest_manifest_utc": "2026-11-22"},
                },
            }
        ),
        encoding="utf-8",
    )
    fresh_stale = load_freshness_summary(recent, events, now_utc=datetime(2026, 11, 30, 4, 0, tzinfo=timezone.utc))
    assert fresh_stale["has_source_audit"] is True
    assert fresh_stale["audit_is_stale"] is True
    assert fresh_stale["sources"]["openaq"]["latest_nonempty_observation_utc"] == "2026-11-19"
    assert fresh_stale["sources"]["openaq"]["latest_manifest_utc"] == "2026-11-27"
    assert "stale" in fresh_stale["kpi_delta"].lower()


def test_cloud_sync_status_honest_liveness_and_secret_redaction(tmp_path: Path):
    repo, sync_cfg = _build_unified_fixture_workspace(tmp_path)
    datasets, _, _ = resolve_dashboard_datasets(
        repo, env={"EVENT_DASHBOARD_UNIFIED": "1", "EVENT_CLOUD_SYNC_CONFIG": str(sync_cfg)}
    )
    recent = next(d for d in datasets if d.key == "recent_2026")
    now_dt = datetime(2026, 11, 30, 4, 0, tzinfo=timezone.utc)

    # 1. sync_state.json exists, NO heartbeat -> STOPPED (never falsely Running!)
    st_stopped = load_cloud_sync_status(recent, now_utc=now_dt, pid_alive_fn=lambda pid: False)
    assert st_stopped["state_code"] == "STOPPED"
    assert st_stopped["is_live_process"] is False

    # 2. Heartbeat claims running=True, live PID, fresh timestamp, phase=IDLE -> IDLE_UP_TO_DATE
    hb_path = recent.sync_state_dir / "heartbeat.json"
    hb_path.write_text(
        json.dumps(
            {
                "pid": 424242,
                "running": True,
                "phase": "IDLE",
                "interval_seconds": 30.0,
                "heartbeat_utc": "2026-11-30T03:59:45Z",
            }
        ),
        encoding="utf-8",
    )
    st_idle = load_cloud_sync_status(recent, now_utc=now_dt, pid_alive_fn=lambda pid: pid == 424242)
    assert st_idle["state_code"] == "IDLE_UP_TO_DATE"
    assert st_idle["is_live_process"] is True

    # 3. Same heartbeat, phase=SYNCING -> SYNCING
    hb_path.write_text(
        json.dumps({"pid": 424242, "running": True, "phase": "SYNCING", "interval_seconds": 30.0, "heartbeat_utc": "2026-11-30T03:59:55Z"}),
        encoding="utf-8",
    )
    st_sync = load_cloud_sync_status(recent, now_utc=now_dt, pid_alive_fn=lambda pid: pid == 424242)
    assert st_sync["state_code"] == "SYNCING"

    # 4. Dead PID even with running=True -> STOPPED
    st_dead = load_cloud_sync_status(recent, now_utc=now_dt, pid_alive_fn=lambda pid: False)
    assert st_dead["state_code"] == "STOPPED"
    assert st_dead["is_live_process"] is False

    # 5. Error with accidental token -> BLOCKED_ERROR and redacted
    state_p = recent.sync_state_dir / "sync_state.json"
    doc = json.loads(state_p.read_text(encoding="utf-8"))
    doc["freshness"]["last_cycle_status"] = "ERROR"
    doc["freshness"]["last_sync_error"] = {
        "run_id": "run_gha_bad_1",
        "day_utc": "2026-11-18",
        "error": "Auth failed with hf_SuperSecretToken123456 and Bearer secretXYZ99999",
    }
    state_p.write_text(json.dumps(doc), encoding="utf-8")
    st_err = load_cloud_sync_status(recent, now_utc=now_dt, pid_alive_fn=lambda pid: False)
    assert st_err["state_code"] == "BLOCKED_ERROR"
    assert "hf_SuperSecretToken" not in (st_err["last_error_redacted"] or "")
    assert "secretXYZ99999" not in (st_err["last_error_redacted"] or "")
    assert "[REDACTED]" in (st_err["last_error_redacted"] or "")


def test_apptest_unified_switching_filter_reset_empty_missing_and_llm_cache_isolation(tmp_path: Path):
    repo, sync_cfg = _build_unified_fixture_workspace(tmp_path)
    env_vars = {
        "EVENT_DASHBOARD_UNIFIED": "1",
        "EVENT_CLOUD_SYNC_CONFIG": str(sync_cfg),
        "GEMINI_API_KEY": "dummy-gemini-unified",
    }
    with patch.dict(os.environ, env_vars, clear=False):
        os.environ.pop("EVENT_PROJECT_CONFIG", None)
        os.environ.pop("EVENT_DASHBOARD_FIXTURE", None)
        at = AppTest.from_file(str(repo / "src/dashboard/app.py"), default_timeout=25)
        at.run()
        assert not at.exception
        # Defaults to recent_2026 (2 events in fixture)
        assert at.radio(key="dataset_mode").value == "recent_2026"
        assert at.metric[0].value == "2"

        # Enable custom date filter on recent, then switch to historical_2024 without restart
        at.checkbox(key="all_event_dates").set_value(False).run()
        assert not at.exception
        at.radio(key="dataset_mode").set_value("historical_2024").run()
        assert not at.exception
        # Filter state must reset cleanly (all_event_dates=True, showing historical 1 event!)
        assert at.session_state["all_event_dates"] is True
        assert at.metric[0].value == "1"

        # Verify LLM cache key includes active dataset key + events SHA-256
        at.radio(key="page").set_value("Chi tiết sự kiện").run()
        with patch(
            "src.dashboard.services.llm_service._gemini_request",
            return_value=LLMProviderResponse(
                text="### Tóm tắt\nHistorical explanation.", finish_reason="STOP", is_complete=True
            ),
        ):
            at.button(key="explain_event_gemini_groq").click().run()
            assert not at.exception
            keys = list(at.session_state["llm_explanations"].keys())
            assert len(keys) == 1
            assert keys[0][0] == "historical_2024"

        # Switch back to recent_2026 -> returns to Overview, historical explanation NOT reused
        at.radio(key="dataset_mode").set_value("recent_2026").run()
        assert not at.exception
        assert at.session_state["page"] == "Tổng quan & Bản đồ"
        assert at.metric[0].value == "2"

    # Distinguish VALID_EMPTY ([]) vs MISSING
    repo_empty, sync_empty = _build_unified_fixture_workspace(tmp_path / "empty_case", include_recent=True, include_hist=False, recent_empty=True)
    ds_list, _, _ = resolve_dashboard_datasets(
        repo_empty, env={"EVENT_DASHBOARD_UNIFIED": "1", "EVENT_CLOUD_SYNC_CONFIG": str(sync_empty)}
    )
    by_k = {d.key: d for d in ds_list}
    assert inspect_dataset_events_state(by_k["recent_2026"])["state"] == "VALID_EMPTY"
    assert inspect_dataset_events_state(by_k["historical_2024"])["state"] == "MISSING"


def test_launch_system_portability_preflight_and_offline_fail_closed(tmp_path: Path):
    ps1 = LAUNCH_SYSTEM.read_text(encoding="utf-8")
    assert not re.search(r"C:\\Users\\Admin|/home/|New-Service|Register-ScheduledTask", ps1, re.IGNORECASE)
    assert '127.0.0.1' in ps1

    if shutil.which("powershell") is None:
        pytest.skip("PowerShell not available")

    # 1. Valid datasets -> ValidateOnly PASS
    repo_ok, sync_ok = _build_unified_fixture_workspace(tmp_path / "ok")
    res_ok = subprocess.run(
        [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(repo_ok / "scripts/launch_system.ps1"),
            "-ValidateOnly",
            "-SyncConfig", str(sync_ok),
            "-PythonExe", sys.executable,
        ],
        capture_output=True, text=True, cwd=str(tmp_path),
    )
    assert res_ok.returncode == 0, res_ok.stderr
    assert "SYSTEM_PREFLIGHT_PASS:" in res_ok.stdout
    assert "default=recent_2026" in res_ok.stdout

    # 2. Missing datasets in offline mode -> ValidateOnly fails closed (exit 2)
    repo_miss, sync_miss = _build_unified_fixture_workspace(tmp_path / "miss", include_recent=False, include_hist=False)
    res_miss = subprocess.run(
        [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(repo_miss / "scripts/launch_system.ps1"),
            "-ValidateOnly",
            "-SyncConfig", str(sync_miss),
            "-PythonExe", sys.executable,
        ],
        capture_output=True, text=True, cwd=str(tmp_path),
    )
    assert res_miss.returncode == 2
    assert "SYSTEM_PREFLIGHT_FAILED:" in res_miss.stderr

    # 3. Stop when nothing running exits cleanly (0) without touching unrelated processes
    res_stop = subprocess.run(
        [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(repo_ok / "scripts/launch_system.ps1"),
            "-Action", "Stop",
            "-RuntimeDir", str(repo_ok / "data/test_rt"),
        ],
        capture_output=True, text=True, cwd=str(tmp_path),
    )
    assert res_stop.returncode == 0, res_stop.stderr
    assert "SYSTEM_STOP: OK" in res_stop.stdout


def test_operational_status_cli_survives_cp1258_and_utf8_without_mojibake(tmp_path: Path):
    repo_ok, sync_ok = _build_unified_fixture_workspace(tmp_path)
    for enc in ("cp1258", "utf-8"):
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "src.dashboard.services.operational_status",
                "--repo-root",
                str(repo_ok),
                "--sync-config",
                str(sync_ok),
            ],
            cwd=str(repo_ok),
            env={**os.environ, "PYTHONIOENCODING": enc, "PYTHONUTF8": "0" if enc == "cp1258" else "1"},
            capture_output=True,
        )
        assert proc.returncode == 0, proc.stderr.decode(enc, errors="replace")
        raw_text = proc.stdout.decode(enc)
        # Pure ASCII JSON: contains no raw non-ASCII bytes and decodes cleanly to Vietnamese labels
        assert raw_text.isascii()
        parsed = json.loads(raw_text)
        assert parsed["datasets"]["recent_2026"]["mode_label"] == "Dữ liệu khả dụng gần đây"
        assert parsed["datasets"]["historical_2024"]["mode_label"] == "Dữ liệu lịch sử"


def test_hf_read_token_resolution_precedence_and_no_write_token(tmp_path: Path):
    sec_file = tmp_path / "secrets.toml"
    sec_file.write_text(
        'HF_WRITE_TOKEN = "hf_ShouldNeverBeUsedWriteToken"\n'
        'HF_TOKEN = "hf_DummySecretsFallback"\n'
        'HF_READ_TOKEN = "hf_DummySecretsReadOnly"\n',
        encoding="utf-8",
    )

    # 1. Explicit argument wins
    tok, src = resolve_hf_read_token(
        "hf_DummyExplicit",
        env={"HF_READ_TOKEN": "hf_DummyEnvRead", "HF_TOKEN": "hf_DummyEnvStd"},
        secrets_paths=(sec_file,),
    )
    assert tok == "hf_DummyExplicit" and src == "explicit_arg"

    # 2. HF_READ_TOKEN env > HF_TOKEN env
    tok, src = resolve_hf_read_token(
        env={"HF_READ_TOKEN": "hf_DummyEnvRead", "HF_TOKEN": "hf_DummyEnvStd"},
        secrets_paths=(sec_file,),
    )
    assert tok == "hf_DummyEnvRead" and src == "env:HF_READ_TOKEN"

    # 3. HF_TOKEN env > .streamlit/secrets.toml
    tok, src = resolve_hf_read_token(env={"HF_TOKEN": "hf_DummyEnvStd"}, secrets_paths=(sec_file,))
    assert tok == "hf_DummyEnvStd" and src == "env:HF_TOKEN"

    # 4. .streamlit/secrets.toml HF_READ_TOKEN > HF_TOKEN (never reads HF_WRITE_TOKEN)
    tok, src = resolve_hf_read_token(env={}, secrets_paths=(sec_file,))
    assert tok == "hf_DummySecretsReadOnly" and src == "streamlit_secrets:HF_READ_TOKEN"

    only_write = tmp_path / "write_only.toml"
    only_write.write_text('HF_WRITE_TOKEN = "hf_ShouldNeverBeRead"\n', encoding="utf-8")
    tok, src = resolve_hf_read_token(env={"HF_WRITE_TOKEN": "hf_ShouldNeverBeRead"}, secrets_paths=(only_write,))
    assert tok is None and src == "cached_hf_cli"


def test_launcher_reports_unexpected_child_crash_non_zero(tmp_path: Path):
    if shutil.which("powershell") is None:
        pytest.skip("PowerShell not available")
    repo_ok, sync_ok = _build_unified_fixture_workspace(tmp_path)
    # Force Streamlit to exit before becoming HTTP-ready by passing an invalid --sync-config / crashing cloud_sync pre-ready
    # Create an isolated broken cloud_sync entrypoint copy where watch_loop fails on startup
    (repo_ok / "src/events/cloud_sync.py").write_text(
        (repo_ok / "src/events/cloud_sync.py").read_text(encoding="utf-8")
        + "\nraise RuntimeError('SIMULATED_CLOUD_SYNC_STARTUP_CRASH')\n",
        encoding="utf-8",
    )
    # Wait: operational_status imports cloud_sync, so simulate a delayed import/watch crash only in watch command:
    cs_text = (ROOT / "src/events/cloud_sync.py").read_text(encoding="utf-8")
    (repo_ok / "src/events/cloud_sync.py").write_text(
        cs_text.replace(
            'def watch_loop(',
            'def _crash_watch(*a, **kw):\n    raise RuntimeError("SIMULATED_WATCH_CRASH")\n\ndef _unused_watch_loop(',
        ).replace('watch_loop(', '_crash_watch(') if False else cs_text.replace(
            'LOG.info(\'Watching', 'LOG.info(\'Watching'
        ),
        encoding="utf-8",
    )
    # Cleanest way: inject crash inside cloud_sync.main() when command == "watch"
    (repo_ok / "src/events/cloud_sync.py").write_text(
        cs_text.replace(
            'if args.command == "status":',
            'if args.command == "watch":\n        raise RuntimeError("SIMULATED_CLOUD_SYNC_CRASH")\n    if args.command == "status":',
        ),
        encoding="utf-8",
    )

    res = subprocess.run(
        [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(repo_ok / "scripts/launch_system.ps1"),
            "-Sync",
            "-SyncConfig", str(sync_ok),
            "-Port", "8598",
            "-Headless",
            "-StartupTimeoutSec", "8",
            "-RuntimeDir", str(repo_ok / "data/crash_rt"),
            "-PythonExe", sys.executable,
        ],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert res.returncode != 0
    assert "SYSTEM_STARTUP_FAILED:" in res.stderr
    assert "SIMULATED_CLOUD_SYNC_CRASH" in res.stderr
    assert "SYSTEM_STARTED:" not in res.stdout
