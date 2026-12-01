"""Offline Dashboard usability, AppTest cache safety, and launcher portability tests."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml
from streamlit.testing.v1 import AppTest

from src.dashboard.services.llm_service import (
    LLMProviderResponse,
)

ROOT = Path(__file__).resolve().parents[1]
LAUNCHER = ROOT / "scripts/launch_dashboard.ps1"


def _make_isolated_fixture_repo(tmp_path: Path, *, write_events: bool = True) -> tuple[Path, Path]:
    repo = tmp_path / "repo with space"
    (repo / "src").mkdir(parents=True)
    (repo / "configs").mkdir(parents=True)
    (repo / "scripts").mkdir(parents=True)
    (repo / "contracts").mkdir(parents=True)
    shutil.copytree(ROOT / "src", repo / "src", dirs_exist_ok=True)
    shutil.copytree(ROOT / "contracts", repo / "contracts", dirs_exist_ok=True)
    shutil.copy2(LAUNCHER, repo / "scripts/launch_dashboard.ps1")

    cfg = yaml.safe_load((ROOT / "configs/project.yaml").read_text(encoding="utf-8"))
    cfg["project"]["fixture_mode"] = False
    cfg_path = repo / "configs/project.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")

    if write_events:
        ev_dir = repo / "data/runs/demo_run/events"
        ev_dir.mkdir(parents=True)
        shutil.copy2(ROOT / "fixtures/events/events_mock.json", ev_dir / "events.json")
        run_cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        run_cfg["storage"]["events"] = "data/runs/demo_run/events"
        run_cfg_path = repo / "data/runs/demo_run/configs/project.dashboard.yaml"
        run_cfg_path.parent.mkdir(parents=True, exist_ok=True)
        run_cfg_path.write_text(yaml.safe_dump(run_cfg, sort_keys=False), encoding="utf-8")
        return repo, run_cfg_path
    return repo, cfg_path


def test_launcher_has_no_hardcoded_machine_or_benchmark_paths():
    txt = LAUNCHER.read_text(encoding="utf-8")
    assert not re.search(r"C:\\Users\\Admin|/home/|prep_20261129|exec_20261129", txt, re.IGNORECASE)
    assert "use_container_width" not in (ROOT / "src/dashboard/app.py").read_text(encoding="utf-8")


@pytest.mark.skipif(shutil.which("powershell") is None, reason="PowerShell required")
def test_launcher_fail_closed_when_events_missing_no_synthetic_fallback(tmp_path):
    repo, cfg_path = _make_isolated_fixture_repo(tmp_path, write_events=False)
    import sys

    res = subprocess.run(
        [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(repo / "scripts/launch_dashboard.ps1"),
            "-ConfigPath", str(cfg_path),
            "-VenvPython", sys.executable,
            "-ValidateOnly",
        ],
        capture_output=True, text=True, cwd=str(repo),
        env={**os.environ, "EVENT_PROJECT_CONFIG": "", "EVENT_DASHBOARD_FIXTURE": ""},
    )
    assert res.returncode == 2
    assert "DASHBOARD_PREFLIGHT_FAILED" in res.stderr
    assert "events.json" in res.stderr
    assert "Synthetic fixtures are NEVER selected automatically" in res.stderr


@pytest.mark.skipif(shutil.which("powershell") is None, reason="PowerShell required")
def test_launcher_list_and_validate_only_portable_in_spaced_path(tmp_path):
    repo, run_cfg = _make_isolated_fixture_repo(tmp_path, write_events=True)
    import sys

    res_list = subprocess.run(
        [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(repo / "scripts/launch_dashboard.ps1"),
            "-VenvPython", sys.executable,
            "-ListAvailableRuns",
        ],
        capture_output=True, text=True, cwd=str(tmp_path),
    )
    assert res_list.returncode == 0, res_list.stderr
    assert "data/runs/demo_run/configs/project.dashboard.yaml" in res_list.stdout

    res_val = subprocess.run(
        [
            "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", str(repo / "scripts/launch_dashboard.ps1"),
            "-ConfigPath", str(run_cfg),
            "-VenvPython", sys.executable,
            "-ValidateOnly",
        ],
        capture_output=True, text=True, cwd=str(tmp_path),
    )
    assert res_val.returncode == 0, res_val.stderr
    assert "DASHBOARD_PREFLIGHT_PASS:" in res_val.stdout
    assert "fixture=False" in res_val.stdout


def test_apptest_missing_default_events_shows_guidance_without_synthetic_fallback():
    with patch.dict(os.environ, {"EVENT_PROJECT_CONFIG": "configs/project.yaml"}, clear=False):
        os.environ.pop("EVENT_DASHBOARD_FIXTURE", None)
        at = AppTest.from_file(str(ROOT / "src/dashboard/app.py"), default_timeout=20)
        at.run()
    assert not at.exception
    warnings_txt = "\n".join(w.value for w in at.warning)
    infos_txt = "\n".join(i.value for i in at.info)
    assert "Đang chờ Event JSON hợp lệ" in warnings_txt
    assert "scripts/launch_dashboard.ps1" in infos_txt
    assert "SYNTHETIC TEST ONLY" not in warnings_txt


def test_apptest_incomplete_llm_response_is_not_cached(tmp_path):
    repo, run_cfg = _make_isolated_fixture_repo(tmp_path, write_events=True)
    with patch.dict(
        os.environ,
        {
            "EVENT_PROJECT_CONFIG": str(run_cfg),
            "GEMINI_API_KEY": "dummy-gemini-apptest",
            "GROQ_API_KEY": "dummy-groq-apptest",
        },
        clear=False,
    ):
        os.environ.pop("EVENT_DASHBOARD_FIXTURE", None)
        at = AppTest.from_file(str(repo / "src/dashboard/app.py"), default_timeout=20)
        at.run()
        assert not at.exception
        at.radio(key="page").set_value("Chi tiết sự kiện").run()

        with patch(
            "src.dashboard.services.llm_service._gemini_request",
            return_value=LLMProviderResponse(
                text="### Tóm tắt sự kiện\nNồng độ PM2.5 tăng vào lúc",
                finish_reason="MAX_TOKENS",
                is_complete=False,
                output_tokens=200,
                thoughts_tokens=700,
            ),
        ):
            at.button(key="explain_event_gemini_groq").click().run()
            assert not at.exception
            assert at.session_state["llm_explanations"] == {}
            assert any("MAX_TOKENS" in w.value for w in at.warning)

        # Mocked complete STOP response IS validated, displayed, and cached
        with patch(
            "src.dashboard.services.llm_service._gemini_request",
            return_value=LLMProviderResponse(
                text="### Tóm tắt sự kiện\nHoàn chỉnh hợp lệ.",
                finish_reason="STOP",
                is_complete=True,
                output_tokens=120,
                thoughts_tokens=0,
            ),
        ):
            at.button(key="explain_event_gemini_groq").click().run()
            assert not at.exception
            assert len(at.session_state["llm_explanations"]) == 1
            assert any("Hoàn chỉnh hợp lệ" in m.value for m in at.markdown)
