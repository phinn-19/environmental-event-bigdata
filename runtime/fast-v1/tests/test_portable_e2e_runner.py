"""Focused portability & negative tests for scripts/run_e2e_local.ps1."""
from __future__ import annotations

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

ROOT = Path(__file__).resolve().parents[1]
RUNNER = ROOT / "scripts/run_e2e_local.ps1"
RUNBOOK = ROOT / "docs/local_e2e_runbook.md"
PS_EXE = shutil.which("powershell") or shutil.which("pwsh")


def _run_ps(args: list[str], cwd: Path | None = None, env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    assert PS_EXE is not None
    cmd = [PS_EXE, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(RUNNER), *args]
    return subprocess.run(cmd, cwd=str(cwd) if cwd else None, env=env, capture_output=True, text=True)


class TestPortableE2ERunner(unittest.TestCase):
    def test_no_hardcoded_account_paths_and_files_exist(self):
        self.assertTrue(RUNNER.is_file())
        self.assertTrue(RUNBOOK.is_file())
        runner_txt = RUNNER.read_text(encoding="utf-8")
        runbook_txt = RUNBOOK.read_text(encoding="utf-8")
        self.assertNotIn("C:\\Users\\Admin", runner_txt)
        self.assertNotIn("C:\\Users\\Admin", runbook_txt)
        self.assertNotIn("run_20261129_180502_5ebe0fa", runner_txt)
        self.assertNotIn("9cac43139a2414ea878264b55b226894e729796951c1368fa8d1550b49353852", runner_txt)

    @unittest.skipUnless(os.name == "nt" and PS_EXE is not None, "Windows PowerShell runner tests require PowerShell on Windows")
    def test_powershell_syntax_help_and_missing_rundir(self):
        parse_cmd = (
            "$errs=$null; [void][System.Management.Automation.Language.Parser]::ParseFile("
            f"'{RUNNER}', [ref]$null, [ref]$errs); "
            "if ($errs.Count -gt 0) { $errs | ForEach-Object { Write-Error $_.Message }; exit 1 }"
        )
        res = subprocess.run([PS_EXE, "-NoProfile", "-Command", parse_cmd], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, msg=res.stderr)

        res_help = _run_ps(["-Help"])
        self.assertEqual(res_help.returncode, 0, msg=res_help.stderr)
        self.assertIn("scripts/run_e2e_local.ps1", res_help.stdout)

        res_missing = _run_ps([])
        self.assertEqual(res_missing.returncode, 3)
        self.assertIn("ERROR_INPUT", res_missing.stderr)

    @unittest.skipUnless(os.name == "nt" and PS_EXE is not None, "Windows PowerShell runner tests require PowerShell on Windows")
    def test_overwrite_overlap_and_invalid_input_guards_from_external_cwd(self):
        tmp = Path(tempfile.mkdtemp(prefix="test 08b runner "))
        try:
            ext_cwd = tmp / "external cwd"
            ext_cwd.mkdir()
            fake_repo = tmp / "repo copy"
            for d in ("src", "contracts", "configs", "scripts", "data/raw", "data/runs"):
                (fake_repo / d).mkdir(parents=True)
            shutil.copy2(RUNNER, fake_repo / "scripts/run_e2e_local.ps1")
            shutil.copy2(ROOT / "configs/project.yaml", fake_repo / "configs/project.yaml")

            # Existing RunDir -> exit 2 and file untouched
            existing_run = fake_repo / "data/runs/existing run"
            existing_run.mkdir(parents=True)
            marker = existing_run / "keep.txt"
            marker.write_text("immutable-sentinel", encoding="utf-8")
            marker_sha = hashlib.sha256(marker.read_bytes()).hexdigest()

            r_ovr = _run_ps(
                [
                    "-RepoRoot", str(fake_repo),
                    "-RawDir", str(fake_repo / "data/raw"),
                    "-PilotConfig", str(fake_repo / "configs/project.yaml"),
                    "-RunDir", str(existing_run),
                    "-SkipDashboardCheck",
                ],
                cwd=ext_cwd,
            )
            self.assertEqual(r_ovr.returncode, 2, msg=r_ovr.stderr)
            self.assertIn("REFUSE_OVERWRITE", r_ovr.stderr)
            self.assertEqual(hashlib.sha256(marker.read_bytes()).hexdigest(), marker_sha)

            # Relative path resolution from ext_cwd -> points to existing run -> exit 2
            rel_existing = os.path.relpath(existing_run, ext_cwd)
            r_rel_ovr = _run_ps(
                [
                    "-RepoRoot", str(fake_repo),
                    "-RawDir", str(fake_repo / "data/raw"),
                    "-PilotConfig", str(fake_repo / "configs/project.yaml"),
                    "-RunDir", rel_existing,
                    "-SkipDashboardCheck",
                ],
                cwd=ext_cwd,
            )
            self.assertEqual(r_rel_ovr.returncode, 2, msg=r_rel_ovr.stderr)

            # Overlap with RawDir -> exit 3
            r_ovl = _run_ps(
                [
                    "-RepoRoot", str(fake_repo),
                    "-RawDir", str(fake_repo / "data/raw"),
                    "-PilotConfig", str(fake_repo / "configs/project.yaml"),
                    "-RunDir", str(fake_repo / "data/raw/subrun"),
                    "-SkipDashboardCheck",
                ],
                cwd=ext_cwd,
            )
            self.assertEqual(r_ovl.returncode, 3, msg=r_ovl.stderr)
            self.assertIn("ERROR_OVERLAP", r_ovl.stderr)

            # RunDir outside <RepoRoot>/data -> exit 3
            r_outside = _run_ps(
                [
                    "-RepoRoot", str(fake_repo),
                    "-RawDir", str(fake_repo / "data/raw"),
                    "-PilotConfig", str(fake_repo / "configs/project.yaml"),
                    "-RunDir", str(tmp / "outside_dir"),
                    "-SkipDashboardCheck",
                ],
                cwd=ext_cwd,
            )
            self.assertEqual(r_outside.returncode, 3, msg=r_outside.stderr)
            self.assertIn("ERROR_UNSAFE_PATH", r_outside.stderr)

            # Invalid BatchId / Sequence / half UTC window -> exit 3
            for bad_args in (
                ["-BatchId", "../evil"],
                ["-Sequence", "0"],
                ["-TargetStartUtc", "2024-11-01T00:00:00Z"],
            ):
                r_bad = _run_ps(
                    [
                        "-RepoRoot", str(fake_repo),
                        "-RawDir", str(fake_repo / "data/raw"),
                        "-PilotConfig", str(fake_repo / "configs/project.yaml"),
                        "-RunDir", str(fake_repo / "data/runs/bad_case"),
                        "-SkipDashboardCheck",
                        *bad_args,
                    ],
                    cwd=ext_cwd,
                )
                self.assertEqual(r_bad.returncode, 3, msg=f"args={bad_args} stderr={r_bad.stderr}")
                self.assertFalse((fake_repo / "data/runs/bad_case").exists())
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    @unittest.skipUnless(os.name == "nt" and PS_EXE is not None, "Windows PowerShell runner tests require PowerShell on Windows")
    def test_simulated_docker_stage_failure_propagates_and_blocks_downstream(self):
        """Uses a disposable mock docker.cmd shim on PATH to test nonzero propagation without touching real data."""
        tmp = Path(tempfile.mkdtemp(prefix="test 08b failprop "))
        try:
            shim_bin = tmp / "bin"
            shim_bin.mkdir()
            fake_repo = tmp / "repo copy"
            for d in ("src/common", "contracts/schemas", "configs", "scripts", "data/raw", "data/runs"):
                (fake_repo / d).mkdir(parents=True)
            shutil.copy2(RUNNER, fake_repo / "scripts/run_e2e_local.ps1")
            shutil.copy2(ROOT / "src/common/__init__.py", fake_repo / "src/common/__init__.py")
            shutil.copy2(ROOT / "src/common/validation.py", fake_repo / "src/common/validation.py")

            cfg = yaml.safe_load((ROOT / "configs/project.yaml").read_text(encoding="utf-8"))
            cfg["project"]["fixture_mode"] = False
            cfg["processing"]["spark_driver_memory"] = "1g"
            cfg["integration"]["start_utc"] = "2024-11-01T00:00:00Z"
            cfg["integration"]["end_utc"] = "2024-11-02T00:00:00Z"
            pilot_cfg = fake_repo / "configs/project.pilot.yaml"
            pilot_cfg.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")

            # Python mock docker handler returning controlled outputs for preflight/snapshot/config and exit 17 on Stage 1
            mock_py = shim_bin / "mock_docker.py"
            mock_py.write_text(
                "\n".join([
                    "import json, os, pathlib, sys, tarfile, yaml",
                    "args = sys.argv[1:]",
                    "if args[:2] == ['info', '--format']: print('linux'); sys.exit(0)",
                    "if args[:2] == ['image', 'inspect']: print('sha256:mockimage'); sys.exit(0)",
                    "joined = ' '.join(args)",
                    "if 'PILOT_CFG_IN=' in joined:",
                    "    print(json.dumps({'start_utc': '2024-11-01T00:00:00Z', 'end_utc': '2024-11-02T00:00:00Z', 'region_id': 'VN_BBOX', 'normalized_yaml': pathlib.Path(r'" + str(pilot_cfg) + "').read_text(encoding='utf-8')}))",
                    "    sys.exit(0)",
                    "if '/out_tmp' in joined:",
                    "    for a in args:",
                    "        if ':/out_tmp:' in a:",
                    "            out_dir = pathlib.Path(a.split(':/out_tmp:')[0])",
                    "            with tarfile.open(out_dir / 'source_snapshot.tar', 'w'): pass",
                    "            sys.exit(0)",
                    "if '/out/configs:' in joined:",
                    "    for a in args:",
                    "        if ':/out/configs:' in a:",
                    "            cfg_dir = pathlib.Path(a.split(':/out/configs:')[0])",
                    "            (cfg_dir / 'project.dashboard.yaml').write_text(pathlib.Path(r'" + str(pilot_cfg) + "').read_text(encoding='utf-8'), encoding='utf-8')",
                    "        if ':/out/metrics:' in a:",
                    "            m_dir = pathlib.Path(a.split(':/out/metrics:')[0])",
                    "            (m_dir / 'config_provenance.json').write_text('{}', encoding='utf-8')",
                    "    sys.exit(0)",
                    "sys.stderr.write('SIMULATED_STAGE_FAILURE_ON_STAGE_01\\n')",
                    "sys.exit(17)",
                ]),
                encoding="utf-8",
            )
            py_exe = Path(sys.executable)
            shim_cmd = shim_bin / "docker.cmd"
            shim_cmd.write_text(f'@echo off\r\n"{py_exe}" "{mock_py}" %*\r\n', encoding="utf-8")

            env = os.environ.copy()
            env["PATH"] = str(shim_bin) + os.pathsep + env.get("PATH", "")
            fail_run = fake_repo / "data/runs/fail prop run"

            res = _run_ps(
                [
                    "-RepoRoot", str(fake_repo),
                    "-RawDir", str(fake_repo / "data/raw"),
                    "-PilotConfig", str(pilot_cfg),
                    "-RunDir", str(fail_run),
                    "-SkipDashboardCheck",
                    "-MinFreeRamGb", "0",
                ],
                cwd=tmp,
                env=env,
            )
            self.assertEqual(res.returncode, 17, msg=f"stdout={res.stdout}\nstderr={res.stderr}")
            self.assertIn("FAIL_CLOSED [01_raw_validation]", res.stderr)
            summary = json.loads((fail_run / "metrics/run_summary.json").read_text(encoding="utf-8"))
            self.assertEqual(summary["status"], "FAILED")
            self.assertEqual(summary["failed_stage"], "01_raw_validation")
            self.assertEqual(summary["source_mode"], "filesystem_source_snapshot")
            self.assertIsNone(summary["git_commit"])
            self.assertFalse(any(fail_run.rglob("*.parquet")))
            self.assertFalse(any(fail_run.rglob("ready.json")))
            self.assertFalse((fail_run / "event_output/events/events.json").exists())
            self.assertFalse((fail_run / "event_output/events/checkpoint.json").exists())
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
