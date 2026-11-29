<#
.SYNOPSIS
    Portable Streamlit Dashboard launcher with pre-launch config and Event JSON validation.
.DESCRIPTION
    Resolves repository root from scripts/ without hardcoded machine or benchmark run paths.
    Supports explicit -ConfigPath (propagated via EVENT_PROJECT_CONFIG) and -ListAvailableRuns
    for discovering validated local historical runs under data/.

    Safety & data-integrity guarantees:
      - Fail-closed when the target Event JSON is missing or invalid (exit code 2)
      - Never automatically falls back to synthetic fixtures when real Event JSON is absent
      - Never modifies or copies canonical Raw/Silver/Curated/Event files
      - Supports -ValidateOnly for non-interactive preflight verification
.PARAMETER RepoRoot
    Repository root path. Defaults to parent directory of this script.
.PARAMETER ConfigPath
    YAML config path validated by src.common.validation.validate_config.
    Defaults to $env:EVENT_PROJECT_CONFIG if set, otherwise <RepoRoot>/configs/project.yaml.
.PARAMETER ListAvailableRuns
    Scan <RepoRoot>/data for YAML configs whose storage.events points to a valid events.json,
    print ready-to-use launcher commands, and exit 0 without starting Streamlit.
.PARAMETER ValidateOnly
    Validate config, schema, and Event JSON without starting the Streamlit server.
.PARAMETER VenvPython
    Python interpreter path (with PyYAML + Streamlit). Defaults to <RepoRoot>/.venv/Scripts/python.exe.
.PARAMETER Address
    Streamlit bind address. Default: 127.0.0.1.
.PARAMETER Port
    Streamlit server port. Default: 8501.
.PARAMETER Headless
    Run Streamlit with --server.headless true.
.PARAMETER Fixture
    Explicit opt-in switch to launch synthetic fixture mode (EVENT_DASHBOARD_FIXTURE=1).
.PARAMETER Help
    Print usage summary and exit 0.
#>
[CmdletBinding()]
param(
    [string]$RepoRoot = "",
    [string]$ConfigPath = "",
    [switch]$ListAvailableRuns,
    [switch]$ValidateOnly,
    [string]$VenvPython = "",
    [string]$Address = "127.0.0.1",
    [int]$Port = 8501,
    [switch]$Headless,
    [switch]$Fixture,
    [switch]$Help
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

if ($Help) {
    Write-Output "Usage: scripts/launch_dashboard.ps1 [-ConfigPath <yaml>] [-ListAvailableRuns] [-ValidateOnly] [-Port 8501] [-Address 127.0.0.1] [-Headless] [-Fixture] [-RepoRoot <path>] [-VenvPython <python>]"
    exit 0
}

function Resolve-CallerPath([string]$PathArg) {
    if ([System.IO.Path]::IsPathRooted($PathArg)) {
        return [System.IO.Path]::GetFullPath($PathArg).TrimEnd('\', '/')
    }
    $cwd = (Get-Location).ProviderPath
    return [System.IO.Path]::GetFullPath((Join-Path $cwd $PathArg)).TrimEnd('\', '/')
}

if ([string]::IsNullOrWhiteSpace($RepoRoot)) {
    $ScriptDir = if ($PSScriptRoot) { $PSScriptRoot } else { Split-Path -Parent $MyInvocation.MyCommand.Path }
    $RepoRoot = Split-Path -Parent $ScriptDir
}
$RepoRoot = Resolve-CallerPath $RepoRoot

if ([string]::IsNullOrWhiteSpace($VenvPython)) {
    $candidateVenv = Join-Path $RepoRoot ".venv\Scripts\python.exe"
    if (Test-Path -LiteralPath $candidateVenv) {
        $VenvPython = $candidateVenv
    } else {
        $pyCmd = Get-Command python -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($null -eq $pyCmd) {
            [Console]::Error.WriteLine("ERROR_ENV: Neither '$candidateVenv' nor 'python' on PATH was found.")
            exit 3
        }
        $VenvPython = $pyCmd.Source
    }
} else {
    $VenvPython = Resolve-CallerPath $VenvPython
    if (-not (Test-Path -LiteralPath $VenvPython)) {
        [Console]::Error.WriteLine("ERROR_ENV: Specified -VenvPython not found: $VenvPython")
        exit 3
    }
}

$AppFile = Join-Path $RepoRoot "src\dashboard\app.py"
if (-not (Test-Path -LiteralPath $AppFile)) {
    [Console]::Error.WriteLine("ERROR_REPO: Dashboard entrypoint not found: $AppFile")
    exit 3
}

$DiscoverPy = @'
import hashlib, json, os, sys
from pathlib import Path

repo_root = Path(os.environ["DASH_REPO_ROOT"]).resolve()
sys.path.insert(0, str(repo_root))
from src.common.validation import read_json, validate_config, validate_events


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def discover_runs() -> list[dict]:
    data_dir = repo_root / "data"
    if not data_dir.is_dir():
        return []
    found = []
    seen_events = set()
    for cfg_file in sorted(data_dir.rglob("*.yaml")):
        if cfg_file.is_symlink():
            continue
        try:
            cfg = validate_config(cfg_file)
            ev_path = (repo_root / cfg["storage"]["events"] / "events.json").resolve()
            if not ev_path.is_file():
                continue
            events = read_json(ev_path)
            count = validate_events(events)
            rel_cfg = cfg_file.resolve().relative_to(repo_root).as_posix()
            rel_ev = ev_path.relative_to(repo_root).as_posix()
            ev_key = str(ev_path)
            found.append({
                "config_rel": rel_cfg,
                "config_abs": str(cfg_file.resolve()),
                "events_rel": rel_ev,
                "event_count": count,
                "events_sha256": file_sha256(ev_path),
                "duplicate_events_target": ev_key in seen_events,
            })
            seen_events.add(ev_key)
        except Exception:
            continue
    return found


mode = os.environ["DASH_MODE"]
if mode == "list":
    runs = discover_runs()
    print(json.dumps({"repo_root": str(repo_root), "runs": runs}, indent=2, ensure_ascii=False))
    sys.exit(0)

cfg_arg = Path(os.environ["DASH_CFG_PATH"])
if not cfg_arg.is_file():
    available = discover_runs()
    print(json.dumps({
        "ok": False,
        "error": f"Config file not found: {cfg_arg}",
        "config_path": str(cfg_arg),
        "available_runs": available,
    }, ensure_ascii=False))
    sys.exit(2)

try:
    cfg = validate_config(cfg_arg)
except Exception as exc:
    print(json.dumps({
        "ok": False,
        "error": f"Invalid config ({cfg_arg}): {exc}",
        "config_path": str(cfg_arg),
        "available_runs": [],
    }, ensure_ascii=False))
    sys.exit(2)

fixture_mode = os.environ.get("DASH_FIXTURE") == "1"
if fixture_mode:
    target_path = (repo_root / cfg["storage"]["demo"] / "events_synthetic_pipeline.json").resolve()
else:
    target_path = (repo_root / cfg["storage"]["events"] / "events.json").resolve()

if not target_path.is_file():
    available = discover_runs()
    print(json.dumps({
        "ok": False,
        "error": f"Event JSON not found at '{target_path}'.",
        "config_path": str(cfg_arg.resolve()),
        "events_file": str(target_path),
        "fixture_mode": fixture_mode,
        "available_runs": available,
    }, ensure_ascii=False))
    sys.exit(2)

try:
    events = read_json(target_path)
    count = validate_events(events)
except Exception as exc:
    print(json.dumps({
        "ok": False,
        "error": f"Invalid Event JSON at '{target_path}': {exc}",
        "config_path": str(cfg_arg.resolve()),
        "events_file": str(target_path),
        "fixture_mode": fixture_mode,
        "available_runs": [],
    }, ensure_ascii=False))
    sys.exit(2)

print(json.dumps({
    "ok": True,
    "config_path": str(cfg_arg.resolve()),
    "events_file": str(target_path),
    "fixture_mode": fixture_mode,
    "event_count": count,
    "events_sha256": file_sha256(target_path),
}, ensure_ascii=False))
'@

$env:DASH_REPO_ROOT = $RepoRoot
$env:DASH_FIXTURE = if ($Fixture) { "1" } else { "0" }

function Invoke-PreflightPython([string]$ScriptText) {
    $tmpPy = [System.IO.Path]::Combine([System.IO.Path]::GetTempPath(), "dash_preflight_" + [guid]::NewGuid().ToString("N") + ".py")
    try {
        [System.IO.File]::WriteAllText($tmpPy, $ScriptText.Replace("`r`n", "`n"), [System.Text.UTF8Encoding]::new($false))
        $out = & $VenvPython $tmpPy
        $code = $LASTEXITCODE
        return [pscustomobject]@{ ExitCode = $code; Output = ($out -join "`n") }
    } finally {
        Remove-Item -LiteralPath $tmpPy -ErrorAction SilentlyContinue
    }
}

if ($ListAvailableRuns) {
    $env:DASH_MODE = "list"
    $env:DASH_CFG_PATH = ""
    $resList = Invoke-PreflightPython $DiscoverPy
    if ($resList.ExitCode -ne 0) {
        [Console]::Error.WriteLine("ERROR_DISCOVER: Failed scanning local runs (exit $($resList.ExitCode)): $($resList.Output)")
        exit $resList.ExitCode
    }
    $parsed = $resList.Output | ConvertFrom-Json
    $runs = @($parsed.runs)
    Write-Output "=== DISCOVERED LOCAL RUN CONFIGS WITH VALIDATED events.json ==="
    if ($runs.Count -eq 0) {
        Write-Output "No validated run configs found under '$RepoRoot\data'. Run 'scripts/run_e2e_local.ps1' first or pass -ConfigPath <yaml>."
        exit 0
    }
    foreach ($r in $runs) {
        Write-Output ("- Config: " + $r.config_rel + " | Events: " + $r.event_count + " | SHA256: " + $r.events_sha256.Substring(0, 12) + " -> " + $r.events_rel)
        Write-Output ("  Launch: powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_dashboard.ps1 -ConfigPath `"$($r.config_rel)`"")
    }
    exit 0
}

if ([string]::IsNullOrWhiteSpace($ConfigPath)) {
    if (-not [string]::IsNullOrWhiteSpace($env:EVENT_PROJECT_CONFIG)) {
        $ConfigPath = $env:EVENT_PROJECT_CONFIG
    } else {
        $ConfigPath = Join-Path $RepoRoot "configs\project.yaml"
    }
}
$ResolvedConfig = Resolve-CallerPath $ConfigPath

$env:DASH_MODE = "validate"
$env:DASH_CFG_PATH = $ResolvedConfig
$resVal = Invoke-PreflightPython $DiscoverPy
$valOut = $resVal.Output
$valExit = $resVal.ExitCode

if ($valExit -ne 0) {
    try {
        $errObj = $valOut | ConvertFrom-Json
        [Console]::Error.WriteLine("DASHBOARD_PREFLIGHT_FAILED: " + $errObj.error)
        if ($errObj.PSObject.Properties["events_file"]) {
            [Console]::Error.WriteLine("  Config searched : " + $errObj.config_path)
            [Console]::Error.WriteLine("  Target missing  : " + $errObj.events_file)
        }
        $avail = @($errObj.available_runs)
        if ($avail.Count -gt 0) {
            [Console]::Error.WriteLine("  Valid local historical runs found (pass one explicitly via -ConfigPath):")
            foreach ($r in ($avail | Select-Object -First 8)) {
                [Console]::Error.WriteLine("    -ConfigPath `"$($r.config_rel)`"  (events=$($r.event_count), sha=$($r.events_sha256.Substring(0,12)))")
            }
        } else {
            [Console]::Error.WriteLine("  Run scripts/run_e2e_local.ps1 to produce an isolated E2E Event JSON, or pass -ListAvailableRuns.")
        }
        [Console]::Error.WriteLine("  Note: Synthetic fixtures are NEVER selected automatically. Use -Fixture only for synthetic demo testing.")
    } catch {
        [Console]::Error.WriteLine("DASHBOARD_PREFLIGHT_FAILED: $valOut")
    }
    exit 2
}

$valObj = $valOut | ConvertFrom-Json
Write-Output ("DASHBOARD_PREFLIGHT_PASS: config=" + $valObj.config_path + " events=" + $valObj.event_count + " sha=" + $valObj.events_sha256.Substring(0, 12) + " fixture=" + $valObj.fixture_mode + " target=" + $valObj.events_file)

if ($ValidateOnly) {
    exit 0
}

# Scope environment variables cleanly for the Streamlit process without mutating persistent files
$env:EVENT_PROJECT_CONFIG = [string]$valObj.config_path
if ($Fixture) {
    $env:EVENT_DASHBOARD_FIXTURE = "1"
} else {
    Remove-Item Env:EVENT_DASHBOARD_FIXTURE -ErrorAction SilentlyContinue
}

$stArgs = @("-m", "streamlit", "run", $AppFile, "--server.address", $Address, "--server.port", "$Port")
if ($Headless) {
    $stArgs += @("--server.headless", "true")
}

Write-Output ("Launching Streamlit Dashboard on http://${Address}:${Port} ...")
$prevPref = $ErrorActionPreference
$ErrorActionPreference = "Continue"
& $VenvPython @stArgs
$stExit = $LASTEXITCODE
$ErrorActionPreference = $prevPref
exit $stExit
