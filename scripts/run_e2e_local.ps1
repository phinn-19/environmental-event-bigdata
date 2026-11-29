<#
.SYNOPSIS
    Portable local End-to-End (E2E) pipeline runner (Raw -> Spark Silver/Curated -> Scope -> Events -> Dashboard).
.DESCRIPTION
    Orchestrates an isolated local E2E run from verified Raw inputs through:
      1. Config, manifest-v1 closure, SHA-256, and Silver raw validator checks
      2. Six sequential PySpark jobs inside a disposable offline Docker Linux container
         (--network none) with immediate per-table contract, _SUCCESS, and primary-key checks
      3. Separate target-window Curated scoping [TargetStartUtc, TargetEndUtc) preserving full history
      4. Curated snapshot publication (src.events.cli publish)
      5. Event detection & atomic publication (src.events.cli run)
      6. Fresh Dashboard config validation & headless Streamlit AppTest check (Windows/host Python)

    Portability & safety guarantees:
      - No hardcoded machine or account paths (RepoRoot defaults to parent of scripts/)
      - Resolves caller relative paths against PowerShell's active working directory
      - Refuses overwrite if -RunDir exists (exit code 2) or overlaps Raw/protected paths (exit code 3)
      - Mounts Raw inputs read-only; creates zero writes outside -RunDir
      - Uses clean source snapshot (git archive HEAD when clean, or curated file subset labeled dirty/non-git)
      - Propagates exact non-zero exit codes, preserves logs, and refuses downstream publish on failure
.PARAMETER RepoRoot
    Repository root path. Defaults to parent directory of this script.
.PARAMETER RawDir
    Verified Raw data root directory (must contain openaq/, firms/ or nasa_firms/, era5/).
    Defaults to <RepoRoot>/data/raw.
.PARAMETER PilotConfig
    YAML config file validated by src.common.validation.validate_config.
    Defaults to <RepoRoot>/configs/project.yaml.
.PARAMETER RunDir
    Target NEW run directory under <RepoRoot>/data/. Must NOT exist beforehand. Required.
.PARAMETER BatchId
    Snapshot batch ID for src.events.cli publish ([A-Za-z0-9][A-Za-z0-9_-]{0,79}).
.PARAMETER Sequence
    Strictly positive integer snapshot sequence for a fresh state. Default: 1.
.PARAMETER TargetStartUtc
    Target window start ISO-8601 UTC (e.g. 2024-11-01T00:00:00Z). If omitted, read from PilotConfig integration.start_utc.
.PARAMETER TargetEndUtc
    Target window exclusive end ISO-8601 UTC (e.g. 2024-11-02T00:00:00Z). If omitted, read from PilotConfig integration.end_utc.
.PARAMETER DockerImage
    Docker Linux processing image tag. Default: environmental-bigdata-processing:baseline-3b20d5c.
.PARAMETER DockerCpus
    CPU quota passed to docker run --cpus. Default: 2.
.PARAMETER DockerMemory
    Memory limit passed to docker run --memory / --memory-swap. Default: 3g.
.PARAMETER SparkMaster
    Spark master string written to run config. Default: local[2].
.PARAMETER SparkDriverMemory
    Spark driver memory written to run config. Default: 1g.
.PARAMETER VenvPython
    Path to Python interpreter (with PyYAML + Streamlit for Stage 11). Defaults to <RepoRoot>/.venv/Scripts/python.exe.
.PARAMETER StageTimeoutSec
    Per-stage timeout in seconds. Default: 300.
.PARAMETER MinFreeRamGb
    Minimum host free RAM (GB) required before launching each Docker stage (0 to disable). Default: 1.5.
.PARAMETER SkipDashboardCheck
    Skip Stage 11 (Dashboard AppTest), still generating configs/project.dashboard.yaml.
.PARAMETER Help
    Print usage summary and exit 0.
#>
[CmdletBinding()]
param(
    [string]$RepoRoot = "",
    [string]$RawDir = "",
    [string]$PilotConfig = "",
    [string]$RunDir = "",
    [string]$BatchId = "local-e2e-b01",
    [int]$Sequence = 1,
    [string]$TargetStartUtc = "",
    [string]$TargetEndUtc = "",
    [string]$DockerImage = "environmental-bigdata-processing:baseline-3b20d5c",
    [string]$DockerCpus = "2",
    [string]$DockerMemory = "3g",
    [string]$SparkMaster = "local[2]",
    [string]$SparkDriverMemory = "1g",
    [string]$VenvPython = "",
    [int]$StageTimeoutSec = 300,
    [double]$MinFreeRamGb = 1.5,
    [switch]$SkipDashboardCheck,
    [switch]$Help
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

if ($Help -or [string]::IsNullOrWhiteSpace($RunDir)) {
    Write-Output "Usage: scripts/run_e2e_local.ps1 -RunDir <new_dir_under_repo_data> [-RawDir <path>] [-PilotConfig <path>] [-TargetStartUtc <ISO_Z> -TargetEndUtc <ISO_Z>] [-BatchId <id>] [-Sequence <int>] [-RepoRoot <path>] [-DockerImage <tag>] [-DockerCpus <n>] [-DockerMemory <limit>] [-SparkMaster <master>] [-SparkDriverMemory <mem>] [-VenvPython <python>] [-StageTimeoutSec <sec>] [-MinFreeRamGb <gb>] [-SkipDashboardCheck]"
    if ($Help) { exit 0 }
    [Console]::Error.WriteLine("ERROR_INPUT: -RunDir is required (must be a non-existent directory under <RepoRoot>/data/). Run with -Help for options.")
    exit 3
}

function Fail-Exit([int]$Code, [string]$Message) {
    [Console]::Error.WriteLine($Message)
    exit $Code
}

function Resolve-CallerPath([string]$PathArg) {
    if ([System.IO.Path]::IsPathRooted($PathArg)) {
        return [System.IO.Path]::GetFullPath($PathArg).TrimEnd('\', '/')
    }
    $cwd = (Get-Location).ProviderPath
    return [System.IO.Path]::GetFullPath((Join-Path $cwd $PathArg)).TrimEnd('\', '/')
}

function Test-PathEqualOrChild([string]$Candidate, [string]$Parent) {
    $c = $Candidate.TrimEnd('\', '/')
    $p = $Parent.TrimEnd('\', '/')
    return ($c.Equals($p, [System.StringComparison]::OrdinalIgnoreCase) -or
            $c.StartsWith($p + [System.IO.Path]::DirectorySeparatorChar, [System.StringComparison]::OrdinalIgnoreCase))
}

function Test-PathsOverlap([string]$A, [string]$B) {
    return (Test-PathEqualOrChild $A $B) -or (Test-PathEqualOrChild $B $A)
}

function Get-UtcNowIso {
    return (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
}

function Get-FreeRamGb {
    try {
        $os = Get-CimInstance Win32_OperatingSystem
        return [math]::Round(($os.FreePhysicalMemory / 1MB), 3)
    } catch {
        return -1.0
    }
}

function Get-TotalRamGb {
    try {
        $os = Get-CimInstance Win32_OperatingSystem
        return [math]::Round(($os.TotalVisibleMemorySize / 1MB), 3)
    } catch {
        return -1.0
    }
}

function Write-LfFile([string]$Path, [string]$Text) {
    $lf = $Text.Replace("`r`n", "`n").Replace("`r", "`n")
    [System.IO.File]::WriteAllText($Path, $lf, [System.Text.UTF8Encoding]::new($false))
}

function Get-Sha256Hex([string]$Path) {
    return (Get-FileHash -Path $Path -Algorithm SHA256).Hash.ToLowerInvariant()
}

function ConvertTo-WinArgString([string[]]$ArgsArray) {
    $quoted = foreach ($a in $ArgsArray) {
        if ($null -eq $a -or $a -eq "") {
            '""'
        } elseif ($a -match '[\s"]') {
            '"' + ($a -replace '(\\*)"', '$1$1\"' -replace '(\\+)$', '$1$1') + '"'
        } else {
            $a
        }
    }
    return ($quoted -join " ")
}

function Resolve-CommandPath([string]$NameOrPath) {
    $cmd = Get-Command -Name $NameOrPath -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($null -ne $cmd -and -not [string]::IsNullOrWhiteSpace($cmd.Source)) {
        return $cmd.Source
    }
    return $NameOrPath
}

function Invoke-ProcessWithTimeout(
    [string]$FilePath,
    [string[]]$ArgumentList,
    [string]$LogFile,
    [int]$TimeoutSec,
    [hashtable]$EnvOverrides = @{}
) {
    $resolvedExe = Resolve-CommandPath $FilePath
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    if ($resolvedExe -match '\.(cmd|bat)$') {
        $psi.FileName = $env:ComSpec
        $psi.Arguments = '/c "' + (ConvertTo-WinArgString (@($resolvedExe) + $ArgumentList)) + '"'
    } else {
        $psi.FileName = $resolvedExe
        $psi.Arguments = ConvertTo-WinArgString $ArgumentList
    }
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true
    foreach ($kv in $EnvOverrides.GetEnumerator()) {
        if ($null -eq $kv.Value) {
            if ($psi.EnvironmentVariables.ContainsKey($kv.Key)) {
                $psi.EnvironmentVariables.Remove($kv.Key)
            }
        } else {
            $psi.EnvironmentVariables[$kv.Key] = [string]$kv.Value
        }
    }

    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi
    try {
        [void]$proc.Start()
    } catch {
        $msg = "Failed to start '$FilePath': $($_.Exception.Message)"
        if (-not [string]::IsNullOrWhiteSpace($LogFile)) {
            Write-LfFile $LogFile $msg
        }
        return [pscustomobject]@{ ExitCode = 127; TimedOut = $false; Stdout = ""; Stderr = $msg }
    }

    $outTask = $proc.StandardOutput.ReadToEndAsync()
    $errTask = $proc.StandardError.ReadToEndAsync()

    $exited = $proc.WaitForExit($TimeoutSec * 1000)
    if (-not $exited) {
        try { $proc.Kill() } catch {}
        $stdout = ""
        $stderr = ""
        try { $stdout = $outTask.GetAwaiter().GetResult() } catch {}
        try { $stderr = $errTask.GetAwaiter().GetResult() } catch {}
        if (-not [string]::IsNullOrWhiteSpace($LogFile)) {
            Write-LfFile $LogFile ("=== TIMEOUT AFTER ${TimeoutSec}s ===`n" + $stdout + "`n=== STDERR ===`n" + $stderr)
        }
        return [pscustomobject]@{ ExitCode = 124; TimedOut = $true; Stdout = $stdout; Stderr = $stderr }
    }
    $stdout = $outTask.GetAwaiter().GetResult()
    $stderr = $errTask.GetAwaiter().GetResult()
    $combined = $stdout
    if (-not [string]::IsNullOrEmpty($stderr)) {
        $combined = $combined + "`n=== STDERR ===`n" + $stderr
    }
    if (-not [string]::IsNullOrWhiteSpace($LogFile)) {
        Write-LfFile $LogFile $combined
    }
    return [pscustomobject]@{ ExitCode = $proc.ExitCode; TimedOut = $false; Stdout = $stdout; Stderr = $stderr }
}

# 1. Resolve paths relative to caller cwd & validate inputs BEFORE any mkdir/write
if ([string]::IsNullOrWhiteSpace($RepoRoot)) {
    $ScriptDir = if ($PSScriptRoot) { $PSScriptRoot } else { Split-Path -Parent $MyInvocation.MyCommand.Path }
    $RepoRoot = Split-Path -Parent $ScriptDir
}
$RepoRoot = Resolve-CallerPath $RepoRoot

if ([string]::IsNullOrWhiteSpace($RawDir)) {
    $RawDir = Join-Path $RepoRoot "data\raw"
} else {
    $RawDir = Resolve-CallerPath $RawDir
}

if ([string]::IsNullOrWhiteSpace($PilotConfig)) {
    $PilotConfig = Join-Path $RepoRoot "configs\project.yaml"
} else {
    $PilotConfig = Resolve-CallerPath $PilotConfig
}

if ([string]::IsNullOrWhiteSpace($VenvPython)) {
    $VenvPython = Join-Path $RepoRoot ".venv\Scripts\python.exe"
} else {
    $VenvPython = Resolve-CallerPath $VenvPython
}

$RunDir = Resolve-CallerPath $RunDir

# Overwrite refusal FIRST (zero side effects on existing run)
if (Test-Path -LiteralPath $RunDir) {
    Fail-Exit 2 "REFUSE_OVERWRITE: RunDir already exists and will not be modified: $RunDir"
}

# Validate RepoRoot structure
foreach ($reqDir in @("src", "contracts", "configs")) {
    $p = Join-Path $RepoRoot $reqDir
    if (-not (Test-Path -LiteralPath $p -PathType Container)) {
        Fail-Exit 3 "ERROR_INPUT: Invalid RepoRoot (missing '$reqDir'): $RepoRoot"
    }
}
if (-not (Test-Path -LiteralPath $RawDir -PathType Container)) {
    Fail-Exit 3 "ERROR_INPUT: Missing RawDir: $RawDir (supply -RawDir <verified_raw_dir>)"
}
if (-not (Test-Path -LiteralPath $PilotConfig -PathType Leaf)) {
    Fail-Exit 3 "ERROR_INPUT: Missing PilotConfig: $PilotConfig (supply -PilotConfig <yaml>)"
}
if (-not $SkipDashboardCheck -and -not (Test-Path -LiteralPath $VenvPython -PathType Leaf)) {
    Fail-Exit 3 "ERROR_PREREQ: Missing Python interpreter for Dashboard verification: $VenvPython (create .venv or pass -VenvPython / -SkipDashboardCheck)"
}

# Validate parameters
if ($BatchId -notmatch '^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$') {
    Fail-Exit 3 "ERROR_INPUT: Invalid -BatchId '$BatchId' (must match ^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$)"
}
if ($Sequence -lt 1) {
    Fail-Exit 3 "ERROR_INPUT: -Sequence must be >= 1, got $Sequence"
}
if ($DockerCpus -notmatch '^\d+(\.\d+)?$' -or [double]$DockerCpus -le 0) {
    Fail-Exit 3 "ERROR_INPUT: Invalid -DockerCpus '$DockerCpus'"
}
if ($DockerMemory -notmatch '^\d+[mgMG]$') {
    Fail-Exit 3 "ERROR_INPUT: Invalid -DockerMemory '$DockerMemory' (e.g. 3g)"
}
if ($SparkDriverMemory -notmatch '^\d+[mgMG]$') {
    Fail-Exit 3 "ERROR_INPUT: Invalid -SparkDriverMemory '$SparkDriverMemory' (e.g. 1g)"
}
if ([string]::IsNullOrWhiteSpace($TargetStartUtc) -ne [string]::IsNullOrWhiteSpace($TargetEndUtc)) {
    Fail-Exit 3 "ERROR_INPUT: -TargetStartUtc and -TargetEndUtc must either both be provided or both omitted"
}
if ($StageTimeoutSec -lt 10) {
    Fail-Exit 3 "ERROR_INPUT: -StageTimeoutSec must be >= 10"
}

# Enforce safe RunDir location & reject overlap with RawDir or protected directories
$DataRootAbs = Resolve-CallerPath (Join-Path $RepoRoot "data")
if ($RunDir.Equals($DataRootAbs, [System.StringComparison]::OrdinalIgnoreCase) -or
    -not (Test-PathEqualOrChild $RunDir $DataRootAbs)) {
    Fail-Exit 3 "ERROR_UNSAFE_PATH: RunDir must be a dedicated subdirectory strictly under '<RepoRoot>/data/': $RunDir"
}
if (Test-PathsOverlap $RunDir $RawDir) {
    Fail-Exit 3 "ERROR_OVERLAP: RunDir must not overlap RawDir: RunDir='$RunDir' RawDir='$RawDir'"
}
foreach ($unsafeRel in @("src", "tests", "contracts", "configs", "scripts", "docs", "fixtures", "docker", ".git", ".github", "data\raw", "data\silver", "data\curated", "data\events", "data\demo")) {
    $unsafeAbs = Resolve-CallerPath (Join-Path $RepoRoot $unsafeRel)
    if (Test-PathsOverlap $RunDir $unsafeAbs) {
        Fail-Exit 3 "ERROR_UNSAFE_PATH: RunDir overlaps reserved path '$unsafeRel': $RunDir"
    }
}

# 2. Preflight Docker Linux daemon & image BEFORE creating RunDir
$dockerInfo = Invoke-ProcessWithTimeout -FilePath "docker" -ArgumentList @("info", "--format", "{{.OSType}}") -LogFile "" -TimeoutSec 20
if ($dockerInfo.ExitCode -ne 0) {
    Fail-Exit 3 "ERROR_PREREQ: Docker daemon unavailable (exit $($dockerInfo.ExitCode)): $($dockerInfo.Stderr.Trim())"
}
if ($dockerInfo.Stdout.Trim().ToLowerInvariant() -ne "linux") {
    Fail-Exit 3 "ERROR_PREREQ: Docker must run Linux containers (detected OSType='$($dockerInfo.Stdout.Trim())')"
}
$imgInspect = Invoke-ProcessWithTimeout -FilePath "docker" -ArgumentList @("image", "inspect", $DockerImage, "--format", "{{.Id}}") -LogFile "" -TimeoutSec 20
if ($imgInspect.ExitCode -ne 0 -or [string]::IsNullOrWhiteSpace($imgInspect.Stdout.Trim())) {
    Fail-Exit 3 "ERROR_PREREQ: Docker image not found locally: $DockerImage"
}
$ImageId = $imgInspect.Stdout.Trim()

# Validate PilotConfig + UTC dates inside lightweight Docker container (works even if host has no PyYAML)
$PilotCfgCheckScript = @'
import json, os, sys
from pathlib import Path
import yaml
sys.path.insert(0, "/repo_check")
from src.common.validation import validate_config, timestamp

cfg = validate_config(os.environ["PILOT_CFG_IN"])
t_start = os.environ.get("ARG_START", "").strip()
t_end = os.environ.get("ARG_END", "").strip()
if not t_start:
    t_start = cfg["integration"].get("start_utc") or ""
    t_end = cfg["integration"].get("end_utc") or ""
if not t_start or not t_end:
    raise ValueError("Target window start/end missing in both CLI arguments and PilotConfig integration.start_utc/end_utc")
if timestamp(t_start) >= timestamp(t_end):
    raise ValueError(f"Invalid target UTC window: {t_start} >= {t_end}")

cfg_out = dict(cfg)
cfg_out["project"] = dict(cfg["project"], data_root="data", fixture_mode=False)
cfg_out["processing"] = dict(cfg["processing"], spark_master=os.environ["ARG_MASTER"], spark_driver_memory=os.environ["ARG_MEM"])
cfg_out["integration"] = dict(cfg["integration"], start_utc=t_start, end_utc=t_end)
print(json.dumps({"start_utc": t_start, "end_utc": t_end, "region_id": cfg_out["integration"]["region_id"], "normalized_yaml": yaml.safe_dump(cfg_out, sort_keys=False, allow_unicode=True)}))
'@
$cfgCheckRes = Invoke-ProcessWithTimeout -FilePath "docker" -ArgumentList @(
    "run", "--rm", "--network", "none",
    "-e", "PILOT_CFG_IN=/in/pilot.yaml",
    "-e", "ARG_START=$TargetStartUtc",
    "-e", "ARG_END=$TargetEndUtc",
    "-e", "ARG_MASTER=$SparkMaster",
    "-e", "ARG_MEM=$SparkDriverMemory",
    "-v", "${PilotConfig}:/in/pilot.yaml:ro",
    "-v", "${RepoRoot}:/repo_check:ro",
    $DockerImage,
    "python3", "-c", ($PilotCfgCheckScript.Replace("`r`n", "`n"))
) -LogFile "" -TimeoutSec 30
if ($cfgCheckRes.ExitCode -ne 0) {
    Fail-Exit 3 ("ERROR_CONFIG: PilotConfig / target window validation failed: " + $cfgCheckRes.Stderr.Trim())
}
$cfgMeta = ($cfgCheckRes.Stdout.Trim() -split "`n" | Select-Object -Last 1) | ConvertFrom-Json
$TargetStartUtc = [string]$cfgMeta.start_utc
$TargetEndUtc = [string]$cfgMeta.end_utc

# 3. Inspect Git / clean source provenance BEFORE creating RunDir
$SourceMode = "filesystem_source_snapshot"
$HeadCommit = $null
$BranchName = $null
$SourceDirty = $null

$gitTopRes = Invoke-ProcessWithTimeout -FilePath "git" -ArgumentList @("-C", $RepoRoot, "rev-parse", "--show-toplevel") -LogFile "" -TimeoutSec 15
if ($gitTopRes.ExitCode -eq 0 -and -not [string]::IsNullOrWhiteSpace($gitTopRes.Stdout)) {
    $gitTop = Resolve-CallerPath $gitTopRes.Stdout.Trim()
    if ($gitTop.Equals($RepoRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
        $HeadCommit = (& git -C $RepoRoot rev-parse HEAD 2>$null).Trim()
        $BranchName = (& git -C $RepoRoot branch --show-current 2>$null).Trim()
        $dirtyTracked = @(& git -C $RepoRoot status --porcelain --untracked-files=no)
        $dirtyCodeUntracked = @(& git -C $RepoRoot status --porcelain -- src contracts scripts configs pyproject.toml)
        if ($dirtyTracked.Count -eq 0 -and $dirtyCodeUntracked.Count -eq 0) {
            $SourceMode = "git_archive_head"
            $SourceDirty = $false
        } else {
            $SourceMode = "working_tree_clean_subset"
            $SourceDirty = $true
            $HeadCommit = "$HeadCommit+dirty"
        }
    }
}

$RunId = Split-Path -Path $RunDir -Leaf
$RunStartUtc = Get-UtcNowIso
$RunStopwatch = [System.Diagnostics.Stopwatch]::StartNew()
$RunRelPosix = $RunDir.Substring($RepoRoot.Length + 1).Replace("\", "/")

# 4. Create fresh isolated RunDir structure
$Dirs = @(
    $RunDir,
    (Join-Path $RunDir "configs"),
    (Join-Path $RunDir "logs"),
    (Join-Path $RunDir "metrics"),
    (Join-Path $RunDir "full\silver"),
    (Join-Path $RunDir "full\curated"),
    (Join-Path $RunDir "full\reports"),
    (Join-Path $RunDir "scoped_target\curated"),
    (Join-Path $RunDir "event_output\batches"),
    (Join-Path $RunDir "event_output\events"),
    (Join-Path $RunDir "tmp"),
    (Join-Path $RunDir "runner_snapshot")
)
foreach ($d in $Dirs) {
    New-Item -ItemType Directory -Path $d -Force | Out-Null
}

Copy-Item -LiteralPath $PSCommandPath -Destination (Join-Path $RunDir "runner_snapshot\run_e2e_local.ps1") -Force

# 5. Build clean source tar snapshot (NEVER uses stale /app in image; never includes .env/secrets/data/reports)
$SourceTar = Join-Path $RunDir "tmp\source_snapshot.tar"
if ($SourceMode -eq "git_archive_head") {
    & git -C $RepoRoot archive --format=tar --output=$SourceTar HEAD
    if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $SourceTar)) {
        Fail-Exit 4 "ERROR_SOURCE: Failed to build clean git archive HEAD"
    }
} else {
    $TarPy = @'
import os, tarfile
from pathlib import Path

repo = Path("/repo_in")
out_tar = Path("/out_tmp/source_snapshot.tar")
allowed_dirs = ("src", "contracts", "configs", "scripts")
allowed_files = ("pyproject.toml",)
excluded_names = {"__pycache__", ".venv", ".env", ".cdsapirc"}
excluded_suffixes = {".pyc", ".pyo", ".pem", ".key"}

def is_safe(rel_parts):
    if any(p in excluded_names or p.startswith(".env") for p in rel_parts):
        return False
    return True

with tarfile.open(out_tar, "w") as tf:
    for fn in allowed_files:
        p = repo / fn
        if p.is_file():
            tf.add(p, arcname=fn)
    for d in allowed_dirs:
        base = repo / d
        if not base.is_dir():
            continue
        for item in sorted(base.rglob("*")):
            if item.is_symlink():
                continue
            rel = item.relative_to(repo)
            if not is_safe(rel.parts) or item.suffix.lower() in excluded_suffixes:
                continue
            if item.is_file():
                tf.add(item, arcname=rel.as_posix())
print("SOURCE_TAR_BUILT")
'@
    $tarTmpDir = Split-Path -Parent $SourceTar
    $tarRes = Invoke-ProcessWithTimeout -FilePath "docker" -ArgumentList @(
        "run", "--rm", "--network", "none",
        "-v", "${RepoRoot}:/repo_in:ro",
        "-v", "${tarTmpDir}:/out_tmp:rw",
        $DockerImage,
        "python3", "-c", ($TarPy.Replace("`r`n", "`n"))
    ) -LogFile (Join-Path $RunDir "logs\00_source_snapshot.log") -TimeoutSec 60
    if ($tarRes.ExitCode -ne 0 -or -not (Test-Path -LiteralPath $SourceTar)) {
        Fail-Exit 4 "ERROR_SOURCE: Failed to build filesystem source snapshot (exit $($tarRes.ExitCode))"
    }
}
$SourceTarSha = Get-Sha256Hex $SourceTar

# 6. Write run configs (normalized pilot copy + dashboard copy via Docker Python so host PyYAML is optional)
$RunPilotCfg = Join-Path $RunDir "configs\project.pilot.yaml"
$RunDashCfg = Join-Path $RunDir "configs\project.dashboard.yaml"
$MetricsDir = Join-Path $RunDir "metrics"
$PilotCfgOrigSha = Get-Sha256Hex $PilotConfig
Write-LfFile $RunPilotCfg ([string]$cfgMeta.normalized_yaml)
$PilotCfgRunSha = Get-Sha256Hex $RunPilotCfg

$DashGenPy = @'
import hashlib, json, os
from pathlib import Path
import yaml

src_cfg = Path("/in/run_pilot.yaml")
dst_cfg = Path("/out/configs/project.dashboard.yaml")
rel = os.environ["RUN_REL_POSIX"]
cfg = yaml.safe_load(src_cfg.read_text(encoding="utf-8"))
orig_storage = dict(cfg["storage"])
cfg["project"]["fixture_mode"] = False
cfg["storage"]["silver"] = f"{rel}/full/silver"
cfg["storage"]["curated"] = f"{rel}/scoped_target/curated"
cfg["storage"]["events"] = f"{rel}/event_output/events"
cfg["storage"]["demo"] = f"{rel}/tmp/demo"

text = "# Auto-generated portable E2E Dashboard config (science thresholds unchanged)\n" + yaml.safe_dump(cfg, sort_keys=False, allow_unicode=True)
dst_cfg.write_text(text, encoding="utf-8")

prov = {
    "source_config": os.environ["ORIG_CFG_NAME"],
    "source_sha256": os.environ["ORIG_CFG_SHA"],
    "run_pilot_config_sha256": hashlib.sha256(src_cfg.read_bytes()).hexdigest(),
    "dashboard_config_sha256": hashlib.sha256(dst_cfg.read_bytes()).hexdigest(),
    "changed_fields": {
        f"storage.{k}": {"from": orig_storage[k], "to": cfg["storage"][k]}
        for k in ("silver", "curated", "events", "demo")
    },
    "science_thresholds_unchanged": True,
}
Path("/out/metrics/config_provenance.json").write_text(json.dumps(prov, indent=2) + "\n", encoding="utf-8")
'@
$dashGenRes = Invoke-ProcessWithTimeout -FilePath "docker" -ArgumentList @(
    "run", "--rm", "--network", "none",
    "-e", "RUN_REL_POSIX=$RunRelPosix",
    "-e", "ORIG_CFG_NAME=$(Split-Path -Leaf $PilotConfig)",
    "-e", "ORIG_CFG_SHA=$PilotCfgOrigSha",
    "-v", "${RunPilotCfg}:/in/run_pilot.yaml:ro",
    "-v", "${RunDir}\configs:/out/configs:rw",
    "-v", "${MetricsDir}:/out/metrics:rw",
    $DockerImage,
    "python3", "-c", ($DashGenPy.Replace("`r`n", "`n"))
) -LogFile (Join-Path $RunDir "logs\00_config_gen.log") -TimeoutSec 30
if ($dashGenRes.ExitCode -ne 0 -or -not (Test-Path -LiteralPath $RunDashCfg)) {
    Fail-Exit 4 "ERROR_CONFIG: Failed generating dashboard config (exit $($dashGenRes.ExitCode))"
}
$DashCfgSha = Get-Sha256Hex $RunDashCfg

# Initialize stage metrics CSV
$StageCsv = Join-Path $MetricsDir "stage_metrics.csv"
"run_id,stage,status,exit_code,start_utc,end_utc,elapsed_sec,free_ram_gb_before,free_ram_gb_after,details" | Set-Content -Path $StageCsv -Encoding UTF8
$StageResults = [System.Collections.Generic.List[object]]::new()

function Record-Stage(
    [string]$Stage,
    [string]$Status,
    [int]$ExitCode,
    [string]$StartUtc,
    [string]$EndUtc,
    [double]$ElapsedSec,
    [double]$RamBefore,
    [double]$RamAfter,
    [string]$Details
) {
    $safeDetails = ($Details -replace '[\r\n]+', ' ' -replace '"', "'")
    $line = '"{0}","{1}","{2}",{3},"{4}","{5}",{6},{7},{8},"{9}"' -f `
        $RunId, $Stage, $Status, $ExitCode, $StartUtc, $EndUtc, `
        ([math]::Round($ElapsedSec, 3)), $RamBefore, $RamAfter, $safeDetails
    Add-Content -Path $StageCsv -Value $line -Encoding UTF8
    $StageResults.Add([ordered]@{
        stage = $Stage
        status = $Status
        exit_code = $ExitCode
        start_utc = $StartUtc
        end_utc = $EndUtc
        elapsed_sec = [math]::Round($ElapsedSec, 3)
        free_ram_gb_before = $RamBefore
        free_ram_gb_after = $RamAfter
        details = $safeDetails
    })
}

function Write-RunSummary([string]$FinalStatus, [string]$FailedStage, [string]$ErrorMsg) {
    $RunStopwatch.Stop()
    $summary = [ordered]@{
        run_id = $RunId
        status = $FinalStatus
        failed_stage = $FailedStage
        error = $ErrorMsg
        started_utc = $RunStartUtc
        finished_utc = Get-UtcNowIso
        total_elapsed_sec = [math]::Round($RunStopwatch.Elapsed.TotalSeconds, 3)
        repo_root = $RepoRoot
        source_mode = $SourceMode
        git_commit = $HeadCommit
        git_branch = $BranchName
        source_dirty = $SourceDirty
        source_archive_sha256 = $SourceTarSha
        docker_image = $DockerImage
        docker_image_id = $ImageId
        docker_cpus = $DockerCpus
        docker_memory = $DockerMemory
        spark_master = $SparkMaster
        spark_driver_memory = $SparkDriverMemory
        raw_dir = $RawDir
        pilot_config_source = $PilotConfig
        pilot_config_source_sha256 = $PilotCfgOrigSha
        run_pilot_config_sha256 = $PilotCfgRunSha
        dashboard_config_path = $RunDashCfg
        dashboard_config_sha256 = $DashCfgSha
        batch_id = $BatchId
        sequence = $Sequence
        target_start_utc = $TargetStartUtc
        target_end_utc = $TargetEndUtc
        host_total_ram_gb = Get-TotalRamGb
        host_free_ram_gb_end = Get-FreeRamGb
        stages = $StageResults
    }
    Write-LfFile (Join-Path $MetricsDir "run_summary.json") ($summary | ConvertTo-Json -Depth 6)
}

function Invoke-DockerStage(
    [string]$StageName,
    [string[]]$VolumeMounts,
    [string[]]$ExtraEnv,
    [string]$ShellScriptText
) {
    $ramBefore = Get-FreeRamGb
    $startUtc = Get-UtcNowIso
    if ($MinFreeRamGb -gt 0 -and $ramBefore -ge 0 -and $ramBefore -lt $MinFreeRamGb) {
        $endUtc = Get-UtcNowIso
        $msg = "Host Free RAM ${ramBefore} GB below threshold ${MinFreeRamGb} GB"
        Record-Stage $StageName "FAIL" 137 $startUtc $endUtc 0 $ramBefore $ramBefore $msg
        Write-RunSummary "FAILED" $StageName $msg
        Fail-Exit 137 "FAIL_CLOSED [$StageName]: $msg"
    }

    $shFile = Join-Path $RunDir ("tmp\" + $StageName + ".sh")
    Write-LfFile $shFile $ShellScriptText

    $cname = "local-e2e-" + ($StageName -replace '[^a-zA-Z0-9_-]', '-') + "-" + (Get-Random -Minimum 1000 -Maximum 9999)
    $dockerArgs = [System.Collections.Generic.List[string]]::new()
    foreach ($a in @("run", "--rm", "--name", $cname, "--network", "none", "--hostname", "localhost",
                     "--cpus=$DockerCpus", "--memory=$DockerMemory", "--memory-swap=$DockerMemory",
                     "-e", "TZ=UTC", "-e", "PYTHONPATH=/run", "-e", "PYTHONDONTWRITEBYTECODE=1")) {
        $dockerArgs.Add($a)
    }
    foreach ($ev in $ExtraEnv) {
        $dockerArgs.Add("-e")
        $dockerArgs.Add($ev)
    }
    $dockerArgs.Add("-v"); $dockerArgs.Add("${SourceTar}:/in/source_snapshot.tar:ro")
    $dockerArgs.Add("-v"); $dockerArgs.Add("${shFile}:/in/stage.sh:ro")
    foreach ($m in $VolumeMounts) {
        $dockerArgs.Add("-v")
        $dockerArgs.Add($m)
    }
    $dockerArgs.Add($DockerImage)
    $dockerArgs.Add("sh")
    $dockerArgs.Add("/in/stage.sh")

    $logFile = Join-Path $RunDir ("logs\" + $StageName + ".log")
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $res = Invoke-ProcessWithTimeout -FilePath "docker" -ArgumentList $dockerArgs.ToArray() -LogFile $logFile -TimeoutSec $StageTimeoutSec
    $sw.Stop()
    if ($res.TimedOut) {
        try { & docker rm -f $cname 2>$null | Out-Null } catch {}
    }
    $ramAfter = Get-FreeRamGb
    $endUtc = Get-UtcNowIso

    if ($res.ExitCode -ne 0) {
        $tail = ($res.Stdout + "`n" + $res.Stderr).Trim()
        if ($tail.Length -gt 300) { $tail = $tail.Substring($tail.Length - 300) }
        Record-Stage $StageName "FAIL" $res.ExitCode $startUtc $endUtc $sw.Elapsed.TotalSeconds $ramBefore $ramAfter $tail
        Write-RunSummary "FAILED" $StageName "Stage $StageName exited with code $($res.ExitCode)"
        Fail-Exit $res.ExitCode "FAIL_CLOSED [$StageName]: exit_code=$($res.ExitCode). See $logFile"
    }

    $summaryLine = ($res.Stdout -split "`n" | Where-Object { $_ -match "^STAGE_OK:" } | Select-Object -Last 1)
    if (-not $summaryLine) { $summaryLine = "Completed exit=0" }
    Record-Stage $StageName "PASS" 0 $startUtc $endUtc $sw.Elapsed.TotalSeconds $ramBefore $ramAfter $summaryLine
    Write-Output "[$StageName] PASS ($([math]::Round($sw.Elapsed.TotalSeconds, 2))s) | $summaryLine"
}

Write-Output "=== STARTING PORTABLE LOCAL E2E RUN: $RunId ==="
Write-Output "RepoRoot=$RepoRoot | SourceMode=$SourceMode | SourceSha=$($SourceTarSha.Substring(0,12)) | Image=$DockerImage"

# ---------------------------------------------------------------------------
# STAGE 1: Raw validation (manifests, SHA-256, 1:1 pairing, Silver raw validators)
# ---------------------------------------------------------------------------
$Stage1Sh = @'
set -eu
mkdir -p /run
tar -xf /in/source_snapshot.tar -C /run
cp /in/project.pilot.yaml /run/configs/project.pilot.yaml
cd /run
export PYTHONPATH=/run
python3 - <<'PY'
import hashlib, json, subprocess, sys
from pathlib import Path
from src.common.validation import validate_config
from src.processing.openaq_manifest import verify_manifests
from src.processing.firms import verified_firms_files
from src.processing.era5 import verified_files

root = Path("/run")
cfg = validate_config(root / "configs/project.pilot.yaml")
raw_root = root / "data/raw"

manifests = sorted(raw_root.rglob("*.manifest.json"))
all_files = sorted(p for p in raw_root.rglob("*") if p.is_file())
data_files = [p for p in all_files if not p.name.endswith(".manifest.json")]
if not manifests:
    raise RuntimeError("No manifest files found in raw_root")
if len(manifests) != len(data_files):
    raise RuntimeError(f"Manifest/data count mismatch: manifests={len(manifests)} data_files={len(data_files)}")

referenced = set()
for mf in manifests:
    m = json.loads(mf.read_text(encoding="utf-8"))
    if m.get("schema_version") != "manifest-v1":
        raise ValueError(f"Invalid schema_version in {mf}")
    rel = m.get("file")
    if not isinstance(rel, str):
        raise ValueError(f"Missing file field in {mf}")
    fp = (root / rel).resolve()
    if not fp.is_relative_to(raw_root.resolve()) or not fp.is_file():
        raise ValueError(f"Missing/unsafe data file referenced by {mf}: {rel}")
    raw_bytes = fp.read_bytes()
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    if len(raw_bytes) != m.get("bytes") or actual_sha != m.get("sha256"):
        raise ValueError(f"Checksum/size mismatch for {rel}")
    referenced.add(fp)

unreferenced = [p.relative_to(raw_root).as_posix() for p in data_files if p.resolve() not in referenced]
if unreferenced:
    raise ValueError(f"Unreferenced raw data files: {unreferenced}")

aq_hours, aq_locs = verify_manifests(root, cfg["project"]["data_root"])
firms_groups, firms_rows = verified_firms_files(root, cfg["project"]["data_root"])
era5_files = verified_files(root, cfg["project"]["data_root"])

tree = {}
total_bytes = 0
for p in all_files:
    b = p.read_bytes()
    total_bytes += len(b)
    tree[p.relative_to(raw_root).as_posix()] = {"bytes": len(b), "sha256": hashlib.sha256(b).hexdigest()}
tree_sha = hashlib.sha256(json.dumps(tree, sort_keys=True).encode()).hexdigest()

inv = {
    "manifest_pairs": len(manifests),
    "total_files": len(all_files),
    "total_bytes": total_bytes,
    "tree_sha256": tree_sha,
    "validators": {
        "openaq_hours": len(aq_hours),
        "openaq_locations": len(aq_locs),
        "firms_header_groups": len(firms_groups),
        "firms_total_rows": firms_rows,
        "era5_verified_files": len(era5_files),
    },
    "runtime": {
        "python": sys.version.split()[0],
        "pyspark": __import__("pyspark").__version__,
        "java": subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT, text=True).splitlines()[0],
    },
}
Path("/out/metrics/raw_inventory.json").write_text(json.dumps(inv, indent=2) + "\n", encoding="utf-8")
print(f"STAGE_OK: pairs={len(manifests)} files={len(all_files)} bytes={total_bytes} tree_sha={tree_sha[:12]} aq={len(aq_hours)}+{len(aq_locs)} firms_rows={firms_rows} era5={len(era5_files)}")
PY
'@

Invoke-DockerStage -StageName "01_raw_validation" -VolumeMounts @(
    "${RawDir}:/run/data/raw:ro",
    "${RunPilotCfg}:/in/project.pilot.yaml:ro",
    "${MetricsDir}:/out/metrics:rw"
) -ExtraEnv @() -ShellScriptText $Stage1Sh

# ---------------------------------------------------------------------------
# STAGES 2-7: Six sequential Spark jobs + contract validation
# ---------------------------------------------------------------------------
$FullSilver = Join-Path $RunDir "full\silver"
$FullCurated = Join-Path $RunDir "full\curated"
$FullReports = Join-Path $RunDir "full\reports"

$SparkJobs = @(
    @{ Stage = "02_spark_openaq";       Module = "src.processing.openaq";                     Tier = "silver";  Table = "air_quality_hourly" },
    @{ Stage = "03_spark_firms";        Module = "src.processing.firms";                      Tier = "silver";  Table = "fire_hotspots" },
    @{ Stage = "04_spark_era5";         Module = "src.processing.era5";                       Tier = "silver";  Table = "weather_hourly" },
    @{ Stage = "05_spark_aq_baseline";  Module = "src.processing.air_quality_baseline";       Tier = "curated"; Table = "air_quality_baseline" },
    @{ Stage = "06_spark_aq_context";   Module = "src.processing.air_quality_context_hourly"; Tier = "curated"; Table = "air_quality_context_hourly" },
    @{ Stage = "07_spark_fire_context"; Module = "src.processing.fire_hotspots_context";      Tier = "curated"; Table = "fire_hotspots_context" }
)

$SparkJobSh = @'
set -eu
mkdir -p /run
tar -xf /in/source_snapshot.tar -C /run
cp /in/project.pilot.yaml /run/configs/project.pilot.yaml
cd /run
export PYTHONPATH=/run
python3 -m "$STAGE_MOD" --config configs/project.pilot.yaml
python3 - <<'PY'
import json, os
from pathlib import Path
from pyspark.sql import SparkSession

tier = os.environ["STAGE_TIER"]
table = os.environ["STAGE_TBL"]
master = os.environ["SPARK_MASTER"]
driver_mem = os.environ["SPARK_DRIVER_MEM"]

out_dir = Path("/run/data") / tier / table
if not (out_dir / "_SUCCESS").is_file():
    raise RuntimeError(f"Missing _SUCCESS in {out_dir}")
parquets = list(out_dir.glob("*.parquet"))
if not parquets:
    raise RuntimeError(f"No parquet files in {out_dir}")

registry = json.loads(Path("/run/contracts/schemas/table_contracts.json").read_text(encoding="utf-8"))["tables"][table]
expected_fields = registry["fields"]
key_cols = registry["key"]

spark = (SparkSession.builder.appName(f"Validate-{table}")
         .master(master).config("spark.driver.memory", driver_mem)
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
try:
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.parquet(str(out_dir))
    if set(df.columns) != set(expected_fields):
        raise ValueError(f"{table}: columns mismatch actual={sorted(df.columns)} expected={sorted(expected_fields)}")
    for col, kind in expected_fields.items():
        expected_type = kind.removesuffix("?").replace("utc", "timestamp")
        actual_type = df.schema[col].dataType.simpleString()
        if actual_type != expected_type:
            raise ValueError(f"{table}.{col}: type mismatch actual={actual_type} expected={expected_type}")
    total = df.count()
    distinct_keys = df.select(*key_cols).distinct().count()
    if total == 0:
        raise ValueError(f"{table}: 0 rows produced")
    if total != distinct_keys:
        raise ValueError(f"{table}: duplicate keys total={total} distinct={distinct_keys}")
    null_key_rows = sum(df.filter(df[k].isNull()).count() for k in key_cols)
    if null_key_rows > 0:
        raise ValueError(f"{table}: null key values count={null_key_rows}")
    extra = {}
    if table == "air_quality_baseline":
        extra["usable_rows"] = df.filter(df["is_usable"] == True).count()
    if "weather_grid_id" in df.columns:
        extra["weather_matched_rows"] = df.filter(df["weather_grid_id"].isNotNull()).count()
    res = {"tier": tier, "table": table, "rows": total, "distinct_keys": distinct_keys, "parquet_files": len(parquets), **extra}
    Path(f"/out/metrics/table_{table}.json").write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
    print(f"STAGE_OK: {tier}/{table} rows={total} keys_unique={distinct_keys} parquets={len(parquets)} extra={extra}")
finally:
    spark.stop()
PY
'@

foreach ($job in $SparkJobs) {
    Invoke-DockerStage -StageName $job.Stage -VolumeMounts @(
        "${RawDir}:/run/data/raw:ro",
        "${FullSilver}:/run/data/silver:rw",
        "${FullCurated}:/run/data/curated:rw",
        "${FullReports}:/run/data/reports:rw",
        "${RunPilotCfg}:/in/project.pilot.yaml:ro",
        "${MetricsDir}:/out/metrics:rw"
    ) -ExtraEnv @(
        "STAGE_MOD=$($job.Module)",
        "STAGE_TIER=$($job.Tier)",
        "STAGE_TBL=$($job.Table)",
        "SPARK_MASTER=$SparkMaster",
        "SPARK_DRIVER_MEM=$SparkDriverMemory"
    ) -ShellScriptText $SparkJobSh
}

# ---------------------------------------------------------------------------
# STAGE 8: Scope three Curated tables into a SEPARATE directory [start, end)
# ---------------------------------------------------------------------------
$ScopedCurated = Join-Path $RunDir "scoped_target\curated"
$Stage8Sh = @'
set -eu
mkdir -p /run
tar -xf /in/source_snapshot.tar -C /run
cd /run
export PYTHONPATH=/run
python3 - <<'PY'
import json, os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

target_start = os.environ["TARGET_START_UTC"]
target_end = os.environ["TARGET_END_UTC"]
master = os.environ["SPARK_MASTER"]
driver_mem = os.environ["SPARK_DRIVER_MEM"]

src_root = Path("/in/full_curated")
dst_root = Path("/out/scoped_curated")
tables = ("air_quality_baseline", "air_quality_context_hourly", "fire_hotspots_context")
registry = json.loads(Path("/run/contracts/schemas/table_contracts.json").read_text(encoding="utf-8"))["tables"]

spark = (SparkSession.builder.appName("PortableE2E-Scope-Curated")
         .master(master).config("spark.driver.memory", driver_mem)
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
try:
    spark.sparkContext.setLogLevel("ERROR")
    lo = F.to_timestamp(F.lit(target_start), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    hi = F.to_timestamp(F.lit(target_end), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    report = {"target_start_utc": target_start, "target_end_utc": target_end, "tables": {}}
    for table in tables:
        src_path = src_root / table
        dst_path = dst_root / table
        if not (src_path / "_SUCCESS").is_file():
            raise FileNotFoundError(f"Missing _SUCCESS in full curated {table}")
        if dst_path.exists():
            raise FileExistsError(f"Refusing to overwrite scoped table: {dst_path}")
        full_df = spark.read.parquet(str(src_path))
        sliced = full_df.filter((F.col("timestamp_utc") >= lo) & (F.col("timestamp_utc") < hi))
        sliced.write.mode("errorifexists").parquet(str(dst_path))
        if not (dst_path / "_SUCCESS").is_file():
            raise RuntimeError(f"Missing _SUCCESS after scoping {table}")
        out_df = spark.read.parquet(str(dst_path))
        out_count = out_df.count()
        expected_count = sliced.count()
        if out_count != expected_count:
            raise ValueError(f"{table}: scoped row count mismatch {out_count} != {expected_count}")
        out_of_bounds = out_df.filter((F.col("timestamp_utc") < lo) | (F.col("timestamp_utc") >= hi)).count()
        if out_of_bounds != 0:
            raise ValueError(f"{table}: out-of-window rows found: {out_of_bounds}")
        if out_df.subtract(sliced).count() != 0 or sliced.subtract(out_df).count() != 0:
            raise ValueError(f"{table}: scoped rows differ from full-history slice")
        keys = registry[table]["key"]
        if out_df.select(*keys).distinct().count() != out_count:
            raise ValueError(f"{table}: duplicate keys after scoping")
        bounds = out_df.agg(
            F.date_format(F.min("timestamp_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("min_ts"),
            F.date_format(F.max("timestamp_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("max_ts"),
        ).collect()[0]
        rec = {"rows": out_count, "min_ts": bounds["min_ts"], "max_ts": bounds["max_ts"], "exact_match_full_slice": True}
        if table == "air_quality_baseline":
            rec["usable_rows"] = out_df.filter(F.col("is_usable") == True).count()
        if "weather_grid_id" in out_df.columns:
            rec["weather_matched_rows"] = out_df.filter(F.col("weather_grid_id").isNotNull()).count()
        report["tables"][table] = rec
    Path("/out/metrics/scope_validation.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    t = report["tables"]
    print(f"STAGE_OK: aq_base={t['air_quality_baseline']['rows']} aq_ctx={t['air_quality_context_hourly']['rows']} (wx={t['air_quality_context_hourly']['weather_matched_rows']}) fire_ctx={t['fire_hotspots_context']['rows']} (wx={t['fire_hotspots_context']['weather_matched_rows']})")
finally:
    spark.stop()
PY
'@

Invoke-DockerStage -StageName "08_scope_curated" -VolumeMounts @(
    "${FullCurated}:/in/full_curated:ro",
    "${ScopedCurated}:/out/scoped_curated:rw",
    "${MetricsDir}:/out/metrics:rw"
) -ExtraEnv @(
    "TARGET_START_UTC=$TargetStartUtc",
    "TARGET_END_UTC=$TargetEndUtc",
    "SPARK_MASTER=$SparkMaster",
    "SPARK_DRIVER_MEM=$SparkDriverMemory"
) -ShellScriptText $Stage8Sh

# ---------------------------------------------------------------------------
# STAGE 9: Publish curated_snapshot_v1 via src.events.cli publish
# ---------------------------------------------------------------------------
$BatchesDir = Join-Path $RunDir "event_output\batches"
$EventsDir = Join-Path $RunDir "event_output\events"

$Stage9Sh = @'
set -eu
mkdir -p /run
tar -xf /in/source_snapshot.tar -C /run
cp /in/project.pilot.yaml /run/configs/project.pilot.yaml
cd /run
export PYTHONPATH=/run
python3 -m src.events.cli publish \
  --config configs/project.pilot.yaml \
  --curated-dir data/curated \
  --batches-dir data/curated_batches \
  --batch-id "$BATCH_ID" \
  --sequence "$BATCH_SEQ"
python3 - <<'PY'
import json, os
from pathlib import Path
from src.events.handoff import inventory, read_manifest, sha

batch_dir = Path("/run/data/curated_batches") / os.environ["BATCH_ID"]
manifest = read_manifest(batch_dir)
if inventory(batch_dir) != manifest["files"]:
    raise ValueError("Published snapshot inventory does not match ready.json")
info = {
    "batch_id": manifest["batch_id"],
    "sequence": manifest["sequence"],
    "protocol": manifest["protocol"],
    "mode": manifest["mode"],
    "completed_at_utc": manifest["completed_at_utc"],
    "file_count": len(manifest["files"]),
    "ready_sha256": sha(batch_dir / "ready.json"),
}
Path("/out/metrics/publish_validation.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
print(f"STAGE_OK: batch={info['batch_id']} seq={info['sequence']} files={info['file_count']} ready_sha={info['ready_sha256'][:12]}")
PY
'@

Invoke-DockerStage -StageName "09_event_publish" -VolumeMounts @(
    "${ScopedCurated}:/run/data/curated:ro",
    "${BatchesDir}:/run/data/curated_batches:rw",
    "${EventsDir}:/run/data/events:rw",
    "${RunPilotCfg}:/in/project.pilot.yaml:ro",
    "${MetricsDir}:/out/metrics:rw"
) -ExtraEnv @(
    "BATCH_ID=$BatchId",
    "BATCH_SEQ=$Sequence"
) -ShellScriptText $Stage9Sh

# ---------------------------------------------------------------------------
# STAGE 10: Detect & atomically write events.json via src.events.cli run
# ---------------------------------------------------------------------------
$Stage10Sh = @'
set -eu
mkdir -p /run
tar -xf /in/source_snapshot.tar -C /run
cp /in/project.pilot.yaml /run/configs/project.pilot.yaml
cd /run
export PYTHONPATH=/run
python3 -m src.events.cli run --config configs/project.pilot.yaml --batches-dir data/curated_batches
python3 - <<'PY'
import json, os
from collections import Counter
from pathlib import Path
from src.common.validation import read_json, validate_events
from src.events.handoff import sha

batch_id = os.environ["BATCH_ID"]
batch_seq = int(os.environ["BATCH_SEQ"])
events_dir = Path("/run/data/events")
events_path = events_dir / "events.json"
ckpt_path = events_dir / "checkpoint.json"
arch_path = events_dir / "history" / batch_id / "events.json"

for p in (events_path, ckpt_path, arch_path):
    if not p.is_file():
        raise FileNotFoundError(f"Missing expected event artifact: {p}")

events = read_json(events_path)
valid_n = validate_events(events)
ckpt = read_json(ckpt_path)
ev_sha = sha(events_path)
arch_sha = sha(arch_path)
if ev_sha != ckpt["events_sha256"] or ev_sha != arch_sha:
    raise ValueError(f"Event SHA mismatch: events={ev_sha} ckpt={ckpt['events_sha256']} arch={arch_sha}")
if ckpt["event_count"] != len(events) or ckpt["batch_id"] != batch_id or ckpt["sequence"] != batch_seq:
    raise ValueError(f"Checkpoint metadata mismatch: {ckpt}")
if any(not e.get("evidence_ids") for e in events):
    raise ValueError("Event missing evidence_ids")

types = Counter(e["event_type"] for e in events)
sevs = Counter(e["severity"] for e in events)
wx_nonnull = Counter(e["event_type"] for e in events if e.get("weather_context") is not None)
info = {
    "total_events": len(events),
    "validated_events": valid_n,
    "by_type": dict(types),
    "by_severity": dict(sevs),
    "weather_nonnull_by_type": dict(wx_nonnull),
    "events_sha256": ev_sha,
    "archive_sha256": arch_sha,
    "checkpoint_sha256": sha(ckpt_path),
    "checkpoint": ckpt,
}
Path("/out/metrics/event_validation.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
print(f"STAGE_OK: total={len(events)} aq={types.get('AIR_QUALITY_ANOMALY',0)} fire={types.get('FIRE_HOTSPOT_CLUSTER',0)} events_sha={ev_sha[:12]}")
PY
'@

Invoke-DockerStage -StageName "10_event_run" -VolumeMounts @(
    "${BatchesDir}:/run/data/curated_batches:ro",
    "${EventsDir}:/run/data/events:rw",
    "${RunPilotCfg}:/in/project.pilot.yaml:ro",
    "${MetricsDir}:/out/metrics:rw"
) -ExtraEnv @(
    "BATCH_ID=$BatchId",
    "BATCH_SEQ=$Sequence"
) -ShellScriptText $Stage10Sh

# ---------------------------------------------------------------------------
# STAGE 11: Dashboard config binding & AppTest verification (no external LLM calls)
# ---------------------------------------------------------------------------
if (-not $SkipDashboardCheck) {
    $Stage11Name = "11_dashboard_apptest"
    $ramBefore = Get-FreeRamGb
    $startUtc = Get-UtcNowIso
    $DashCheckPy = @'
import json, os, sys
from pathlib import Path
from streamlit.testing.v1 import AppTest

repo_root = Path(os.environ["REPO_ROOT_PATH"])
run_dir = Path(os.environ["RUN_DIR_PATH"])
cfg_path = Path(os.environ["EVENT_PROJECT_CONFIG"])
sys.path.insert(0, str(repo_root))
from src.common.validation import validate_config, read_json

cfg = validate_config(cfg_path)
events_file = repo_root / cfg["storage"]["events"] / "events.json"
events = read_json(events_file)
expected_total = len(events)
expected_aq = sum(1 for e in events if e["event_type"] == "AIR_QUALITY_ANOMALY")
expected_fire = sum(1 for e in events if e["event_type"] == "FIRE_HOTSPOT_CLUSTER")

at = AppTest.from_file(str(repo_root / "src/dashboard/app.py"), default_timeout=30)
at.run()
if at.exception:
    raise RuntimeError(f"AppTest raised exceptions: {[str(e.value) for e in at.exception]}")

all_md = "\n".join([m.value for m in at.markdown] + [i.value for i in at.info] + [w.value for w in at.warning])
if "SYNTHETIC TEST ONLY" in all_md:
    raise AssertionError("Unexpected synthetic fixture banner shown")
if "DỮ LIỆU LỊCH SỬ" not in all_md:
    raise AssertionError("Historical label 'DỮ LIỆU LỊCH SỬ' not found")

metrics = {m.label: m.value for m in at.metric}
if metrics.get("Tổng sự kiện") != str(expected_total):
    raise AssertionError(f"Expected Tổng sự kiện={expected_total}, got {metrics}")
if metrics.get("AQ · OpenAQ") != str(expected_aq):
    raise AssertionError(f"Expected AQ · OpenAQ={expected_aq}, got {metrics}")
if metrics.get("Fire · FIRMS") != str(expected_fire):
    raise AssertionError(f"Expected Fire · FIRMS={expected_fire}, got {metrics}")

aq_weather_ok = None
if expected_aq > 0:
    ms = [w for w in at.multiselect if w.label == "Lớp sự kiện"][0]
    ms.set_value(["AIR_QUALITY_ANOMALY"]).run()
    if at.exception:
        raise RuntimeError(f"AppTest AQ filter exception: {[str(e.value) for e in at.exception]}")
    if {m.label: m.value for m in at.metric}.get("Tổng sự kiện") != str(expected_aq):
        raise AssertionError("AQ filter count mismatch")
    at.radio(key="page").set_value("Chi tiết sự kiện").run()
    if at.exception:
        raise RuntimeError(f"AppTest AQ detail exception: {[str(e.value) for e in at.exception]}")
    aq_txt = "\n".join([m.value for m in at.markdown] + [f"{m.label}={m.value}" for m in at.metric])
    aq_weather_ok = ("Nhiệt độ" in aq_txt or "Chưa ghép" in aq_txt or "Chưa có" in aq_txt)

fire_missing_wx_ok = None
if expected_fire > 0:
    at.radio(key="page").set_value("Tổng quan & Bản đồ").run()
    ms2 = [w for w in at.multiselect if w.label == "Lớp sự kiện"][0]
    ms2.set_value(["FIRE_HOTSPOT_CLUSTER"]).run()
    if at.exception:
        raise RuntimeError(f"AppTest Fire filter exception: {[str(e.value) for e in at.exception]}")
    at.radio(key="page").set_value("Chi tiết sự kiện").run()
    if at.exception:
        raise RuntimeError(f"AppTest Fire detail exception: {[str(e.value) for e in at.exception]}")
    fire_txt = "\n".join([m.value for m in at.markdown] + [i.value for i in at.info] + [w.value for w in at.warning] + [f"{m.label}={m.value}" for m in at.metric])
    fire_missing_wx_ok = ("Chưa có" in fire_txt or "không có" in fire_txt.lower() or "Chưa ghép" in fire_txt or "Nhiệt độ" in fire_txt)

out = {
    "config_validated": True,
    "events_file": str(events_file),
    "expected_total": expected_total,
    "expected_aq": expected_aq,
    "expected_fire": expected_fire,
    "metrics": metrics,
    "historical_label_present": True,
    "fixture_banner_present": False,
    "aq_detail_checked": aq_weather_ok,
    "fire_detail_checked": fire_missing_wx_ok,
}
(run_dir / "metrics" / "dashboard_apptest.json").write_text(
    json.dumps(out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
)
print(f"STAGE_OK: apptest=PASS total={expected_total} aq={expected_aq} fire={expected_fire}")
'@
    $DashCheckPyPath = Join-Path $RunDir "tmp\dashboard_apptest.py"
    Write-LfFile $DashCheckPyPath $DashCheckPy
    $logFile = Join-Path $RunDir "logs\11_dashboard_apptest.log"
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $res = Invoke-ProcessWithTimeout -FilePath $VenvPython -ArgumentList @($DashCheckPyPath) -LogFile $logFile -TimeoutSec $StageTimeoutSec -EnvOverrides @{
        "EVENT_PROJECT_CONFIG" = $RunDashCfg
        "REPO_ROOT_PATH" = $RepoRoot
        "RUN_DIR_PATH" = $RunDir
        "EVENT_DASHBOARD_FIXTURE" = $null
        "GEMINI_API_KEY" = $null
        "GROQ_API_KEY" = $null
        "PYTHONPATH" = $RepoRoot
    }
    $sw.Stop()
    $ramAfter = Get-FreeRamGb
    $endUtc = Get-UtcNowIso
    if ($res.ExitCode -ne 0) {
        Record-Stage $Stage11Name "FAIL" $res.ExitCode $startUtc $endUtc $sw.Elapsed.TotalSeconds $ramBefore $ramAfter ($res.Stderr.Trim())
        Write-RunSummary "FAILED" $Stage11Name "Dashboard AppTest failed with exit $($res.ExitCode)"
        Fail-Exit $res.ExitCode "FAIL_CLOSED [$Stage11Name]: exit_code=$($res.ExitCode). See $logFile"
    }
    $summaryLine = ($res.Stdout -split "`n" | Where-Object { $_ -match "^STAGE_OK:" } | Select-Object -Last 1)
    Record-Stage $Stage11Name "PASS" 0 $startUtc $endUtc $sw.Elapsed.TotalSeconds $ramBefore $ramAfter $summaryLine
    Write-Output "[$Stage11Name] PASS ($([math]::Round($sw.Elapsed.TotalSeconds, 2))s) | $summaryLine"
}

Write-RunSummary "PASS" "" ""
Write-Output "=== PORTABLE LOCAL E2E RUN COMPLETE: $RunId | TOTAL_ELAPSED=$([math]::Round($RunStopwatch.Elapsed.TotalSeconds, 2))s ==="
Write-Output ("DASHBOARD_CONFIG=" + $RunDashCfg)
Write-Output ("EVENTS_JSON=" + (Join-Path $EventsDir "events.json"))
exit 0
