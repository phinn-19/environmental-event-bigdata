<#
.SYNOPSIS
    One-command portable launcher for Environmental Event Monitoring (Unified Dashboard + optional read-only Cloud Sync).

.DESCRIPTION
    Resolves <RepoRoot> dynamically via $PSScriptRoot (zero hardcoded user paths).
    - Default (no -Sync): Starts Unified Dashboard on 127.0.0.1 using saved operational datasets (works 100% offline).
    - With -Sync: Starts ONE read-only Cloud Sync watcher alongside the Unified Dashboard in a single command.
    - Supports -Action Status, -Action Stop, -ValidateOnly, configurable -Port/-Address, and graceful Ctrl+C cleanup.

    Safety invariants:
    - Localhost (127.0.0.1) only by default; never opens public ports unless explicitly requested.
    - Never calls LLM APIs automatically, never performs HF cloud writes, never enables GitHub scheduling.
    - Never installs Windows services or scheduled tasks.
    - Never passes or prints tokens/credentials in command lines, logs, or status output.
    - Tracks only its own spawned child PIDs (with start-time verification) and never kills unrelated processes.
    - Prevents duplicate Cloud Sync writers in the same RuntimeDir.

.EXAMPLE
    .\scripts\launch_system.ps1
.EXAMPLE
    .\scripts\launch_system.ps1 -Sync
.EXAMPLE
    .\scripts\launch_system.ps1 -Action Status
.EXAMPLE
    .\scripts\launch_system.ps1 -Action Stop
.EXAMPLE
    .\scripts\launch_system.ps1 -ValidateOnly
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $false)]
    [ValidateSet("Start", "Status", "Stop")]
    [string]$Action = "Start",

    [Parameter(Mandatory = $false)]
    [switch]$Sync,

    [Parameter(Mandatory = $false)]
    [switch]$ValidateOnly,

    [Parameter(Mandatory = $false)]
    [string]$SyncConfig = "configs\cloud_sync.yaml",

    [Parameter(Mandatory = $false)]
    [ValidateSet("auto", "recent", "historical")]
    [string]$Dataset = "auto",

    [Parameter(Mandatory = $false)]
    [string]$Namespace = "",

    [Parameter(Mandatory = $false)]
    [ValidateSet("auto", "pyarrow", "spark")]
    [string]$Engine = "auto",

    [Parameter(Mandatory = $false)]
    [double]$Interval = 60.0,

    [Parameter(Mandatory = $false)]
    [string]$Address = "127.0.0.1",

    [Parameter(Mandatory = $false)]
    [int]$Port = 8501,

    [Parameter(Mandatory = $false)]
    [string]$RuntimeDir = "data\system_runtime",

    [Parameter(Mandatory = $false)]
    [string]$PythonExe = "",

    [Parameter(Mandatory = $false)]
    [string]$MockRemoteDir = "",

    [Parameter(Mandatory = $false)]
    [string]$MockAllowedFile = "",

    [Parameter(Mandatory = $false)]
    [switch]$Headless,

    [Parameter(Mandatory = $false)]
    [switch]$Background
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

function Resolve-RepoPath([string]$RawPath) {
    if ([System.IO.Path]::IsPathRooted($RawPath)) {
        return [System.IO.Path]::GetFullPath($RawPath)
    }
    return [System.IO.Path]::GetFullPath((Join-Path $RepoRoot $RawPath))
}

function Resolve-PythonInterpreter {
    if ($PythonExe -ne "") {
        $resolved = Resolve-RepoPath $PythonExe
        if (-not (Test-Path -LiteralPath $resolved)) {
            throw "Specified -PythonExe not found: $resolved"
        }
        return $resolved
    }
    $venvPy = Join-Path $RepoRoot ".venv\Scripts\python.exe"
    if (Test-Path -LiteralPath $venvPy) {
        return $venvPy
    }
    $cmd = Get-Command python -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($null -ne $cmd) {
        return $cmd.Source
    }
    throw "Python interpreter not found (.venv\Scripts\python.exe or PATH python)."
}

function Get-TrackedProcess([hashtable]$Entry) {
    if ($null -eq $Entry -or -not $Entry.ContainsKey("pid") -or $null -eq $Entry["pid"]) {
        return $null
    }
    $pidVal = [int]$Entry["pid"]
    $proc = Get-Process -Id $pidVal -ErrorAction SilentlyContinue
    if ($null -eq $proc) {
        return $null
    }
    # Verify start time matches our recorded spawn time so we NEVER touch an unrelated recycled PID
    if ($Entry.ContainsKey("start_time_utc") -and $Entry["start_time_utc"]) {
        try {
            $actualUtc = $proc.StartTime.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
            if ($actualUtc -ne [string]$Entry["start_time_utc"]) {
                return $null
            }
        } catch {
            return $null
        }
    }
    return $proc
}

function Read-RuntimeState([string]$StatePath) {
    if (-not (Test-Path -LiteralPath $StatePath)) {
        return $null
    }
    try {
        $raw = Get-Content -LiteralPath $StatePath -Raw -Encoding UTF8
        $obj = $raw | ConvertFrom-Json
        $ht = @{}
        foreach ($prop in $obj.PSObject.Properties) {
            if ($prop.Value -is [PSCustomObject]) {
                $sub = @{}
                foreach ($sp in $prop.Value.PSObject.Properties) {
                    $sub[$sp.Name] = $sp.Value
                }
                $ht[$prop.Name] = $sub
            } else {
                $ht[$prop.Name] = $prop.Value
            }
        }
        return $ht
    } catch {
        return $null
    }
}

function Write-RuntimeState([string]$StatePath, [hashtable]$Data) {
    $parent = Split-Path -Parent $StatePath
    New-Item -ItemType Directory -Force -Path $parent | Out-Null
    $json = $Data | ConvertTo-Json -Depth 6
    $tmp = "$StatePath.tmp"
    Set-Content -LiteralPath $tmp -Value $json -Encoding UTF8
    Move-Item -LiteralPath $tmp -Destination $StatePath -Force
}

function Stop-LauncherProcesses([string]$RuntimeAbs, [string]$StatePath, [string]$StopFile) {
    $state = Read-RuntimeState $StatePath
    $stoppedRoles = @()

    # 1. Request graceful stop for Cloud Sync watcher first via sentinel stop-file
    if (Test-Path -LiteralPath $RuntimeAbs) {
        Set-Content -LiteralPath $StopFile -Value (Get-Date).ToUniversalTime().ToString("o") -Encoding Ascii
    }

    if ($null -ne $state) {
        if ($state.ContainsKey("cloud_sync") -and $null -ne $state["cloud_sync"]) {
            $syncProc = Get-TrackedProcess $state["cloud_sync"]
            if ($null -ne $syncProc) {
                $deadline = (Get-Date).AddSeconds(12)
                while ((Get-Date) -lt $deadline) {
                    if ($syncProc.HasExited) { break }
                    Start-Sleep -Milliseconds 250
                }
                if (-not $syncProc.HasExited) {
                    Stop-Process -Id $syncProc.Id -ErrorAction SilentlyContinue
                }
                $stoppedRoles += "cloud_sync(pid=$($syncProc.Id))"
            }
        }
        if ($state.ContainsKey("dashboard") -and $null -ne $state["dashboard"]) {
            $dashProc = Get-TrackedProcess $state["dashboard"]
            if ($null -ne $dashProc) {
                Stop-Process -Id $dashProc.Id -ErrorAction SilentlyContinue
                $deadline = (Get-Date).AddSeconds(8)
                while ((Get-Date) -lt $deadline) {
                    if ($dashProc.HasExited) { break }
                    Start-Sleep -Milliseconds 200
                }
                $stoppedRoles += "dashboard(pid=$($dashProc.Id))"
            }
        }
        Remove-Item -LiteralPath $StatePath -Force -ErrorAction SilentlyContinue
    }
    $pidFile = Join-Path $RuntimeAbs "cloud_sync.pid"
    if (Test-Path -LiteralPath $pidFile) {
        Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
    }
    return $stoppedRoles
}

$SyncConfigAbs = Resolve-RepoPath $SyncConfig
$RuntimeAbs = Resolve-RepoPath $RuntimeDir
$StateFile = Join-Path $RuntimeAbs "launcher_state.json"
$StopFile = Join-Path $RuntimeAbs "cloud_sync.stop"
$SyncPidFile = Join-Path $RuntimeAbs "cloud_sync.pid"

if ($Action -eq "Stop") {
    $stopped = @(Stop-LauncherProcesses -RuntimeAbs $RuntimeAbs -StatePath $StateFile -StopFile $StopFile)
    $msg = if ($stopped.Count -gt 0) { $stopped -join ", " } else { "none running" }
    Write-Output "SYSTEM_STOP: OK (stopped: $msg)"
    exit 0
}

$Py = Resolve-PythonInterpreter

$defaultDatasetKey = switch ($Dataset) {
    "recent"     { "recent_2026" }
    "historical" { "historical_2024" }
    default      { "" }
}

if ($Action -eq "Status" -or $ValidateOnly) {
    if (-not (Test-Path -LiteralPath $SyncConfigAbs)) {
        [Console]::Error.WriteLine("SYSTEM_PREFLIGHT_FAILED: Sync config not found: $SyncConfigAbs")
        exit 2
    }
    $preflightArgs = @(
        "-m", "src.dashboard.services.operational_status",
        "--repo-root", $RepoRoot,
        "--sync-config", $SyncConfigAbs
    )
    if ($defaultDatasetKey -ne "") {
        $preflightArgs += @("--default-dataset", $defaultDatasetKey)
    }
    Push-Location $RepoRoot
    try {
        $preflightLines = & $Py @preflightArgs
        if ($LASTEXITCODE -ne 0) { exit 2 }
        $preflightJson = ($preflightLines -join "`n")
    } finally {
        Pop-Location
    }

    $rt = Read-RuntimeState $StateFile
    $dashAlive = $false
    $syncAlive = $false
    $dashPid = $null
    $syncPid = $null
    if ($null -ne $rt) {
        if ($rt.ContainsKey("dashboard") -and $null -ne $rt["dashboard"]) {
            $dp = Get-TrackedProcess $rt["dashboard"]
            if ($null -ne $dp) { $dashAlive = $true; $dashPid = $dp.Id }
        }
        if ($rt.ContainsKey("cloud_sync") -and $null -ne $rt["cloud_sync"]) {
            $sp = Get-TrackedProcess $rt["cloud_sync"]
            if ($null -ne $sp) { $syncAlive = $true; $syncPid = $sp.Id }
        }
    }

    $parsed = $preflightJson | ConvertFrom-Json
    if ($ValidateOnly) {
        Write-Output "SYSTEM_PREFLIGHT_PASS: unified=$($parsed.unified_mode) default=$($parsed.default_dataset) valid_datasets=$($parsed.valid_dataset_count) sync_opt_in=$($Sync.IsPresent) address=$Address port=$Port"
        Write-Output $preflightJson
        if ((-not $Sync.IsPresent) -and ($parsed.valid_dataset_count -lt 1)) {
            [Console]::Error.WriteLine("SYSTEM_PREFLIGHT_FAILED: No valid saved datasets found for offline mode. Bootstrap datasets or pass -Sync.")
            exit 2
        }
        exit 0
    }

    Write-Output "LAUNCHER_PROCESSES: dashboard_running=$dashAlive (pid=$dashPid) cloud_sync_running=$syncAlive (pid=$syncPid)"
    Write-Output $preflightJson
    exit 0
}

# --- Action == Start ---
if (-not (Test-Path -LiteralPath $SyncConfigAbs)) {
    [Console]::Error.WriteLine("SYSTEM_START_FAILED: Sync config not found: $SyncConfigAbs")
    exit 2
}

$AppFile = Join-Path $RepoRoot "src\dashboard\app.py"
if (-not (Test-Path -LiteralPath $AppFile)) {
    [Console]::Error.WriteLine("SYSTEM_START_FAILED: Dashboard entrypoint missing: $AppFile")
    exit 3
}

New-Item -ItemType Directory -Force -Path $RuntimeAbs | Out-Null

# Prevent duplicate launcher-owned writers/servers in the same RuntimeDir
$existingState = Read-RuntimeState $StateFile
if ($null -ne $existingState) {
    if ($Sync.IsPresent -and $existingState.ContainsKey("cloud_sync") -and $null -ne $existingState["cloud_sync"]) {
        $existingSync = Get-TrackedProcess $existingState["cloud_sync"]
        if ($null -ne $existingSync) {
            [Console]::Error.WriteLine("SYSTEM_START_BLOCKED: Cloud Sync writer already running (PID=$($existingSync.Id)). Run -Action Stop first.")
            exit 4
        }
    }
    if ($existingState.ContainsKey("dashboard") -and $null -ne $existingState["dashboard"]) {
        $existingDash = Get-TrackedProcess $existingState["dashboard"]
        if ($null -ne $existingDash) {
            [Console]::Error.WriteLine("SYSTEM_START_BLOCKED: Dashboard already running (PID=$($existingDash.Id)). Run -Action Stop first.")
            exit 4
        }
    }
}

# Remove stale stop-file before starting
if (Test-Path -LiteralPath $StopFile) {
    Remove-Item -LiteralPath $StopFile -Force -ErrorAction SilentlyContinue
}

# Export scoped env vars for child Dashboard (never sets synthetic fixture or LLM keys)
$env:EVENT_DASHBOARD_UNIFIED = "1"
$env:EVENT_CLOUD_SYNC_CONFIG = $SyncConfigAbs
if ($defaultDatasetKey -ne "") {
    $env:EVENT_DEFAULT_DATASET = $defaultDatasetKey
} else {
    Remove-Item Env:EVENT_DEFAULT_DATASET -ErrorAction SilentlyContinue
}
Remove-Item Env:EVENT_PROJECT_CONFIG, Env:EVENT_DASHBOARD_FIXTURE -ErrorAction SilentlyContinue

$syncProc = $null
$dashProc = $null
$runtimeRecord = @{
    started_at_utc = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    repo_root = $RepoRoot
    sync_config = $SyncConfigAbs
    address = $Address
    port = $Port
    dashboard = $null
    cloud_sync = $null
}

try {
    if ($Sync.IsPresent) {
        $syncArgs = @(
            "-m", "src.events.cloud_sync", "watch",
            "--sync-config", $SyncConfigAbs,
            "--engine", $Engine,
            "--interval", "$Interval",
            "--stop-file", $StopFile,
            "--pid-file", $SyncPidFile
        )
        if ($Namespace -ne "") {
            $syncArgs += @("--namespace", $Namespace)
        }
        if ($MockRemoteDir -ne "") {
            $syncArgs += @("--mock-remote-dir", (Resolve-RepoPath $MockRemoteDir))
        }
        if ($MockAllowedFile -ne "") {
            $syncArgs += @("--mock-allowed-file", (Resolve-RepoPath $MockAllowedFile))
        }
        $syncOut = Join-Path $RuntimeAbs "cloud_sync.stdout.log"
        $syncErr = Join-Path $RuntimeAbs "cloud_sync.stderr.log"
        $syncProc = Start-Process -FilePath $Py -ArgumentList $syncArgs -WorkingDirectory $RepoRoot -PassThru -NoNewWindow -RedirectStandardOutput $syncOut -RedirectStandardError $syncErr
        $runtimeRecord["cloud_sync"] = @{
            pid = $syncProc.Id
            start_time_utc = $syncProc.StartTime.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
        }
        Write-Output "CLOUD_SYNC_STARTED: PID=$($syncProc.Id) interval=${Interval}s engine=$Engine"
    }

    $dashArgs = @(
        "-m", "streamlit", "run", $AppFile,
        "--server.address", $Address,
        "--server.port", "$Port"
    )
    if ($Headless.IsPresent -or $Background.IsPresent) {
        $dashArgs += @("--server.headless", "true")
    }
    $dashOut = Join-Path $RuntimeAbs "dashboard.stdout.log"
    $dashErr = Join-Path $RuntimeAbs "dashboard.stderr.log"
    $dashProc = Start-Process -FilePath $Py -ArgumentList $dashArgs -WorkingDirectory $RepoRoot -PassThru -NoNewWindow -RedirectStandardOutput $dashOut -RedirectStandardError $dashErr
    $runtimeRecord["dashboard"] = @{
        pid = $dashProc.Id
        start_time_utc = $dashProc.StartTime.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    }
    Write-RuntimeState -StatePath $StateFile -Data $runtimeRecord
    Write-Output "SYSTEM_STARTED: url=http://${Address}:${Port} dashboard_pid=$($dashProc.Id) sync_enabled=$($Sync.IsPresent)"

    if ($Background.IsPresent) {
        exit 0
    }

    # Foreground mode: wait until Dashboard exits or user presses Ctrl+C, then clean up BOTH cleanly
    Wait-Process -Id $dashProc.Id
} finally {
    if (-not $Background.IsPresent) {
        $stopped = @(Stop-LauncherProcesses -RuntimeAbs $RuntimeAbs -StatePath $StateFile -StopFile $StopFile)
        $msg = if ($stopped.Count -gt 0) { $stopped -join ", " } else { "none" }
        Write-Output "SYSTEM_SHUTDOWN_CLEAN: $msg"
    }
}
