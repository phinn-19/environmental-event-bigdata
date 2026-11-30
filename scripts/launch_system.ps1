<#
.SYNOPSIS
    One-command portable launcher for Environmental Event Monitoring (Unified Dashboard + optional read-only Cloud Sync).

.DESCRIPTION
    Resolves <RepoRoot> dynamically via $PSScriptRoot (zero hardcoded user paths).
    - Default (no -Sync): Starts Unified Dashboard on 127.0.0.1 using saved operational datasets (works 100% offline).
    - With -Sync: Starts ONE read-only Cloud Sync watcher alongside the Unified Dashboard in a single command.
    - Supports -Action Status, -Action Stop, -ValidateOnly, configurable -Port/-Address, and graceful Ctrl+C cleanup.

    Safety & reliability guarantees:
    - Discovers local .venv (or sibling git worktree .venv dynamically via `git worktree list`) and validates required
      Python packages BEFORE starting background processes.
    - Verifies port availability before startup and confirms HTTP 200 readiness + live child PIDs before reporting started.
    - Reports explicit child exit codes and sanitized stderr logs if any process exits unexpectedly (never silently returns 0).
    - Localhost (127.0.0.1) only by default; never installs Windows services/scheduled tasks, never passes tokens in CLI/logs.
    - Tracks only its own spawned child PIDs (with start-time verification) and never kills unrelated processes.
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
    [int]$StartupTimeoutSec = 25,

    [Parameter(Mandatory = $false)]
    [switch]$Headless,

    [Parameter(Mandatory = $false)]
    [switch]$Background
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ScriptDir = if ($PSScriptRoot) { $PSScriptRoot } else { Split-Path -Parent $MyInvocation.MyCommand.Path }
$RepoRoot = (Resolve-Path (Join-Path $ScriptDir "..")).Path

function Resolve-RepoPath([string]$RawPath) {
    if ([System.IO.Path]::IsPathRooted($RawPath)) {
        return [System.IO.Path]::GetFullPath($RawPath)
    }
    return [System.IO.Path]::GetFullPath((Join-Path $RepoRoot $RawPath))
}

function Format-ProcessArguments([string[]]$ArgList) {
    $quoted = foreach ($a in $ArgList) {
        if ($null -eq $a -or $a -eq "") {
            '""'
        } elseif ($a -match '[\s"]') {
            '"' + ($a -replace '"', '\"') + '"'
        } else {
            $a
        }
    }
    return ($quoted -join ' ')
}

function Test-PythonHasModules([string]$ExePath, [string[]]$Modules) {
    $modJson = ($Modules -join ",")
    $code = "import importlib.util, sys; missing=[m for m in '$modJson'.split(',') if m and importlib.util.find_spec(m) is None]; print(','.join(missing)); sys.exit(0 if not missing else 1)"
    try {
        $null = & $ExePath -c $code 2>$null
        return ($LASTEXITCODE -eq 0)
    } catch {
        return $false
    }
}

function Resolve-PythonInterpreter([string[]]$RequiredModules) {
    if ($PythonExe -ne "") {
        $resolved = Resolve-RepoPath $PythonExe
        if (-not (Test-Path -LiteralPath $resolved)) {
            throw "Specified -PythonExe not found: $resolved"
        }
        return $resolved
    }

    $candidates = New-Object System.Collections.Generic.List[string]
    $candidates.Add((Join-Path $RepoRoot ".venv\Scripts\python.exe"))
    $candidates.Add((Join-Path $RepoRoot ".venv\bin\python"))

    if ($env:VIRTUAL_ENV) {
        $candidates.Add((Join-Path $env:VIRTUAL_ENV "Scripts\python.exe"))
        $candidates.Add((Join-Path $env:VIRTUAL_ENV "bin\python"))
    }

    # Portable sibling git worktree .venv discovery (for runs inside git worktrees without a duplicate .venv)
    $gitCmd = Get-Command git -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($null -ne $gitCmd) {
        try {
            $wtLines = & $gitCmd.Source -C $RepoRoot worktree list --porcelain 2>$null
            foreach ($line in $wtLines) {
                if ($line -like "worktree *") {
                    $wtPath = $line.Substring(9).Trim()
                    if ($wtPath -and (Test-Path -LiteralPath $wtPath)) {
                        $candidates.Add((Join-Path $wtPath ".venv\Scripts\python.exe"))
                        $candidates.Add((Join-Path $wtPath ".venv\bin\python"))
                    }
                }
            }
        } catch {
            # Ignore git lookup issues
        }
    }

    $pyCmd = Get-Command python -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($null -ne $pyCmd) {
        $candidates.Add($pyCmd.Source)
    }

    $seen = @{}
    $existing = New-Object System.Collections.Generic.List[string]
    foreach ($c in $candidates) {
        if (-not $c) { continue }
        $full = [System.IO.Path]::GetFullPath($c)
        if ($seen.ContainsKey($full)) { continue }
        $seen[$full] = $true
        if (Test-Path -LiteralPath $full) {
            $existing.Add($full)
        }
    }

    foreach ($exe in $existing) {
        if (Test-PythonHasModules -ExePath $exe -Modules $RequiredModules) {
            return $exe
        }
    }
    if ($existing.Count -gt 0) {
        return $existing[0]
    }
    throw "Python interpreter not found (.venv\Scripts\python.exe or PATH python)."
}

function Assert-PythonModules([string]$ExePath, [string[]]$Modules) {
    $modList = ($Modules -join ",")
    $code = "import importlib.util, sys; missing=[m for m in '$modList'.split(',') if m and importlib.util.find_spec(m) is None]; sys.stdout.write(','.join(missing)); sys.exit(0 if not missing else 1)"
    $missingOut = & $ExePath -c $code 2>$null
    if ($LASTEXITCODE -ne 0) {
        $missingStr = ($missingOut -join "").Trim()
        [Console]::Error.WriteLine("SYSTEM_ENV_ERROR: Python '$ExePath' is missing required module(s): $missingStr")
        [Console]::Error.WriteLine("Install dependencies via 'pip install -e .[dashboard,test]' (and 'pyarrow' + 'huggingface_hub' for -Sync), or pass -PythonExe <path>.")
        exit 3
    }
}

function Test-PortInUse([string]$HostAddr, [int]$TargetPort) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $ar = $client.BeginConnect($HostAddr, $TargetPort, $null, $null)
        $connected = $ar.AsyncWaitHandle.WaitOne(150, $false)
        if ($connected -and $client.Connected) {
            $client.EndConnect($ar)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

function Test-HttpHealth([string]$HealthUrl) {
    try {
        $req = [System.Net.WebRequest]::Create($HealthUrl)
        $req.Timeout = 1000
        $resp = $req.GetResponse()
        try {
            return ([int]$resp.StatusCode -eq 200)
        } finally {
            $resp.Close()
        }
    } catch {
        return $false
    }
}

function Read-SanitizedLogTail([string]$LogPath, [int]$TailLines = 15) {
    if (-not (Test-Path -LiteralPath $LogPath)) {
        return ""
    }
    try {
        $lines = Get-Content -LiteralPath $LogPath -Tail $TailLines -ErrorAction SilentlyContinue
        $joined = ($lines -join "`n").Trim()
        $joined = [regex]::Replace($joined, "hf_[A-Za-z0-9]{8,}", "[REDACTED]")
        $joined = [regex]::Replace($joined, "AIza[0-9A-Za-z_-]{16,}", "[REDACTED]")
        $joined = [regex]::Replace($joined, "gsk_[A-Za-z0-9]{16,}", "[REDACTED]")
        return $joined
    } catch {
        return ""
    }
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
    $stoppedRoles = New-Object System.Collections.Generic.List[string]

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
                $stoppedRoles.Add("cloud_sync(pid=$($syncProc.Id))")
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
                $stoppedRoles.Add("dashboard(pid=$($dashProc.Id))")
            }
        }
        Remove-Item -LiteralPath $StatePath -Force -ErrorAction SilentlyContinue
    }
    $pidFile = Join-Path $RuntimeAbs "cloud_sync.pid"
    try {
        if (Test-Path -LiteralPath $pidFile) {
            Remove-Item -LiteralPath $pidFile -Force -ErrorAction Ignore
        }
    } catch {}
    return @($stoppedRoles.ToArray())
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

$reqModules = if ($Action -eq "Start" -and $Sync.IsPresent) {
    @("yaml", "streamlit", "huggingface_hub") + $(if ($Engine -ne "spark") { @("pyarrow") } else { @() })
} elseif ($Action -eq "Start") {
    @("yaml", "streamlit")
} else {
    @("yaml")
}

$Py = Resolve-PythonInterpreter -RequiredModules $reqModules
Assert-PythonModules -ExePath $Py -Modules $reqModules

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
        Write-Output "SYSTEM_PREFLIGHT_PASS: unified=$($parsed.unified_mode) default=$($parsed.default_dataset) valid_datasets=$($parsed.valid_dataset_count) sync_opt_in=$($Sync.IsPresent) address=$Address port=$Port python=$Py"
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

# Check saved offline availability fail-closed before launching if -Sync is not set
Push-Location $RepoRoot
try {
    $preflightCheck = & $Py -m src.dashboard.services.operational_status --repo-root $RepoRoot --sync-config $SyncConfigAbs
    $preflightRc = $LASTEXITCODE
} finally {
    Pop-Location
}
if ($preflightRc -ne 0) {
    [Console]::Error.WriteLine("SYSTEM_START_FAILED: Operational preflight failed.")
    exit 2
}
$parsedCheck = ($preflightCheck -join "`n") | ConvertFrom-Json
if ((-not $Sync.IsPresent) -and ($parsedCheck.valid_dataset_count -lt 1)) {
    [Console]::Error.WriteLine("SYSTEM_START_FAILED: No valid saved Event JSON datasets found for offline startup. Bootstrap datasets or run with -Sync.")
    exit 2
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

if (Test-PortInUse -HostAddr $Address -TargetPort $Port) {
    [Console]::Error.WriteLine("SYSTEM_START_BLOCKED: Port $Port on $Address is already in use by another process. Choose another -Port or stop that server.")
    exit 4
}

if (Test-Path -LiteralPath $StopFile) {
    Remove-Item -LiteralPath $StopFile -Force -ErrorAction SilentlyContinue
}

# Scoped child env (never sets synthetic fixtures or LLM keys; never logs tokens)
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
    python_exe = $Py
    sync_config = $SyncConfigAbs
    address = $Address
    port = $Port
    dashboard = $null
    cloud_sync = $null
}

$syncOut = Join-Path $RuntimeAbs "cloud_sync.stdout.log"
$syncErr = Join-Path $RuntimeAbs "cloud_sync.stderr.log"
$dashOut = Join-Path $RuntimeAbs "dashboard.stdout.log"
$dashErr = Join-Path $RuntimeAbs "dashboard.stderr.log"
$exitCode = 0
$keepBackground = $false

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
        $syncProc = Start-Process -FilePath $Py -ArgumentList (Format-ProcessArguments $syncArgs) -WorkingDirectory $RepoRoot -PassThru -NoNewWindow -RedirectStandardOutput $syncOut -RedirectStandardError $syncErr
        $runtimeRecord["cloud_sync"] = @{
            pid = $syncProc.Id
            start_time_utc = $syncProc.StartTime.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
        }
        Write-RuntimeState -StatePath $StateFile -Data $runtimeRecord
        Start-Sleep -Milliseconds 350
        if ($syncProc.HasExited) {
            $syncProc.WaitForExit()
            $tail = Read-SanitizedLogTail $syncErr
            [Console]::Error.WriteLine("SYSTEM_STARTUP_FAILED: Cloud Sync exited unexpectedly during startup (exit_code=$($syncProc.ExitCode)).")
            if ($tail) { [Console]::Error.WriteLine($tail) }
            $exitCode = 1
            exit 1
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
    $dashProc = Start-Process -FilePath $Py -ArgumentList (Format-ProcessArguments $dashArgs) -WorkingDirectory $RepoRoot -PassThru -NoNewWindow -RedirectStandardOutput $dashOut -RedirectStandardError $dashErr
    $runtimeRecord["dashboard"] = @{
        pid = $dashProc.Id
        start_time_utc = $dashProc.StartTime.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    }
    Write-RuntimeState -StatePath $StateFile -Data $runtimeRecord

    # Verify HTTP readiness AND child liveness BEFORE reporting SYSTEM_STARTED
    $healthUrl = "http://${Address}:${Port}/_stcore/health"
    $readyDeadline = (Get-Date).AddSeconds($StartupTimeoutSec)
    $httpReady = $false
    while ((Get-Date) -lt $readyDeadline) {
        if ($dashProc.HasExited) {
            $dashProc.WaitForExit()
            $tail = Read-SanitizedLogTail $dashErr
            if (-not $tail) { $tail = Read-SanitizedLogTail $dashOut }
            [Console]::Error.WriteLine("SYSTEM_STARTUP_FAILED: Dashboard exited unexpectedly during startup (exit_code=$($dashProc.ExitCode)).")
            if ($tail) { [Console]::Error.WriteLine($tail) }
            $exitCode = 1
            exit 1
        }
        if ($Sync.IsPresent -and $null -ne $syncProc -and $syncProc.HasExited) {
            $syncProc.WaitForExit()
            $tail = Read-SanitizedLogTail $syncErr
            [Console]::Error.WriteLine("SYSTEM_STARTUP_FAILED: Cloud Sync exited unexpectedly during startup (exit_code=$($syncProc.ExitCode)).")
            if ($tail) { [Console]::Error.WriteLine($tail) }
            $exitCode = 1
            exit 1
        }
        if (Test-HttpHealth $healthUrl) {
            $httpReady = $true
            break
        }
        Start-Sleep -Milliseconds 250
    }

    if (-not $httpReady) {
        $tail = Read-SanitizedLogTail $dashErr
        [Console]::Error.WriteLine("SYSTEM_STARTUP_FAILED: Dashboard failed to respond HTTP 200 at $healthUrl within ${StartupTimeoutSec}s.")
        if ($tail) { [Console]::Error.WriteLine($tail) }
        $exitCode = 1
        exit 1
    }

    Write-Output "SYSTEM_STARTED: url=http://${Address}:${Port} dashboard_pid=$($dashProc.Id) sync_enabled=$($Sync.IsPresent) http_status=200 python=$Py"

    if ($Background.IsPresent) {
        $keepBackground = $true
        exit 0
    }

    # Foreground monitoring loop: stays alive until Ctrl+C / -Action Stop / unexpected crash
    while ($true) {
        if (Test-Path -LiteralPath $StopFile) {
            break
        }
        if ($dashProc.HasExited) {
            if (Test-Path -LiteralPath $StopFile) {
                break
            }
            $dc = $dashProc.ExitCode
            if ($dc -eq 0 -or $dc -eq -1073741510) {
                # 0 or Windows STATUS_CONTROL_C_EXIT (Ctrl+C)
                break
            }
            $tail = Read-SanitizedLogTail $dashErr
            [Console]::Error.WriteLine("SYSTEM_UNEXPECTED_EXIT: Dashboard exited unexpectedly (exit_code=$dc).")
            if ($tail) { [Console]::Error.WriteLine($tail) }
            $exitCode = 1
            break
        }
        if ($Sync.IsPresent -and $null -ne $syncProc -and $syncProc.HasExited) {
            Start-Sleep -Milliseconds 150
            if ((Test-Path -LiteralPath $StopFile) -or ($dashProc.HasExited -and $dashProc.ExitCode -eq -1073741510)) {
                break
            }
            $sc = $syncProc.ExitCode
            if ($sc -eq -1073741510) {
                break
            }
            $tail = Read-SanitizedLogTail $syncErr
            [Console]::Error.WriteLine("SYSTEM_UNEXPECTED_EXIT: Cloud Sync exited unexpectedly (exit_code=$sc).")
            if ($tail) { [Console]::Error.WriteLine($tail) }
            $exitCode = 1
            break
        }
        Start-Sleep -Milliseconds 500
    }
} finally {
    Remove-Item Env:EVENT_DASHBOARD_UNIFIED, Env:EVENT_CLOUD_SYNC_CONFIG, Env:EVENT_DEFAULT_DATASET -ErrorAction SilentlyContinue
    if (-not $keepBackground) {
        $stopped = @(Stop-LauncherProcesses -RuntimeAbs $RuntimeAbs -StatePath $StateFile -StopFile $StopFile)
        $msg = if ($stopped.Count -gt 0) { $stopped -join ", " } else { "none" }
        Write-Output "SYSTEM_SHUTDOWN_CLEAN: $msg"
    }
}

exit $exitCode
