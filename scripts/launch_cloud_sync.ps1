<#
.SYNOPSIS
    Portable launcher for the Hugging Face Cloud Sync Service (read-only HF -> Event Pipeline).

.DESCRIPTION
    Resolves <RepoRoot> dynamically from $PSScriptRoot (zero hardcoded user paths).
    Supports foreground/one-shot modes (Status, Plan, Once, Start) and graceful Stop
    via sentinel stop-file + PID verification. Never installs Windows services or
    scheduled tasks, and never prints HF credentials.

.EXAMPLE
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Status
.EXAMPLE
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Plan -SyncConfig configs\cloud_sync.yaml
.EXAMPLE
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Start -Namespace recent_2026 -Interval 60
.EXAMPLE
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Stop -RuntimeDir data\cloud_sync_runtime
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $false)]
    [ValidateSet("Status", "Plan", "Once", "Start", "Stop")]
    [string]$Action = "Status",

    [Parameter(Mandatory = $false)]
    [string]$SyncConfig = "configs\cloud_sync.yaml",

    [Parameter(Mandatory = $false)]
    [string]$Namespace = "",

    [Parameter(Mandatory = $false)]
    [ValidateSet("auto", "spark", "pyarrow")]
    [string]$Engine = "auto",

    [Parameter(Mandatory = $false)]
    [double]$Interval = 60.0,

    [Parameter(Mandatory = $false)]
    [int]$MaxCycles = 0,

    [Parameter(Mandatory = $false)]
    [string]$RuntimeDir = "data\cloud_sync_runtime",

    [Parameter(Mandatory = $false)]
    [string]$MockRemoteDir = "",

    [Parameter(Mandatory = $false)]
    [string]$MockAllowedFile = "",

    [Parameter(Mandatory = $false)]
    [string]$PythonExe = "",

    [Parameter(Mandatory = $false)]
    [switch]$Background
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

function Format-ProcessArguments([string[]]$ArgList) {
    $quoted = foreach ($a in $ArgList) {
        if ($null -eq $a -or $a -eq "") { '""' }
        elseif ($a -match '[\s"]') { '"' + ($a -replace '"', '\"') + '"' }
        else { $a }
    }
    return ($quoted -join ' ')
}

function Resolve-RepoRelativePath {
    param([string]$InputPath)
    if ([System.IO.Path]::IsPathRooted($InputPath)) {
        return $InputPath
    }
    return (Join-Path $RepoRoot $InputPath)
}

function Resolve-PythonExe {
    if ($PythonExe -ne "") {
        return $PythonExe
    }
    $candidates = New-Object System.Collections.Generic.List[string]
    $candidates.Add((Join-Path $RepoRoot ".venv\Scripts\python.exe"))
    if ($env:VIRTUAL_ENV) {
        $candidates.Add((Join-Path $env:VIRTUAL_ENV "Scripts\python.exe"))
    }
    $gitCmd = Get-Command git -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($null -ne $gitCmd) {
        try {
            $wtLines = & $gitCmd.Source -C $RepoRoot worktree list --porcelain 2>$null
            foreach ($line in $wtLines) {
                if ($line -like "worktree *") {
                    $wtPath = $line.Substring(9).Trim()
                    if ($wtPath) { $candidates.Add((Join-Path $wtPath ".venv\Scripts\python.exe")) }
                }
            }
        } catch {}
    }
    foreach ($c in $candidates) {
        if ($c -and (Test-Path -LiteralPath $c)) {
            $null = & $c -c "import yaml, huggingface_hub" 2>$null
            if ($LASTEXITCODE -eq 0) { return $c }
        }
    }
    $cmd = Get-Command python -ErrorAction SilentlyContinue
    if ($null -ne $cmd) {
        return $cmd.Source
    }
    throw "Python interpreter not found (.venv\Scripts\python.exe or PATH python)."
}

$ConfigAbs = Resolve-RepoRelativePath $SyncConfig
$RuntimeAbs = Resolve-RepoRelativePath $RuntimeDir
$PidFile = Join-Path $RuntimeAbs "cloud_sync.pid"
$StopFile = Join-Path $RuntimeAbs "cloud_sync.stop"

if ($Action -eq "Stop") {
    if (-not (Test-Path $RuntimeAbs)) {
        Write-Host "CLOUD_SYNC_STOP: runtime directory does not exist ($RuntimeAbs); nothing running."
        exit 0
    }
    Set-Content -Path $StopFile -Value (Get-Date -Format "o") -Encoding Ascii
    if (Test-Path $PidFile) {
        $pidText = (Get-Content -Path $PidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
        if ($pidText -match '^\d+$') {
            $procId = [int]$pidText
            $deadline = (Get-Date).AddSeconds(15)
            while ((Get-Date) -lt $deadline) {
                $proc = Get-Process -Id $procId -ErrorAction SilentlyContinue
                if ($null -eq $proc) { break }
                Start-Sleep -Milliseconds 300
            }
            $still = Get-Process -Id $procId -ErrorAction SilentlyContinue
            if ($null -ne $still) {
                Stop-Process -Id $procId -ErrorAction SilentlyContinue
            }
        }
        Remove-Item -Path $PidFile -Force -ErrorAction SilentlyContinue
    }
    Write-Host "CLOUD_SYNC_STOP: graceful stop requested and completed."
    exit 0
}

if (-not (Test-Path $ConfigAbs)) {
    Write-Error "Sync config not found: $ConfigAbs"
    exit 2
}

$PythonExe = Resolve-PythonExe
$cliCmd = switch ($Action) {
    "Status" { "status" }
    "Plan"   { "plan" }
    "Once"   { "once" }
    "Start"  { "watch" }
}

$pyArgs = @("-m", "src.events.cloud_sync", $cliCmd, "--sync-config", $ConfigAbs)
if ($Namespace -ne "") {
    $pyArgs += @("--namespace", $Namespace)
}
if ($cliCmd -ne "status") {
    $pyArgs += @("--engine", $Engine)
}
if ($MockRemoteDir -ne "") {
    $pyArgs += @("--mock-remote-dir", (Resolve-RepoRelativePath $MockRemoteDir))
}
if ($MockAllowedFile -ne "") {
    $pyArgs += @("--mock-allowed-file", (Resolve-RepoRelativePath $MockAllowedFile))
}

if ($Action -eq "Start") {
    New-Item -ItemType Directory -Force -Path $RuntimeAbs | Out-Null
    if (Test-Path $StopFile) {
        Remove-Item -Path $StopFile -Force
    }
    $pyArgs += @("--interval", "$Interval", "--stop-file", $StopFile, "--pid-file", $PidFile)
    if ($MaxCycles -gt 0) {
        $pyArgs += @("--max-cycles", "$MaxCycles")
    }
    if ($Background) {
        $logOut = Join-Path $RuntimeAbs "cloud_sync.stdout.log"
        $logErr = Join-Path $RuntimeAbs "cloud_sync.stderr.log"
        $proc = Start-Process -FilePath $PythonExe -ArgumentList (Format-ProcessArguments $pyArgs) -WorkingDirectory $RepoRoot -PassThru -NoNewWindow -RedirectStandardOutput $logOut -RedirectStandardError $logErr
        Write-Host "CLOUD_SYNC_STARTED_BACKGROUND: PID=$($proc.Id) RuntimeDir=$RuntimeAbs"
        exit 0
    }
}

Push-Location $RepoRoot
try {
    & $PythonExe @pyArgs
    exit $LASTEXITCODE
} finally {
    Pop-Location
}
