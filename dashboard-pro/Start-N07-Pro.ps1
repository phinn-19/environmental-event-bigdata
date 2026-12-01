param(
    [string]$Repo = "$HOME\environmental-event-bigdata-v1.0.1",
    [string]$PythonExe = "$HOME\environmental-event-bigdata-integration\.venv\Scripts\python.exe",
    [string]$Db = "$HOME\Downloads\N07-historical-archive\n07-isolated-preview.sqlite3",
    [ValidateRange(1024,65535)][int]$Port = 8504
)
$ErrorActionPreference = 'Stop'
foreach ($file in @($PythonExe,$Db,(Join-Path $Repo 'src\dashboard\services\bulk_preview.py'),(Join-Path $PSScriptRoot 'server.py'))) {
    if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Required file missing: $file" }
}
Write-Host "N07 PRO UI: http://127.0.0.1:$Port (local controls; Bulk SQLite read-only)" -ForegroundColor Cyan
& $PythonExe (Join-Path $PSScriptRoot 'server.py') --repo $Repo --db $Db --port $Port
if ($LASTEXITCODE -ne 0) { throw "Dashboard process exited with code $LASTEXITCODE" }
