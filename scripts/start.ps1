[CmdletBinding()]
param(
    [ValidateSet("paper", "demo", "live")]
    [string]$Mode = "paper",
    [string]$Symbols = "all",
    [string]$Db = "",
    [string]$HostName = "127.0.0.1",
    [ValidateRange(1, 65535)]
    [int]$Port = 8000,
    [ValidateSet("V004精选", "V005")]
    [string]$Strategy = "V005",
    [string]$AcceptanceEvidence = "",
    [switch]$EnableLive,
    [switch]$SkipInstall
)

$ErrorActionPreference = "Stop"
$Mode = $Mode.ToLowerInvariant()
$projectRoot = Split-Path -Parent $PSScriptRoot

if ($Mode -eq "live" -and -not $EnableLive) {
    throw "Live requires -EnableLive and the acceptance steps in docs/实盘验收.md."
}
if ($EnableLive -and $Mode -ne "live") {
    throw "-EnableLive is only valid with -Mode live."
}
if ($Mode -ne "paper") {
    foreach ($credentialName in @("BITGET_API_KEY", "BITGET_API_SECRET", "BITGET_API_PASSPHRASE")) {
        if ([string]::IsNullOrWhiteSpace([Environment]::GetEnvironmentVariable($credentialName))) {
            throw "Missing $credentialName. Set it in this terminal; this script does not load .env files."
        }
    }
}

Push-Location $projectRoot
try {
    $venvPython = Join-Path $projectRoot ".venv\Scripts\python.exe"
    if (-not (Test-Path $venvPython)) {
        $launcher = Get-Command py -ErrorAction SilentlyContinue
        if ($launcher) {
            & $launcher.Source -3.12 -m venv .venv
        } else {
            $launcher = Get-Command python -ErrorAction SilentlyContinue
            if (-not $launcher) {
                throw "Install Python 3.12 x64 from python.org (including py launcher), then rerun."
            }
            & $launcher.Source -c "import sys; assert sys.version_info[:2] == (3, 12), 'Python 3.12 required'"
            if ($LASTEXITCODE -ne 0) { throw "Python 3.12 is required." }
            & $launcher.Source -m venv .venv
        }
        if ($LASTEXITCODE -ne 0) { throw "Could not create the Python 3.12 virtual environment." }
    }
    & $venvPython -c "import sys; assert sys.version_info[:2] == (3, 12), 'Recreate .venv with Python 3.12'"
    if ($LASTEXITCODE -ne 0) { throw "Existing .venv is not Python 3.12; move it aside and rerun." }

    if (-not $SkipInstall) {
        & $venvPython -m pip install --upgrade pip
        if ($LASTEXITCODE -ne 0) { throw "pip upgrade failed." }
        & $venvPython -m pip install -e ".[dev,nautilus]"
        if ($LASTEXITCODE -ne 0) {
            throw "Dependency installation failed. See README: supported Python/platform wheels, WSL2 and Docker."
        }
    }
    if ([string]::IsNullOrWhiteSpace($Db)) { $Db = "data/$Mode.db" }
    $dbParent = Split-Path -Parent $Db
    if ($dbParent) { New-Item -ItemType Directory -Force -Path $dbParent | Out-Null }

    $runArguments = @("-m", "bitget_ai_trade.cli", "run", "--mode", $Mode,
        "--symbols", $Symbols, "--db", $Db, "--host", $HostName, "--port", "$Port", "--strategy", $Strategy)
    if ($EnableLive) { $runArguments += "--enable-live" }
    if ($AcceptanceEvidence) { $runArguments += @("--acceptance-evidence", $AcceptanceEvidence) }
    Write-Host "Mode=$Mode; symbols=$Symbols; dashboard=http://${HostName}:$Port; database=$Db"
    Write-Host "Keep this terminal open. Ctrl+C stops the local process; it does not prove exchange positions are flat."
    & $venvPython @runArguments
    if ($LASTEXITCODE -ne 0) { throw "Runtime exited with code $LASTEXITCODE. Read the error above." }
} finally {
    Pop-Location
}
