[CmdletBinding()]
param(
    [ValidateSet("", "paper", "demo", "live")]
    [string]$Mode = "",
    [string]$Symbols = "",
    [string]$Db = "",
    [string]$HostName = "127.0.0.1",
    [ValidateRange(1, 65535)]
    [int]$Port = 8000,
    [ValidateSet("", "V004精选", "V005")]
    [string]$Strategy = "",
    [string]$AcceptanceEvidence = "",
    [switch]$EnableLive,
    [switch]$AutoStart,
    [switch]$OpenBrowser,
    [switch]$Reinstall,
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

    $installMarker = Join-Path $projectRoot ".venv\workbench-installed.sha256"
    $dependencyHash = (Get-FileHash -Algorithm SHA256 (Join-Path $projectRoot "pyproject.toml")).Hash
    $installedHash = if (Test-Path $installMarker) { (Get-Content -Raw $installMarker).Trim() } else { "" }
    $needsInstall = $Reinstall -or $installedHash -ne $dependencyHash
    if (-not $SkipInstall -and $needsInstall) {
        & $venvPython -m pip install --upgrade pip
        if ($LASTEXITCODE -ne 0) { throw "pip upgrade failed." }
        & $venvPython -m pip install -e ".[dev,nautilus]"
        if ($LASTEXITCODE -ne 0) {
            throw "Dependency installation failed. See README: supported Python/platform wheels, WSL2 and Docker."
        }
        Set-Content -Path $installMarker -Value $dependencyHash -Encoding ASCII
    }
    if ([string]::IsNullOrWhiteSpace($Db)) { $Db = "data/workbench.db" }
    $dbParent = Split-Path -Parent $Db
    if ($dbParent) { New-Item -ItemType Directory -Force -Path $dbParent | Out-Null }

    $runArguments = @("-m", "bitget_ai_trade.cli", "run", "--db", $Db,
        "--host", $HostName, "--port", "$Port")
    if ($Mode) { $runArguments += @("--mode", $Mode) }
    if ($Symbols) { $runArguments += @("--symbols", $Symbols) }
    if ($Strategy) { $runArguments += @("--strategy", $Strategy) }
    if ($EnableLive) { $runArguments += "--enable-live" }
    if ($AutoStart) { $runArguments += "--auto-start" }
    if ($OpenBrowser) { $runArguments += "--open-browser" }
    if ($AcceptanceEvidence) { $runArguments += @("--acceptance-evidence", $AcceptanceEvidence) }
    Write-Host "Local workbench: http://${HostName}:$Port; settings database=$Db"
    Write-Host "Configure API and mode in the browser, then click Start. No environment variables are required."
    Write-Host "Keep this window open. Use the page's Safe Stop before exiting; closing the process does not flatten exchange positions."
    & $venvPython @runArguments
    if ($LASTEXITCODE -ne 0) { throw "Runtime exited with code $LASTEXITCODE. Read the error above." }
} finally {
    Pop-Location
}
