@echo off
setlocal
cd /d "%~dp0"
powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\start.ps1" -OpenBrowser %*
set "launch_code=%ERRORLEVEL%"
if not "%launch_code%"=="0" (
    echo.
    echo Startup failed. Read the message above and README.md.
    pause
)
endlocal & exit /b %launch_code%
