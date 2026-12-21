@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"

set "PS_ARGS="
if not "%~1"=="" set "PS_ARGS=%PS_ARGS% -Port %~1"
if not "%~2"=="" set "PS_ARGS=%PS_ARGS% -BindHost %~2"

powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start.ps1"%PS_ARGS%
set "EXIT_CODE=%ERRORLEVEL%"

if "%MEDIADB_NO_PAUSE%"=="" (
    if not "%EXIT_CODE%"=="0" pause
)
exit /b %EXIT_CODE%
