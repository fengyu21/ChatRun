@echo off
setlocal
cd /d "%~dp0"
title ChatRun
if not exist ".venv\Scripts\python.exe" (
    echo Missing .venv. Follow README.md step 1 to install dependencies.
    pause
    exit /b 1
)
".venv\Scripts\python.exe" -u scripts\start_demo.py %*
if errorlevel 1 (
    echo.
    echo ChatRun could not start or stopped unexpectedly. See the message above.
    pause
    exit /b 1
)
