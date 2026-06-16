@echo off
setlocal enabledelayedexpansion
title Stock Streaming Pipeline

:: ── Paths ─────────────────────────────────────────────────────────────────────
set "ROOT=%~dp0"
if "%ROOT:~-1%"=="\" set "ROOT=%ROOT:~0,-1%"
set "SCRIPTS=%ROOT%\scripts"
set "PYTHON=%ROOT%\.venv\Scripts\python.exe"

cd /d "%ROOT%"

:: ── First-run setup (skipped on subsequent runs) ───────────────────────────────
if not exist "%ROOT%\.setup_done" (
    call :do_setup || ( pause & exit /b 1 )
)

:: Guard: venv must exist after setup
if not exist "%PYTHON%" (
    echo.
    echo  ERROR: .venv\Scripts\python.exe not found after setup.
    echo  Delete .setup_done and re-run start.bat to redo setup.
    echo.
    pause & exit /b 1
)

call :run_pipeline
exit /b


:: =============================================================================
:do_setup
echo.
echo  +==============================================+
echo  ^|  First run - setting up dependencies...     ^|
echo  +==============================================+
echo.

rem -- Hadoop Windows binaries --------------------------------------------------
if not exist "C:\hadoop\bin" mkdir "C:\hadoop\bin"

if not exist "C:\hadoop\bin\winutils.exe" (
    echo [1/3] Downloading winutils.exe from cdarlint/winutils...
    powershell -NoProfile -Command "Invoke-WebRequest 'https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/winutils.exe' -OutFile 'C:\hadoop\bin\winutils.exe' -UseBasicParsing"
    if errorlevel 1 (
        echo ERROR: Could not download winutils.exe. Check your internet connection.
        exit /b 1
    )
)

if not exist "C:\hadoop\bin\hadoop.dll" (
    echo [1/3] Downloading hadoop.dll from cdarlint/winutils...
    powershell -NoProfile -Command "Invoke-WebRequest 'https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/hadoop.dll' -OutFile 'C:\hadoop\bin\hadoop.dll' -UseBasicParsing"
    if errorlevel 1 (
        echo ERROR: Could not download hadoop.dll. Check your internet connection.
        exit /b 1
    )
)
echo [1/3] Hadoop Windows binaries: OK

rem -- Python dependencies ------------------------------------------------------
echo [2/3] Installing Python dependencies via uv...
python -m uv sync --all-groups
if errorlevel 1 (
    echo.
    echo  ERROR: uv sync failed.
    echo  Make sure Python 3.10+ is installed and "python" is on your PATH.
    echo.
    exit /b 1
)
echo [2/3] Python environment: OK

echo [3/3] Writing setup marker...
echo. > "%ROOT%\.setup_done"
echo [3/3] Done.

echo.
echo  Setup complete! Launching pipeline in 3 seconds...
echo.
timeout /t 3 /nobreak > nul
exit /b 0


:: =============================================================================
:run_pipeline
echo.
echo  Launching pipeline components...
echo.

rem -- Kafka (Docker) -----------------------------------------------------------
echo [1/4] Starting Kafka via Docker Compose...
docker compose up -d
if errorlevel 1 (
    echo.
    echo  ERROR: Docker Compose failed.
    echo  Make sure Docker Desktop is running, then try again.
    echo.
    pause & exit /b 1
)
echo       Waiting 15s for Kafka broker to become ready...
timeout /t 15 /nobreak > nul
echo       Kafka ready.

rem -- Producer window ----------------------------------------------------------
echo [2/4] Starting producer (new window)...
start "Producer - stock-ticks" cmd /k ""%SCRIPTS%\run_producer.bat""

rem -- Spark streaming window ---------------------------------------------------
echo [3/4] Starting Spark streaming (new window)...
start "Streaming - Delta Lake" cmd /k ""%SCRIPTS%\run_streaming.bat""

rem -- Dashboard window ---------------------------------------------------------
echo [4/4] Starting Streamlit dashboard (new window)...
timeout /t 8 /nobreak > nul
start "" "http://localhost:8501"
start "Dashboard - localhost:8501" cmd /k ""%SCRIPTS%\run_dashboard.bat""

rem -- Summary ------------------------------------------------------------------
echo.
echo  +======================================================+
echo  ^|   All components launched in separate windows        ^|
echo  ^|                                                      ^|
echo  ^|   Producer  - publishing to Kafka: stock-ticks       ^|
echo  ^|   Streaming - writing to delta\stock_raw + _agg     ^|
echo  ^|   Dashboard - http://localhost:8501                  ^|
echo  +======================================================+
echo.
echo  Run stop.bat to shut everything down.
echo.
pause
exit /b 0
