@echo off
title Dashboard - localhost:8501
cd /d "%~dp0.."
set "PYTHONPATH=%~dp0.."
echo  Streamlit dashboard starting at http://localhost:8501
echo  Press Ctrl+C to stop.
echo.
"%~dp0..\.venv\Scripts\streamlit.exe" run dashboard/app.py
echo.
echo  Dashboard stopped. Press any key to close.
pause
