@echo off
echo.
echo  Stopping Stock Streaming Pipeline...
echo.

echo [1/2] Stopping Kafka containers...
docker compose down

echo [2/2] Closing pipeline windows...
taskkill /FI "WINDOWTITLE eq Producer - stock-ticks" /F /T >nul 2>&1
taskkill /FI "WINDOWTITLE eq Streaming - Delta Lake" /F /T >nul 2>&1
taskkill /FI "WINDOWTITLE eq Dashboard - localhost:8501" /F /T >nul 2>&1

echo.
echo  All components stopped.
echo.
pause
