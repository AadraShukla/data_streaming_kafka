@echo off
title Producer - stock-ticks
cd /d "%~dp0.."
set "PYTHONPATH=%~dp0.."
echo  Producer started - publishing synthetic ticks to Kafka topic: stock-ticks
echo  Press Ctrl+C to stop.
echo.
"%~dp0..\.venv\Scripts\python.exe" -m producer.kafka_producer
echo.
echo  Producer stopped. Press any key to close.
pause
