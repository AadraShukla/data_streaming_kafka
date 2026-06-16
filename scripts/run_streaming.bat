@echo off
title Streaming - Delta Lake
cd /d "%~dp0.."
set "PYTHONPATH=%~dp0.."
set "HADOOP_HOME=C:\hadoop"
set "PATH=C:\hadoop\bin;%PATH%"
set "JAVA_TOOL_OPTIONS=-Djava.library.path=C:\hadoop\bin"
echo  Spark Structured Streaming started
echo  Writing to: delta\stock_raw + delta\stock_aggregated
echo  Press Ctrl+C to stop.
echo.
"%~dp0..\.venv\Scripts\python.exe" -m streaming.spark_streaming
echo.
echo  Streaming stopped. Press any key to close.
pause
