@echo off
cd /d "%~dp0"
"%~dp0.venv311\Scripts\python.exe" "%~dp0spark_processor.py" %*