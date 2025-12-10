@echo off
cd /d "%~dp0"
powershell -ExecutionPolicy Bypass -File start_all.ps1
start "" "http://127.0.0.1:5000"
start "" "http://127.0.0.1:4040"
exit /b 0
