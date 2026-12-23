@echo off
cd /d "%~dp0"
if not exist ".local-runtime\dataagent.mv.db" (echo Persistent database missing. & pause & exit /b 1)
start "DataPilot Backend" /min "%ComSpec%" /c tools\backend.cmd
start "DataPilot Frontend" /min "%ComSpec%" /c tools\frontend.cmd
echo Open http://127.0.0.1:3000 after startup. Do not launch twice.
pause
