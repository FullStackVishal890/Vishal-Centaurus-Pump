@echo off
cd /d "%~dp0"
:loop
echo [%date% %time%] Starting Centaurus Pump Automation Service...
py "%~dp0main.py"
echo [%date% %time%] Service exited with code %errorlevel%. Restarting in 5 seconds...
timeout /t 5 /nobreak >nul
goto loop
