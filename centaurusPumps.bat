@echo off
cd /d "%~dp0"
if not exist "logs" mkdir "logs"

:loop
echo [%date% %time%] Starting Centaurus Pump Automation... >> "logs\supervisor.log"
echo [%date% %time%] Starting Centaurus Pump Automation...
@echo off
cd /d "%~dp0"
if not exist "logs" mkdir "logs"

:loop
echo [%date% %time%] Starting Centaurus Pump Automation... >> "logs\supervisor.log"
echo [%date% %time%] Starting Centaurus Pump Automation...
py main.py
set EXIT_CODE=%errorlevel%
if %EXIT_CODE% equ 0 (
    echo [%date% %time%] Process exited cleanly with code 0. Stopping supervisor. >> "logs\supervisor.log"
    goto end
)
echo [%date% %time%] Process exited unexpectedly with code %EXIT_CODE%. Restarting in 5 seconds... >> "logs\supervisor.log"
echo [%date% %time%] Process exited unexpectedly with code %EXIT_CODE%. Restarting in 5 seconds...
timeout /t 5 /nobreak >nul
goto loop

:end
set EXIT_CODE=%errorlevel%
if %EXIT_CODE% equ 0 (
    echo [%date% %time%] Process exited cleanly with code 0. Stopping supervisor. >> "logs\supervisor.log"
    goto end
)
echo [%date% %time%] Process exited unexpectedly with code %EXIT_CODE%. Restarting in 5 seconds... >> "logs\supervisor.log"
echo [%date% %time%] Process exited unexpectedly with code %EXIT_CODE%. Restarting in 5 seconds...
timeout /t 5 /nobreak >nul
goto loop

:end
