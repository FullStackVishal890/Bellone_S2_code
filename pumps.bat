@echo off
setlocal EnableExtensions EnableDelayedExpansion

REM ============================================================================
REM Bellone Screen 3 - Automated Launcher & Crash Recovery Supervisor (Windows)
REM ============================================================================
REM - Runs from script directory regardless of caller working directory
REM - Prevents duplicate running instances (respects Python exit code 3)
REM - Automatically restarts after crashes with exponential backoff (5s..60s)
REM - Stops rapid crash loops after 5 consecutive short-lived crashes (<60s)
REM ============================================================================

cd /d "%~dp0"

if not exist "logs" mkdir "logs"
if not exist "local_database" mkdir "local_database"

set "LAUNCHER_LOG=logs\launcher.log"
set "MAX_RAPID_CRASHES=5"
if defined BELLONE_MAX_RAPID_CRASHES set "MAX_RAPID_CRASHES=%BELLONE_MAX_RAPID_CRASHES%"

set "RETRY_DELAY=5"
if defined BELLONE_INITIAL_RETRY_DELAY set "RETRY_DELAY=%BELLONE_INITIAL_RETRY_DELAY%"

set "RAPID_CRASH_COUNT=0"
set "ENTRY_SCRIPT=main.py"
if defined BELLONE_ENTRY_SCRIPT set "ENTRY_SCRIPT=%BELLONE_ENTRY_SCRIPT%"

REM Resolve Python interpreter (.venv first, then py launcher, then python)
set "PYTHON_CMD="
if exist ".venv\Scripts\python.exe" (
    set "PYTHON_CMD=.venv\Scripts\python.exe"
) else (
    where py >nul 2>&1
    if !errorlevel! equ 0 (
        set "PYTHON_CMD=py"
    ) else (
        where python >nul 2>&1
        if !errorlevel! equ 0 (
            set "PYTHON_CMD=python"
        )
    )
)

if not defined PYTHON_CMD (
    call :log "ERROR: Python interpreter not found (.venv, py, or python). Cannot start Bellone."
    exit /b 1
)

call :log "INFO: Bellone supervisor started using Python='%PYTHON_CMD%', script='%ENTRY_SCRIPT%'."

:run_loop
for /f %%T in ('"%PYTHON_CMD%" -c "import time; print(int(time.time()))"') do set "START_EPOCH=%%T"
if not defined START_EPOCH set "START_EPOCH=0"

call :log "INFO: Launching %ENTRY_SCRIPT%..."
"%PYTHON_CMD%" "%ENTRY_SCRIPT%"
set "EXIT_CODE=%errorlevel%"

for /f %%T in ('"%PYTHON_CMD%" -c "import time; print(int(time.time()))"') do set "END_EPOCH=%%T"
if not defined END_EPOCH set "END_EPOCH=0"
set /a RUNTIME=END_EPOCH-START_EPOCH

REM Exit code 0 = Clean intentional shutdown (Ctrl+C / SIGTERM)
if %EXIT_CODE% equ 0 (
    call :log "INFO: Bellone exited cleanly (code=0, runtime=%RUNTIME%s). Supervisor stopping."
    exit /b 0
)

REM Exit code 3 = Another Bellone instance is already running
if %EXIT_CODE% equ 3 (
    call :log "WARNING: Duplicate instance prevented (code=3). Existing Bellone process is already active."
    exit /b 3
)

REM Any other non-zero exit code indicates a crash
if %RUNTIME% geq 60 (
    set "RAPID_CRASH_COUNT=0"
    set "RETRY_DELAY=5"
    if defined BELLONE_INITIAL_RETRY_DELAY set "RETRY_DELAY=%BELLONE_INITIAL_RETRY_DELAY%"
) else (
    set /a RAPID_CRASH_COUNT+=1
)

call :log "ERROR: Bellone crashed with exit code %EXIT_CODE% after %RUNTIME%s (rapid_crash_streak=!RAPID_CRASH_COUNT!/%MAX_RAPID_CRASHES%)."

if !RAPID_CRASH_COUNT! geq %MAX_RAPID_CRASHES% (
    call :log "CRITICAL: Crash-loop protection triggered after %MAX_RAPID_CRASHES% rapid crashes. Stopping automatic restarts."
    exit /b %EXIT_CODE%
)

call :log "INFO: Restarting Bellone in !RETRY_DELAY! seconds..."
"%PYTHON_CMD%" -c "import time; time.sleep(!RETRY_DELAY!)"
if !errorlevel! neq 0 (
    ping -n 6 127.0.0.1 >nul
)

set /a NEXT_DELAY=RETRY_DELAY*2
if !NEXT_DELAY! gtr 60 set "NEXT_DELAY=60"
set "RETRY_DELAY=!NEXT_DELAY!"
goto :run_loop

:log
set "TS=%date% %time%"
echo [%TS%] %~1
>> "%LAUNCHER_LOG%" echo [%TS%] %~1
exit /b 0
