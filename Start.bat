@echo off
setlocal
cd /d "%~dp0"

rem Try the Windows Python launcher first, but only if it can start Python 3.8+.
where py >nul 2>nul
if not errorlevel 1 (
    py -3 -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 8) else 1)" >nul 2>nul
    if not errorlevel 1 (
        py -3 "%~dp0reddit_overlap.py"
        goto :end
    )
)

rem Fall back to python.exe on PATH if the launcher is missing or misconfigured.
where python >nul 2>nul
if not errorlevel 1 (
    python -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 8) else 1)" >nul 2>nul
    if not errorlevel 1 (
        python "%~dp0reddit_overlap.py"
        goto :end
    )
)

echo Python 3.8 or newer could not be started.
echo.
echo Open Command Prompt and run:  py -0p
echo This lists the Python installations known to the launcher.
echo If Python is not installed, install it from https://www.python.org/downloads/
echo During installation, enable the option to add Python to PATH.

echo.
:end
pause
