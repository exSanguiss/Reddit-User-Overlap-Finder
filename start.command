#!/usr/bin/env bash
# Double-click on macOS, or run ./start.command on Linux.
cd "$(dirname "$0")"
if command -v python3 >/dev/null 2>&1; then exec python3 reddit_overlap.py; fi
echo "Python 3.8 or newer is required: https://www.python.org/downloads/"; read -r -p "Press Enter to close"
