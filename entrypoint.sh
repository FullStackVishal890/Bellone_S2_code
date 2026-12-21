#!/bin/sh
set -u

APP_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
cd "$APP_DIR" || exit 1

mkdir -p logs local_database

MAX_RAPID_CRASHES="${BELLONE_MAX_RAPID_CRASHES:-5}"
RETRY_DELAY="${BELLONE_INITIAL_RETRY_DELAY:-5}"
RAPID_CRASH_COUNT=0
CHILD_PID=""

if [ -x "$APP_DIR/.venv/bin/python" ]; then
    PYTHON_BIN="$APP_DIR/.venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
    PYTHON_BIN="python3"
elif command -v python >/dev/null 2>&1; then
    PYTHON_BIN="python"
else
    echo "ERROR: Python interpreter not found (.venv/bin/python, python3, or python)." >&2
    exit 1
fi

log_msg() {
    TS="$(date '+%Y-%m-%d %H:%M:%S')"
    echo "[$TS] $1"
    echo "[$TS] $1" >> logs/launcher.log
}

forward_signal() {
    log_msg "INFO: Received termination signal; forwarding to Bellone (pid=$CHILD_PID)..."
    if [ -n "$CHILD_PID" ]; then
        kill -TERM "$CHILD_PID" 2>/dev/null || true
        wait "$CHILD_PID" 2>/dev/null || true
    fi
    exit 0
}

trap forward_signal INT TERM

log_msg "INFO: Bellone Linux supervisor started using Python='$PYTHON_BIN'."

while true; do
    START_TS="$(date +%s)"
    "$PYTHON_BIN" main.py &
    CHILD_PID=$!
    wait "$CHILD_PID"
    EXIT_CODE=$?
    CHILD_PID=""
    END_TS="$(date +%s)"
    RUNTIME=$((END_TS - START_TS))

    if [ "$EXIT_CODE" -eq 0 ]; then
        log_msg "INFO: Bellone exited cleanly (code=0, runtime=${RUNTIME}s)."
        exit 0
    fi

    if [ "$EXIT_CODE" -eq 3 ]; then
        log_msg "WARNING: Another Bellone instance is already running (code=3)."
        exit 3
    fi

    if [ "$RUNTIME" -ge 60 ]; then
        RAPID_CRASH_COUNT=0
        RETRY_DELAY="${BELLONE_INITIAL_RETRY_DELAY:-5}"
    else
        RAPID_CRASH_COUNT=$((RAPID_CRASH_COUNT + 1))
    fi

    log_msg "ERROR: Bellone crashed (exit=$EXIT_CODE, runtime=${RUNTIME}s, rapid_streak=${RAPID_CRASH_COUNT}/${MAX_RAPID_CRASHES})."

    if [ "$RAPID_CRASH_COUNT" -ge "$MAX_RAPID_CRASHES" ]; then
        log_msg "CRITICAL: Crash-loop protection triggered. Stopping restarts."
        exit "$EXIT_CODE"
    fi

    log_msg "INFO: Restarting Bellone in ${RETRY_DELAY}s..."
    sleep "$RETRY_DELAY"
    NEXT_DELAY=$((RETRY_DELAY * 2))
    if [ "$NEXT_DELAY" -gt 60 ]; then
        NEXT_DELAY=60
    fi
    RETRY_DELAY="$NEXT_DELAY"
done
