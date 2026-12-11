#!/usr/bin/env bash
# Run the Twitter clone with one command. The first run sets everything up.
#
#   ./run.sh          start the app and open the web app in your browser (Ctrl+C stops it)
#   ./run.sh demo     start the app, run the walkthrough of every course topic, then stop
#   ./run.sh test     run the tests
#   ./run.sh video    record a demo video of the web app to demo-video.webm
#   ./run.sh help     show this help
#
# Settings (put them before the command, e.g. PORT=18000 ./run.sh):
#   PORT=8000         first port; the services use PORT to PORT+12, and gRPC uses PORT+51
#   NO_BROWSER=1      don't open the browser
set -euo pipefail
cd "$(dirname "$0")"

PORT="${PORT:-8000}"
URL="http://localhost:$PORT"
VENV=.venv
PY="$VENV/bin/python"

say()  { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31mError:\033[0m %s\n' "$*" >&2; exit 1; }

# ------------------------------------------------------------------ setup
find_python() {
  for cmd in python3.12 python3.13 python3.11 python3; do
    if command -v "$cmd" >/dev/null 2>&1 &&
       "$cmd" -c 'import sys; sys.exit(sys.version_info < (3, 11) or sys.version_info.releaselevel != "final")' 2>/dev/null; then
      echo "$cmd"; return 0
    fi
  done
  return 1
}

deps_hash() { cat requirements-dev.txt libs/common/pyproject.toml | shasum | cut -d' ' -f1; }

# pip install into the venv. Uses uv when it is installed (faster, and venvs made by uv have no pip).
pip_install() {
  if command -v uv >/dev/null 2>&1; then
    uv pip install --quiet --python "$PY" "$@"
  else
    "$PY" -m pip --version >/dev/null 2>&1 || "$PY" -m ensurepip --upgrade >/dev/null
    "$PY" -m pip install --quiet "$@"
  fi
}

setup() {
  if [ ! -x "$PY" ]; then
    local python
    python=$(find_python) || fail "Python 3.11 or newer is needed (3.12 recommended).
       On macOS: brew install python@3.12"
    say "Creating the virtual environment with $($python --version)"
    "$python" -m venv "$VENV"
  fi
  if [ "$(cat "$VENV/.deps-hash" 2>/dev/null)" != "$(deps_hash)" ]; then
    say "Installing dependencies (first run only, about a minute)"
    pip_install -r requirements-dev.txt
    deps_hash > "$VENV/.deps-hash"
  fi
}

# ------------------------------------------------------------------ helpers
port_busy() { lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1; }
app_up()    { curl -fs "$URL/health/ready" >/dev/null 2>&1; }

check_ports() {
  local p
  for p in $(seq "$PORT" $((PORT + 12))) $((PORT + 51)); do
    port_busy "$p" && fail "port $p is already in use. Stop whatever uses it, or pick other ports: PORT=18000 ./run.sh"
  done
  return 0
}

wait_until_up() {
  local i
  for i in $(seq 120); do app_up && return 0; sleep 0.5; done
  fail "the app did not start within 60 seconds; see the messages above"
}

open_browser() {
  [ -n "${NO_BROWSER:-}" ] && return 0
  if command -v open >/dev/null 2>&1; then open "$URL"
  elif command -v xdg-open >/dev/null 2>&1; then xdg-open "$URL" >/dev/null 2>&1
  fi
  return 0
}

STACK_PID=""
start_in_background() {   # $1 = data folder (empty: ./data)
  DEVSTACK_BASE_PORT="$PORT" DATA_DIR="${1:-$PWD/data}" "$PY" scripts/devstack.py > "${LOG:-/dev/null}" 2>&1 &
  STACK_PID=$!
  trap 'stop_background' EXIT INT TERM
  wait_until_up
}
stop_background() {
  if [ -n "$STACK_PID" ] && kill -0 "$STACK_PID" 2>/dev/null; then
    kill -INT "$STACK_PID" 2>/dev/null || true
    wait "$STACK_PID" 2>/dev/null || true
  fi
  STACK_PID=""
}

# ------------------------------------------------------------------ commands
cmd_start() {
  if app_up; then
    say "The app is already running at $URL"
    open_browser; return 0
  fi
  check_ports
  say "Starting 13 services. The web app opens at $URL when they are ready. Press Ctrl+C to stop."
  ( wait_until_up && open_browser ) &
  DEVSTACK_BASE_PORT="$PORT" exec "$PY" scripts/devstack.py
}

cmd_demo() {
  if app_up; then
    say "Using the app that is already running at $URL"
  else
    check_ports
    say "Starting the app in the background"
    start_in_background ""
  fi
  GATEWAY="$URL" "$PY" scripts/demo.py
}

cmd_test() {
  "$PY" -m pytest -q
}

cmd_video() {
  # A fresh copy of the app with its own data, so the recording always starts from an empty app.
  "$PY" -c 'import playwright' 2>/dev/null || {
    say "Installing Playwright, used only to record the video"
    pip_install playwright
  }
  "$PY" -m playwright install ffmpeg >/dev/null
  if [ ! -d "/Applications/Google Chrome.app" ] && ! command -v google-chrome >/dev/null 2>&1; then
    say "Google Chrome not found: downloading Playwright's Chromium"
    "$PY" -m playwright install chromium
  fi
  check_ports
  local data
  data=$(mktemp -d)
  say "Starting a fresh copy of the app"
  start_in_background "$data"
  say "Recording (about 90 seconds)"
  GATEWAY="$URL" CHAOS_URL="http://localhost:$((PORT + 4))" "$PY" scripts/record_video.py demo-video.webm
  stop_background
  rm -rf "$data"
  say "Saved demo-video.webm (plays in Chrome, Firefox or VLC)"
}

case "${1:-start}" in
  start)          setup; cmd_start ;;
  demo)           setup; cmd_demo ;;
  test)           setup; cmd_test ;;
  video)          setup; cmd_video ;;
  help|-h|--help) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//' ;;
  *)              fail "unknown command '$1'. Try: ./run.sh help" ;;
esac
