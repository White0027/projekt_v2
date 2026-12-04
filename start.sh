#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

HOST="127.0.0.1"
PORT="8000"
URL="http://${HOST}:${PORT}"

# Prefer Python 3.12 (matches GitHub Actions and avoids wheel issues on bleeding-edge Python), fallback to python3
if command -v python3.12 >/dev/null 2>&1; then
  PYTHON_BIN="python3.12"
else
  PYTHON_BIN="python3"
fi

# Create .venv and install dependencies automatically on first run
if [ ! -x ".venv/bin/python" ]; then
  echo "Vytvářím virtuální prostředí (.venv) pomocí ${PYTHON_BIN}..."
  "$PYTHON_BIN" -m venv .venv
fi

if [ ! -x ".venv/bin/uvicorn" ]; then
  echo "Instaluji závislosti z requirements.txt..."
  if command -v uv >/dev/null 2>&1; then
    uv pip install --python .venv/bin/python -r requirements.txt
  else
    .venv/bin/pip install --upgrade pip
    .venv/bin/pip install -r requirements.txt
  fi
fi

# Open browser automatically once uvicorn responds with HTTP 200
(
  for _ in $(seq 1 100); do
    if curl -fsS --max-time 1 "${URL}/" >/dev/null 2>&1; then
      if command -v xdg-open >/dev/null 2>&1; then
        xdg-open "$URL" >/dev/null 2>&1 &
      fi
      break
    fi
    sleep 0.3
  done
) &
OPEN_PID=$!

cleanup() {
  kill "$OPEN_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "Spouštím Local Market Toolset na ${URL} (ukončení: Ctrl+C)..."
.venv/bin/uvicorn main:app --host "$HOST" --port "$PORT" --reload
