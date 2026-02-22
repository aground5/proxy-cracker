#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_PATH="${PROXY_CRACKER_VENV_PATH:-/tmp/proxy-cracker-venv}"
HOST="${PROXY_CRACKER_HOST:-0.0.0.0}"
PORT="${PROXY_CRACKER_PORT:-8080}"
DB_PATH="${PROXY_CRACKER_DB_PATH:-$ROOT_DIR/data/proxy_cracker_server.db}"

if [[ "$DB_PATH" != /* ]]; then
  DB_PATH="$ROOT_DIR/$DB_PATH"
fi
DB_DIR="$(dirname "$DB_PATH")"
mkdir -p "$DB_DIR"

if [[ ! -x "$VENV_PATH/bin/python" ]]; then
  python3 -m venv "$VENV_PATH"
fi

source "$VENV_PATH/bin/activate"

if [[ "${PROXY_CRACKER_SKIP_INSTALL:-0}" != "1" ]]; then
  python -m pip install -r "$ROOT_DIR/requirements.txt"
  python -m pip install -e "$ROOT_DIR"
fi

DB_URL="sqlite+aiosqlite:////${DB_PATH#/}"

exec proxy-cracker serve \
  --host "$HOST" \
  --port "$PORT" \
  --database-url "$DB_URL"
