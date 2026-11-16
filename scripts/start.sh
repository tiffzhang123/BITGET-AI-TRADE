#!/usr/bin/env bash
set -euo pipefail

# Usage: ./scripts/start.sh [paper|demo|live] [all|BTCUSDT,ETHUSDT] [CLI run options...]
project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_root"
mode="${1:-paper}"
symbols="${2:-all}"
if (( $# > 0 )); then shift; fi
if (( $# > 0 )); then shift; fi
case "$mode" in paper|demo|live) ;; *) echo "Mode must be paper, demo or live." >&2; exit 2;; esac
if [[ "$mode" != paper ]]; then
    for credential_name in BITGET_API_KEY BITGET_API_SECRET BITGET_API_PASSPHRASE; do
        if [[ -z "${!credential_name:-}" ]]; then
            echo "Missing $credential_name. Export it in this terminal; .env files are not loaded." >&2
            exit 2
        fi
    done
fi
if [[ "$mode" == live ]]; then
    enabled=0
    for argument in "$@"; do
        if [[ "$argument" == --enable-live ]]; then enabled=1; fi
    done
    if [[ "$enabled" != 1 ]]; then
        echo "Live requires --enable-live and docs/实盘验收.md acceptance." >&2
        exit 2
    fi
fi

if [[ ! -x .venv/bin/python ]]; then
    if ! command -v python3.12 >/dev/null 2>&1; then
        echo "Install Python 3.12 with venv support, or use Docker; see README." >&2
        exit 2
    fi
    python3.12 -m venv .venv
fi
.venv/bin/python -c 'import sys; assert sys.version_info[:2] == (3, 12), "Recreate .venv with Python 3.12"'
if [[ "${BITGET_SKIP_INSTALL:-0}" != 1 ]]; then
    .venv/bin/python -m pip install --upgrade pip
    .venv/bin/python -m pip install -e '.[dev,nautilus]'
fi
mkdir -p data
echo "Mode=$mode; symbols=$symbols; default dashboard=http://127.0.0.1:8000; database=data/$mode.db"
exec .venv/bin/python -m bitget_ai_trade.cli run --mode "$mode" --symbols "$symbols" --db "data/$mode.db" --host 127.0.0.1 --port 8000 "$@"
