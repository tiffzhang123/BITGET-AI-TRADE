#!/usr/bin/env bash
set -euo pipefail

# Starts the idle workbench; options pass to CLI run unchanged.
# Legacy positional mode/symbols remain accepted as initial UI selections.
project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_root"
run_options=()
if (( $# > 0 )) && [[ "$1" != --* ]]; then
    case "$1" in
        paper|demo|live) run_options+=(--mode "$1"); shift ;;
        *) echo "First positional argument must be paper, demo or live; or use CLI options." >&2; exit 2 ;;
    esac
    if (( $# > 0 )) && [[ "$1" != --* ]]; then
        run_options+=(--symbols "$1")
        shift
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
dependency_hash="$(.venv/bin/python -c 'import hashlib; from pathlib import Path; print(hashlib.sha256(Path("pyproject.toml").read_bytes()).hexdigest())')"
installed_hash=""
if [[ -f .venv/workbench-installed.sha256 ]]; then
    installed_hash="$(tr -d '\r\n' < .venv/workbench-installed.sha256)"
fi
if [[ "${BITGET_SKIP_INSTALL:-0}" != 1 ]] && { [[ "$installed_hash" != "$dependency_hash" ]] || [[ "${BITGET_REINSTALL:-0}" == 1 ]]; }; then
    .venv/bin/python -m pip install --upgrade pip
    .venv/bin/python -m pip install -e '.[dev,nautilus]'
    printf '%s\n' "$dependency_hash" > .venv/workbench-installed.sha256
fi
mkdir -p data
echo "Local workbench: http://127.0.0.1:8000; settings database=data/workbench.db"
echo "Configure API and mode in the browser, then click Start. No environment variables are required."
echo "Keep this terminal open. Use the page's Safe Stop before exiting; stopping the process does not flatten positions."
exec .venv/bin/python -m bitget_ai_trade.cli run --db data/workbench.db --host 127.0.0.1 --port 8000 "${run_options[@]}" "$@"
