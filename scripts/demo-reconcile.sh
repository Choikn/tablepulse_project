#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

exec python3 -u "${ROOT_DIR}/scripts/demo_reconcile.py" "$@"
