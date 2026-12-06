#!/usr/bin/env bash
# Usage: ./scripts/run-scenario.sh <scenario-number|all> [--seed N]
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SCENARIO="${1:-all}"
SEED="42"

shift || true
while [[ $# -gt 0 ]]; do
  case "$1" in
    --seed)
      SEED="${2:-42}"
      shift 2
      ;;
    *)
      shift
      ;;
  esac
done

npx tsx "$ROOT/scripts/run-scenario.ts" "$SCENARIO" "$SEED"
