#!/usr/bin/env bash
# Runs the automated tests for the scenarios that are built so far.
# Usage: ./scripts/run-scenario.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
for svc in services/payments services/allocation workers/admit-card workers/scan-ingest workers/scoring; do
  echo "== $svc"
  (cd "$ROOT/$svc" && npm install --silent && npm test)
done
