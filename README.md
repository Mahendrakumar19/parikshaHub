# ParikshaHub (minimum-level skeleton)

## Setup
```
docker compose up -d        # postgres, redis (services not yet wired)
./scripts/run-scenario.sh   # installs deps and runs the tests
```

## Layout
- services/payments: scenario 1
- services/allocation: scenario 2
- workers/admit-card: scenarios 4, 5
- workers/scan-ingest: scenario 7
- workers/scoring: scenario 10
- simulators/payment-gateway: duplicate callback simulator
- docs/solution.md: status, limitations, decisions

See docs/solution.md for what works and what does not.
