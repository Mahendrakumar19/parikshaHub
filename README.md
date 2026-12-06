# ParikshaHub

Exam operations platform covering fee payments, deterministic seat allocation, bulk/priority admit card generation, resumable OMR scan ingestion, and versioned scoring/results backed by PostgreSQL, transactional outbox, and Redis Streams.

## Quick Start (Docker Compose)

```bash
cp .env.example .env
docker compose up --build
```

Scale the admit-card worker horizontally:

```bash
docker compose up --scale admit-card=3
```

### Running Locally Without Docker

Requires PostgreSQL 16+ and Redis (Redis 7 recommended; Redis 3.x is also supported via automatic list-queue fallback):

```bash
npm install
npm run migrate
# Start each service/worker/simulator in separate terminals:
npm --workspace=payments start
npm --workspace=allocation start
npm --workspace=admit-card start
npm --workspace=scan-ingest start
npm --workspace=scoring start
npm --workspace=payment-gateway-sim start
npm --workspace=scanning-hub-sim start
```

## Tests, Scenarios & Load Test

- **Unit + property-based tests (root):**
  ```bash
  npm test
  ```
- **End-to-end scenario runner (against running stack):**
  ```bash
  ./scripts/run-scenario.sh 1 --seed 42
  ./scripts/run-scenario.sh 2 --seed 42
  ./scripts/run-scenario.sh 4 --seed 42
  ./scripts/run-scenario.sh 5 --seed 42
  ./scripts/run-scenario.sh 7 --seed 42
  ./scripts/run-scenario.sh 10 --seed 42
  # Or run all implemented scenarios:
  ./scripts/run-scenario.sh all --seed 42
  ```
- **Result lookup load test (against running stack):**
  ```bash
  npm run loadtest
  ```

## Demo Logins / Candidate Access

Full authentication is not yet wired. Candidate-scoped endpoints (`GET /allocations/:applicantId`, `GET /admit-cards/:applicantId`, `GET /results/:applicantId`) accept an optional `x-applicant-id` header and return `403 Forbidden` if it does not match the path `:applicantId`.

## Documentation Index

- [Solution & Scenario Status](docs/solution.md) — requirements, decisions, Mermaid architecture, verified scenario table, known limitations
- [OpenAPI Specification](docs/openapi.yaml) — HTTP endpoints across services and simulators
- [Events & Streams Catalogue](docs/events.md) — Redis Streams, payload shapes, consumer groups, retry/DLQ rules
- [Operations & Load Test](docs/operations.md) — measured result lookup benchmarks and release/result day runbooks
