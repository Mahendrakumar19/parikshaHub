# ParikshaHub

Exam operations platform for Saptagiri State Recruitment Board: fee payments and answer-key objections, deterministic seat allocation and centre cancellation handling, priority/bulk admit card generation with QR verification, resumable deduplicated OMR scan ingestion, shift-normalised versioned scoring, a standalone Redis/Postgres result read model, and rate-limited SMS/WhatsApp notifications.

## Quick Start (Docker Compose)

```bash
cp .env.example .env
docker compose up --build
```

Scale workers horizontally:

```bash
docker compose up --scale admit-card=3
```

### Running Locally Without Docker

Requires PostgreSQL 16+ and Redis (Redis 7 recommended; Redis 3.x is also supported via automatic list-queue fallback):

```bash
npm install
npm run migrate
# Start services, workers, and simulators:
npm --workspace=payments start
npm --workspace=allocation start
npm --workspace=results start
npm --workspace=admit-card start
npm --workspace=scan-ingest start
npm --workspace=scoring start
npm --workspace=notifications start
npm --workspace=payment-gateway-sim start
npm --workspace=scanning-hub-sim start
npm --workspace=notification-vendors-sim start
```

## Tests, Scenario Runner & Load Test

- **Unit + `fast-check` property tests (Invariants 1–4):**
  ```bash
  npm test
  ```
- **End-to-end scenario runner (against running stack):**
  ```bash
  ./scripts/run-scenario.sh all --seed 42
  # Or run an individual scenario (1, 2, 3, 4, 5, 7, 9, 10, 11, 12, 13, 16):
  ./scripts/run-scenario.sh 3 --seed 42
  ```
- **Result lookup load test (`services/results` read model on `:3007`):**
  ```bash
  npm run loadtest
  ```

## Demo Logins, Live URL & Video

- **Auth / Demo Logins:** Full authentication and React UI are not yet wired. Candidate-scoped endpoints (`GET /allocations/:applicantId`, `GET /admit-cards/:applicantId`, `GET /results/:applicantId`) enforce isolation via an optional `x-applicant-id` request header (`403 Forbidden` on mismatch).
- **Live URL / Video Link:** Not deployed publicly in this local workspace.

## Documentation Index

- [Solution & Scenario Verification](docs/solution.md) — derived requirements, resolved conflicts, Mermaid architecture, service boundaries, decision records, verified scenario table, limitations
- [OpenAPI Specification](docs/openapi.yaml) — HTTP endpoints across services, workers, and simulators
- [Events & Streams Catalogue](docs/events.md) — Redis Streams, message envelopes, consumer groups, retry and DLQ rules
- [Operations & Load Runbook](docs/operations.md) — measured load test benchmarks and 9-lakh release/result day estimates
