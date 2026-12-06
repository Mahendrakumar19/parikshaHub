# ParikshaHub

Exam operations platform for Saptagiri State Recruitment Board: fee payments and answer-key objections, deterministic seat allocation and centre cancellation handling, priority/bulk admit card generation with QR verification, resumable deduplicated OMR scan ingestion with manual review fallback, offline attendance reconciliation, shift-normalised versioned scoring, a standalone Redis/Postgres result read model, deterministic merit-list rebuilds, rate-limited SMS/WhatsApp notifications, HMAC-signed department webhooks, and a React + Vite portal.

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
# Start services, workers, simulators, and UI:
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
npm --workspace=department-webhook-sim start
npm --workspace=web run dev
```

## Tests, Scenario Runner & Load Test

- **Unit + `fast-check` property tests (Invariants 1–4):**
  ```bash
  npm test
  ```
- **End-to-end scenario runner (all 18 scenarios against running stack):**
  ```bash
  ./scripts/run-scenario.sh all --seed 42
  # Or run any individual scenario 1..18:
  ./scripts/run-scenario.sh 14 --seed 42
  ```
- **Result lookup load test (`services/results` read model on `:3007`):**
  ```bash
  npm run loadtest
  ```
- **9-lakh seat allocation scale benchmark (900,000 applicants, 450 centres, 30 districts):**
  ```bash
  npm run bench:9lakh
  ```
- **Frontend build check:**
  ```bash
  npm --workspace=web run build
  ```

## Demo Logins, Live URL & Video

| Role | Username | Password | Scope |
|---|---|---|---|
| Candidate | `A-001` | `demo-candidate` | Own payment, allocation, admit card, result (`sub === applicantId`) |
| Admin (Controller) | `admin` | `demo-admin` | Progress, readiness, review queue, DLQ alerts, merit rebuild |
| Helpdesk | `helpdesk` | `demo-helpdesk` | Lookup any candidate's admit card status or mark revisions |
| Department | `DEPT-A` | `demo-dept` | Department webhook delivery inspection & retry |

Endpoints issue and verify HS256 JWT tokens via `POST /auth/login` and `Authorization: Bearer <token>` (also accepting `x-applicant-id` for scripted test compatibility).
- **Live URL / Video Link:** Not deployed publicly in this local workspace.

## Documentation Index

- [Solution & Scenario Verification](docs/solution.md) — derived requirements, resolved conflicts, Mermaid architecture, service boundaries, decision records, all 18 scenario results, limitations
- [OpenAPI Specification](docs/openapi.yaml) — HTTP endpoints across services, workers, read model, and simulators
- [Events & Streams Catalogue](docs/events.md) — Redis Streams, message envelopes, schema versioning, consumer groups, retry and DLQ rules
- [Operations & Load Runbook](docs/operations.md) — measured load test benchmarks and 9-lakh release/result day estimates
