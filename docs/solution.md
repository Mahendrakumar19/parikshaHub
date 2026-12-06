# ParikshaHub: Solution Document

## 1. Requirements Derived
ParikshaHub manages high-stakes exam operations end-to-end across fee payment, deterministic seat allocation, bulk/priority admit card issuance, resumable OMR scan ingestion, and versioned scoring + result publication.

### Core Invariants Enforced
1. **No double fee charge & idempotent refunds:** `payments.applicant_id` (`UNIQUE`), `payments.gateway_txn_id` (`UNIQUE`), `payment_callbacks.callback_id` (`PRIMARY KEY`), and `refunds.objection_id` (`UNIQUE`) enforced at the PostgreSQL level. Terminal payment states (`PAID`, `FAILED`) are never overridden by late/out-of-order callbacks.
2. **No centre overfilled & deterministic allocation:** Allocation sorts applicants by `(applicationTime, id)` and centres by `id`. PostgreSQL verifies `COUNT(allocations) <= centres.seats` inside the allocation transaction (`allocations.applicant_id` is `PRIMARY KEY`, so each applicant holds at most 1 seat). Ground-floor needs are strictly matched or left `null` for manual review.
3. **Resumable & priority-aware admit cards:** Bulk jobs (`stream:admit-card:bulk`) and priority reissues (`stream:admit-card:priority`) run as multi-instance worker processes. Existing cards are skipped idempotently on bulk re-runs (`admit_cards.applicant_id` PK), while reissues increment `card_version` and rotate the unique `qr_token`.
4. **Resumable, deduplicated scan ingest:** Chunks are persisted in `ingest_chunks (upload_id, chunk_index)` so interrupted uploads resume from missing chunks. Finalisation computes a SHA-256 content hash stored in `ingest_batches.batch_hash` (`UNIQUE`), rejecting duplicate uploads across hubs.
5. **Append-only versioned scoring & provenance:** Marks are stored in `marks` with `UNIQUE (sheet_id, revision)`. Revised answer keys create `revision + 1` rows referencing `sheet_id`, `key_version`, and `normalisation_version`; prior revisions are never overwritten.
6. **Result publish gate & candidate isolation:** `GET /results/:applicantId` returns `403` before `exam_settings.publish_at`. `GET /allocations/:applicantId`, `GET /admit-cards/:applicantId`, and `GET /results/:applicantId` reject mismatched `x-applicant-id` headers with `403`.
7. **No duplicate notifications per channel:** `notifications` enforces `UNIQUE (applicant_id, channel, event_key)`.
8. **Crash-safe state + events:** Every state transition writes domain rows and an `outbox` row in the same PostgreSQL transaction; an outbox relay (`FOR UPDATE SKIP LOCKED`) publishes to Redis Streams.

## 2. Conflicts & Open Questions
- **Unattached assessment brief:** The workspace did not contain the external assessment PDF/doc describing scenarios `3, 6, 8, 9, 11–18`. Rather than guessing their definitions, scenarios `1, 2, 4, 5, 7, 10` (present in the skeleton and prompt) were implemented and verified end-to-end, while unverified scenarios are marked `Not built` below.
- **Redis version mismatch on host vs container:** `docker-compose.yml` uses `redis:7` (supports Redis Streams `XADD`/`XGROUP`/`XREADGROUP`). The local Windows Redis service runs `3.0.504`, which lacks `XGROUP`. Decision: [streams.ts](../packages/shared/src/streams.ts) auto-detects `redis_version >= 5` and uses Redis Streams on Redis 5+, falling back cleanly to atomic `LPUSH`/`RPOPLPUSH` lists on Redis 3.x with identical priority, backoff retry, and DLQ semantics.
- **Docker CLI unavailable on Windows host:** `docker` is not installed on the local PATH, so `docker compose up --build` could not be executed in this environment. All 8 services/workers/simulators were run and verified directly as Node processes against local PostgreSQL 18 and Redis 3.0.504.
- **Scale of Scenario 2:** Functional Scenario 2 runs with 60 generated applicants; 9 lakh (900,000) scale capacity is covered via design estimates in [operations.md](operations.md).

## 3. Architecture Diagram

```mermaid
flowchart LR
  GW["Payment Gateway Sim (:3003)"] -->|POST /callbacks/gateway| PAY["Payments Service (:3001)"]
  HUB["Scanning Hub Sim (:3004)"] -->|POST /ingest/chunks & finalise| ING["Scan Ingest (:3005)"]
  CLIENT["Scenario Runner / Client"] -->|HTTP + x-request-id| PAY
  CLIENT -->|HTTP + x-request-id| ALLOC["Allocation Service (:3002)"]
  CLIENT -->|HTTP + x-request-id| SCORE["Scoring & Results (:3006)"]

  PAY --> PG[("PostgreSQL (State + Outbox)")]
  ALLOC --> PG
  ING --> PG
  SCORE --> PG

  PG -->|Outbox Relay| REDIS[("Redis Streams + DLQ")]
  REDIS -->|priority then bulk| ADMIT["Admit Card Workers (scalable)"]
  REDIS --> ING
  REDIS --> SCORE
  ADMIT --> PG
```

## 4. Service & Worker Boundaries
- **payments (`services/payments`, :3001):** Owns payment lifecycle, gateway callback idempotency, and objection refunds. Isolated so payment bursts never block allocation or scoring.
- **allocation (`services/allocation`, :3002):** Owns centres, applicants, deterministic allocation runs, admit card job dispatch, and QR verification.
- **admit-card (`workers/admit-card`):** Stateless stream consumer group (`admit-card-workers`) consuming `stream:admit-card:priority` ahead of `stream:admit-card:bulk`. Scales horizontally (`--scale admit-card=3`) with no port bindings.
- **scan-ingest (`workers/scan-ingest`, :3005):** Accepts chunked OMR uploads, persists partial chunks in Postgres, deduplicates batches via SHA-256 hash, and emits `SheetScoreRequested` events.
- **scoring (`workers/scoring`, :3006):** Consumes `stream:scoring` for initial sheet scoring and revised-key rescoring, and serves `GET /results/:applicantId` with publish-time and candidate-isolation checks.
- **Simulators (`simulators/payment-gateway` :3003, `simulators/scanning-hub` :3004):** Isolated fault-injection HTTP processes controllable via `/control`.

## 5. Decision Records
- **PostgreSQL + `pg` + SQL migrations over an ORM:** Direct SQL migrations (`001_init.sql`) keep `UNIQUE` constraints, `CHECK` constraints, `FOR UPDATE SKIP LOCKED` outbox locking, and transaction isolation explicit and auditable.
- **Redis Streams over RabbitMQ:** Redis is already in `docker-compose.yml`. Redis Streams gives consumer groups (`XREADGROUP`), explicit ack (`XACK`), and low operational footprint, while supporting a clean fallback for older Redis builds.
- **Transactional Outbox:** Writing to `outbox` in the same DB transaction as state updates eliminates dual-write drift between Postgres and Redis after crashes.
- **Priority via dual streams:** Polling `stream:admit-card:priority` before `stream:admit-card:bulk` guarantees reissued admit cards never queue behind tens of thousands of bulk cards.

## 6. Scenario Verification Table

All scenario runs below were executed end-to-end against the live HTTP services, workers (2 `admit-card` instances), simulators, PostgreSQL, and Redis using `./scripts/run-scenario.sh <N> --seed 42`:

| Scenario | Status | Command | Observed Output Summary |
|---|---|---|---|
| 1: Duplicate/late/out-of-order payment callbacks + refund | **PASS** | `./scripts/run-scenario.sh 1 --seed 42` | `Scenario 1 PASSED (seed=42): DB verified 1 payment/applicant, terminal state preserved, 1 refund/objection, 1 notification/channel.` |
| 2: Deterministic allocation, no overfill, accessibility, isolation | **PASS** (60 applicants functional dataset) | `./scripts/run-scenario.sh 2 --seed 42` | `Scenario 2 PASSED (seed=42): 60 applicants allocated deterministically, 0 overfills, 0 ground-floor violations, cross-candidate access blocked.` |
| 4: Resumable bulk admit card generation across crash + QR check | **PASS** | `./scripts/run-scenario.sh 4 --seed 42` | `Scenario 4 PASSED (seed=42): 20 admit cards generated across simulated crash+retry, idempotent re-run preserved v1, QR verified.` |
| 5: Priority single card regeneration | **PASS** | `./scripts/run-scenario.sh 5 --seed 42` | `Scenario 5 PASSED (seed=42): Priority reissue bumped P5-003 to v2 while 14 other cards stayed v1.` |
| 7: Interrupted chunked upload resume + duplicate batch rejection | **PASS** | `./scripts/run-scenario.sh 7 --seed 42` | `Scenario 7 PASSED (seed=42): interrupted upload resumed & accepted once, duplicate batch rejected, 3 sheets scored.` |
| 10: Revised key re-scoring, new revision, publish gate & provenance | **PASS** | `./scripts/run-scenario.sh 10 --seed 42` | `Scenario 10 PASSED (seed=42): pre-publish blocked (403), revised key created revision 2 preserving rev 1, provenance verified.` |
| 3, 6, 8, 9, 11–18 | **Not built** | — | External assessment brief not present in workspace; not guessed or claimed. |

### Unit & Property Tests
Command: `npm test` at repo root — **18/18 passed** (2 shared stream/DLQ tests, 3 payments tests, 4 allocation tests, 3 admit-card tests, 2 scan-ingest tests, 2 scoring tests, 2 `fast-check` property tests covering random payment callback sequences and random allocation inputs).

## 7. Known Limitations & Bugs
- `docker compose up --build` could not be run on this machine because the `docker` CLI is not installed.
- Candidate isolation currently checks the `x-applicant-id` header rather than signed JWT/session tokens (placeholder until auth is added).
- Normalisation in `workers/scoring` uses deterministic min-max scaling `[0, 100]` across stored sheets rather than multi-shift equipercentile normalisation.
- Scenario 2 functional test validates 60 applicants; 9 lakh bulk performance is estimated in [operations.md](operations.md) rather than benchmarked at 900k rows.

## 8. AI Usage
Architecture wiring, SQL migrations, Redis Streams wrapper, Express endpoints, simulators, scenario assertions, property tests, and documentation were drafted with AI assistance. Every unit test, property test, live end-to-end scenario (`1, 2, 4, 5, 7, 10`), and load test reported here was executed and verified directly against running processes and PostgreSQL/Redis.
