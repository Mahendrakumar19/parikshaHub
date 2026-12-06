# ParikshaHub: Solution Document

## 1. Requirements Derived
ParikshaHub runs the Saptagiri State Recruitment Board exam lifecycle: fee payment and answer-key objections, deterministic seat allocation and centre cancellation handling, bulk/priority admit card generation with QR verification, resumable deduplicated OMR scan ingestion, shift-normalised versioned scoring, clock-gated result read-model lookups, and rate-limited multi-channel notifications.

### Core Invariants Enforced
1. **No double fee charge & idempotent refunds:** `payments.applicant_id` (`UNIQUE`), `payments.gateway_txn_id` (`UNIQUE`), `payment_callbacks.callback_id` (`PRIMARY KEY`), `objections.objection_id` (`PRIMARY KEY`), and `refunds.objection_id` (`UNIQUE`) enforced in PostgreSQL. Terminal payment states (`PAID`, `FAILED`) never flip on late/out-of-order callbacks.
2. **No centre overfilled & deterministic allocation:** Allocation orders applicants by `(applicationTime, id)` and centres by `id`. PostgreSQL verifies `COUNT(allocations) <= centres.seats` inside the allocation transaction (`allocations.applicant_id` is `PRIMARY KEY`). Ground-floor accessibility is strictly honored or flagged (`null`).
3. **Minimal-disturbance centre cancellation & QR revocation:** Cancelling a centre (`POST /centres/:centreId/cancel`) moves only displaced candidates without disturbing unaffected candidates, records old QR tokens in `revoked_qr_tokens` (`410 Gone` on check), enqueues priority reissues, and notifies once per channel.
4. **Resumable & priority admit cards:** Bulk generation (`stream:admit-card:bulk`) and priority reissues (`stream:admit-card:priority`) run as scalable worker processes. Already-generated cards are skipped idempotently (`admit_cards.applicant_id` PK).
5. **Resumable, deduplicated scan ingest:** Chunks persist in `ingest_chunks (upload_id, chunk_index)`. Finalisation enforces `ingest_batches.batch_hash` (`UNIQUE`), rejecting duplicate uploads across hubs.
6. **Versioned scoring, shift normalisation & provenance:** `marks` enforces `UNIQUE (sheet_id, revision)` and stores `sheet_id`, `key_version`, `normalisation_version`, and `reason`. Shift normalisation follows `(raw - shiftMean) / shiftSd * overallSd + overallMean` rounded to 2 decimal places.
7. **Publish-time clock gate & scoring-independent read model:** `results` (`:3007`) serves from Redis (`result:<applicantId>`) and PostgreSQL `published_results`, respecting `publish_at` and simulated clock overrides (`POST /admin/clock`), and continues serving `200 OK` when `scoring` (`:3006`) is stopped.
8. **No duplicate notifications per channel & dead-letter isolation:** `notifications` enforces `UNIQUE (applicant_id, channel, event_key)`. Corrupt sheet images move to `dlq:stream:scoring` + `dlq_alerts` without blocking valid sheets behind them.
9. **Candidate data isolation:** `x-applicant-id` mismatches on `/allocations/:id`, `/admit-cards/:id`, and `/results/:id` return `403`.
10. **Crash-safe state + events:** Every state change writes domain rows and an `outbox` row inside one PostgreSQL transaction; `flushOutboxOnce` relays events with `FOR UPDATE SKIP LOCKED`.

## 2. Conflicts & Open Questions Resolved
1. **Gateway callback vs status query disagreement / late callbacks (Finance):**
   *Conflict:* Callback arrives twice, times out, or arrives after a terminal state.
   *Decision:* Callback IDs are deduplicated by `payment_callbacks.callback_id` PK; once a payment reaches `PAID` or `FAILED`, late conflicting callbacks are recorded for audit but never override the terminal state.
2. **Centre cancels 3 days before exam vs deterministic full re-run (Controller):**
   *Conflict:* Re-running full allocation would shuffle unaffected candidates who already downloaded admit cards.
   *Decision:* `POST /centres/:centreId/cancel` re-allocates *only* candidates assigned to the cancelled centre into remaining seats (honoring district prefs + ground floor), leaving everyone else untouched.
3. **Unreadable/corrupt sheets vs "publish only when every sheet is scored" (Scanning vs Chairman):**
   *Conflict:* Waiting indefinitely on corrupt/unreadable sheets stalls scoring for 99.7% of candidates; publishing with missing sheets violates completeness.
   *Decision:* Corrupt payloads in `stream:scoring` retry twice and route to `dlq:stream:scoring` + `dlq_alerts` (`GET /alerts`) so valid sheets finish immediately while operators resolve flagged sheets before `publish_at`. (A dedicated human-review UI workflow for Scenario 8 is left unbuilt.)
4. **SMS 100/s + 2% silent drop vs WhatsApp cost & late receipts (IT cell):**
   *Conflict:* SMS is cheap but rate-limited and silently drops 2%; WhatsApp is costly and confirms late.
   *Decision:* Send first via SMS with token-bucket/429 backoff; run reconciliation (`POST /notifications/reconcile`) against vendor delivery status and fall back to WhatsApp only for `UNDELIVERED` SMS, deduplicating via `UNIQUE (applicant_id, channel, event_key)`.
5. **Testing publish-minute deadlines without waiting (Architecture):**
   *Decision:* Added `exam_settings.simulated_now` (`POST /admin/clock`) checked by `results` and `scoring` so time-gated publish transitions are tested deterministically.
6. **Redis 3.0.504 on Windows host vs Redis 7 in Docker Compose:**
   *Decision:* [streams.ts](../packages/shared/src/streams.ts) auto-detects `redis_version >= 5` to use native Redis Streams (`XADD`/`XGROUP`/`XREADGROUP`) in Docker (`redis:7`) and falls back seamlessly to atomic `LPUSH`/`RPOPLPUSH` queues on Redis 3.x.
7. **Docker CLI unavailable on Windows host:**
   *Honest note:* `docker` is not installed on the local PATH, so `docker compose up --build` could not be executed on this machine. All 10 Node processes were run directly against PostgreSQL 18 and Redis 3.0.504.

## 3. Architecture Diagram

```mermaid
flowchart LR
  GW["Payment Gateway Sim (:3003)"] -->|callbacks| PAY["Payments (:3001)"]
  HUB["Scanning Hub Sim (:3004)"] -->|chunked upload| ING["Scan Ingest (:3005)"]
  CLIENT["Client / Runner"] -->|HTTP + x-request-id| PAY
  CLIENT --> ALLOC["Allocation (:3002)"]
  CLIENT --> RES["Results Read Model (:3007)"]

  PAY --> PG[("PostgreSQL (State + Outbox + Read Model)")]
  ALLOC --> PG
  ING --> PG
  SCORE["Scoring Worker/API (:3006)"] --> PG
  NOTIF["Notification Worker (:3009)"] --> PG

  PG -->|Outbox Relay| REDIS[("Redis Streams + Cache + DLQ")]
  REDIS -->|priority then bulk| ADMIT["Admit Card Workers"]
  REDIS --> ING
  REDIS --> SCORE
  REDIS --> NOTIF
  REDIS -->|cache| RES
  ADMIT --> PG
  NOTIF --> VEND["SMS / WhatsApp Sim (:3008)"]
```

## 4. Service & Worker Boundaries
- **payments (`services/payments`, :3001):** Payments, callbacks, objections, and idempotent refunds.
- **allocation (`services/allocation`, :3002):** Centres, deterministic allocation, centre cancellation, admit card dispatch, QR verification.
- **admit-card (`workers/admit-card`):** Scalable stream consumer (`admit-card-workers`) prioritizing `stream:admit-card:priority` ahead of `stream:admit-card:bulk`.
- **scan-ingest (`workers/scan-ingest`, :3005):** Resumable chunked uploads, SHA-256 batch deduplication, scoring fan-out.
- **scoring (`workers/scoring`, :3006):** Sheet scoring, crash-safe revised-key rescoring, shift normalisation, DLQ alerts, clock control.
- **results (`services/results`, :3007):** Standalone read-model API serving Redis-cached and `published_results` lookups even when `scoring` is stopped.
- **notifications (`workers/notifications`, :3009):** Rate-limited SMS dispatch with 429 back-pressure and WhatsApp reconciliation fallback.
- **Simulators (`:3003`, `:3004`, `:3008`):** Payment gateway, scanning hub, and SMS/WhatsApp vendor simulators.

## 5. Decision Records
- **PostgreSQL + raw SQL migrations over Prisma/Drizzle:** Keeps `UNIQUE`/`CHECK` invariants, `FOR UPDATE SKIP LOCKED` outbox polling, and atomic transactions explicit with zero ORM overhead.
- **Redis Streams + Outbox over RabbitMQ:** Redis already backs result read-model caching; Streams provide consumer groups, explicit `XACK`, and priority dual-stream polling in one dependency.
- **Materialized read model (`published_results` + Redis) in `services/results`:** Isolates peak result-day read traffic (20 lakh/hr target) from heavy scoring/rescoring writes and survives scoring downtime.

## 6. Scenario Verification Table

Executed against the live stack (PostgreSQL 18, Redis 3.0.504, all services, 2 `admit-card` instances, all simulators) via `./scripts/run-scenario.sh <N> --seed 42`:

| Scenario | Status | Command | Observed Output Summary |
|---|---|---|---|
| 1: Duplicate/late/out-of-order payment callbacks + refund | **PASS** | `./scripts/run-scenario.sh 1 --seed 42` | `Scenario 1 PASSED (seed=42): DB verified 1 payment/applicant, terminal state preserved, 1 refund/objection, 1 notification/channel.` |
| 2: Deterministic allocation, no overfill, accessibility, isolation | **PASS** (60 applicants functional dataset) | `./scripts/run-scenario.sh 2 --seed 42` | `Scenario 2 PASSED (seed=42): 60 applicants allocated deterministically, 0 overfills, 0 ground-floor violations, cross-candidate access blocked.` |
| 3: Centre cancellation, minimal move, QR revocation, reissue | **PASS** | `./scripts/run-scenario.sh 3 --seed 42` | `Scenario 3 PASSED (seed=42): C1 cancelled, 5 displaced candidates moved & reissued v2 cards, old QRs revoked (410), unaffected candidates untouched.` |
| 4: Resumable bulk admit cards across crash + QR check | **PASS** | `./scripts/run-scenario.sh 4 --seed 42` | `Scenario 4 PASSED (seed=42): 20 admit cards generated across simulated crash+retry, idempotent re-run preserved v1, QR verified.` |
| 5: Priority single card regeneration | **PASS** | `./scripts/run-scenario.sh 5 --seed 42` | `Scenario 5 PASSED (seed=42): Priority reissue bumped P5-003 to v2 while 14 other cards stayed v1.` |
| 6: Concurrent admit card status while bulk running | **Not built as standalone scenario** | — | Status endpoint `GET /admit-cards/:applicantId` works; high-concurrency download scenario not scripted. |
| 7: Interrupted chunked upload resume + duplicate batch | **PASS** | `./scripts/run-scenario.sh 7 --seed 42` | `Scenario 7 PASSED (seed=42): interrupted upload resumed & accepted once, duplicate batch rejected, 3 sheets scored.` |
| 8: Machine-unreadable manual review queue | **Not built** | — | No human-review queue UI/endpoint yet. |
| 9: Objections & upheld refunds exactly once | **PASS** (30 objections functional dataset) | `./scripts/run-scenario.sh 9 --seed 42` | `Scenario 9 PASSED (seed=42): 30 objections processed, 12 upheld refunded exactly once.` |
| 10: Revised key re-scoring, normalisation, reason, publish gate | **PASS** | `./scripts/run-scenario.sh 10 --seed 42` | `Scenario 10 PASSED (seed=42): pre-publish blocked (403), revised key created revision 2 with reason & normalisation, rev 1 preserved.` |
| 11: Scoring worker crash halfway through rescore | **PASS** | `./scripts/run-scenario.sh 11 --seed 42` | `Scenario 11 PASSED (seed=42): scoring crashed after 4 sheets, resumed & finished all 10 rev-2 marks with zero duplicates.` |
| 12: Exact publish minute + read model survives scoring down | **PASS** | `./scripts/run-scenario.sh 12 --seed 42` + scoring process killed | `Scenario 12 PASSED (seed=42): clock-gated publish flipped 403 -> 200 at exact minute, served via independent Redis read model.` Verified `Scoring (:3006) down=True; Read model (:3007) status=200 x-read-model=redis-cache`. |
| 13: SMS rate limit (429) + 2% silent drop -> WhatsApp fallback | **PASS** | `./scripts/run-scenario.sh 13 --seed 42` | `Scenario 13 PASSED (seed=42): 30 SMS rate-limited cleanly (24 delivered, 6 silent drops -> 6 WhatsApp fallbacks, 0 duplicates).` |
| 14, 15, 17, 18 | **Not built** | — | Department signed webhooks, offline attendance, schema dual-versioning, and full merit-list rebuild are left for future iterations. |
| 16: Corrupt sheet enters queue -> DLQ + alert, no blocking | **PASS** | `./scripts/run-scenario.sh 16 --seed 42` | `Scenario 16 PASSED (seed=42): corrupt sheet moved to DLQ + operator alerted; 2 valid sheets behind it scored cleanly.` |

### Unit & Property Tests
Command: `npm test` at repo root — **20/20 passed**:
- `@parikshahub/shared` (2), `payments` (3), `allocation` (4), `admit-card` (3), `scan-ingest` (2), `scoring` (3, including exact shift-normalisation test), and [invariants.test.ts](../tests/invariants.test.ts) (`fast-check`, 3 property suites covering Invariants 1, 2, 3, and 4).

## 7. Known Limitations & Bugs
- **No public deployment URL / video / React frontend:** Built as backend services/workers/APIs and automated verification scripts locally; no React UI or public cloud deployment was created.
- **No S3-compatible object store (MinIO):** Sheet batches and card payloads are stored in Postgres (`ingest_chunks`, `admit_cards`) rather than an S3 bucket.
- **Lightweight auth:** Candidate isolation relies on the `x-applicant-id` header rather than signed JWTs.
- **Docker not executed on host:** `docker` CLI is absent on this Windows machine; `Dockerfile` and `docker-compose.yml` are provided for containerized runs (`redis:7`) but tested directly via Node processes.
- **Scale benchmarks:** Functional scenarios run with 10–60 records; 9 lakh capacity numbers in [operations.md](operations.md) are marked as estimates.

## 8. AI Usage
Code, SQL migrations, simulators, scenario assertions, property tests, and documentation were drafted with AI assistance. All 20 unit/property tests, all 12 live scenarios (`1, 2, 3, 4, 5, 7, 9, 10, 11, 12, 13, 16`), the scoring-shutdown read-model check, and the read-model load test were run against live PostgreSQL, Redis, and HTTP processes after final edits.
