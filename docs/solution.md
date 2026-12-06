# ParikshaHub: Solution Document

## 1. Requirements Derived
ParikshaHub runs the Saptagiri State Recruitment Board exam lifecycle end-to-end: fee payments and answer-key objections, deterministic seat allocation and centre cancellation handling, priority/bulk admit card generation with QR verification, resumable deduplicated OMR scan ingestion with manual review fallback, offline attendance reconciliation, shift-normalised versioned scoring, clock-gated result read-model lookups, deterministic merit-list rebuilding, rate-limited SMS/WhatsApp notifications, and HMAC-signed department webhooks.

### Core Invariants Enforced
1. **No double fee charge & idempotent refunds:** `payments.applicant_id` (`UNIQUE`), `payments.gateway_txn_id` (`UNIQUE`), `payment_callbacks.callback_id` (`PRIMARY KEY`), `objections.objection_id` (`PRIMARY KEY`), and `refunds.objection_id` (`UNIQUE`) enforced in PostgreSQL. Terminal payment states (`PAID`, `FAILED`) never flip on late/out-of-order callbacks.
2. **No centre overfilled & deterministic allocation:** Allocation orders applicants by `(applicationTime, id)` and centres by `id`. PostgreSQL verifies `COUNT(allocations) <= centres.seats` inside the allocation transaction (`allocations.applicant_id` is `PRIMARY KEY`). Ground-floor accessibility is strictly honored or flagged (`null`).
3. **Minimal-disturbance centre cancellation & QR revocation:** Cancelling a centre (`POST /centres/:centreId/cancel`) moves only displaced candidates without disturbing unaffected candidates, records old QR tokens in `revoked_qr_tokens` (`410 Gone` on check), enqueues priority reissues, and notifies once per channel.
4. **Resumable & priority admit cards:** Bulk generation (`stream:admit-card:bulk`) and priority reissues (`stream:admit-card:priority`) run as scalable worker processes. Already-generated cards are skipped idempotently (`admit_cards.applicant_id` PK). Status queries use `REPEATABLE READ` snapshots so concurrent status polling during bulk runs never observes split-commit states.
5. **Resumable, deduplicated scan ingest & object storage:** Chunks persist in `ingest_chunks (upload_id, chunk_index)`. Finalisation enforces `ingest_batches.batch_hash` (`UNIQUE`), writes batch blobs and admit card artifacts via [objectStore.ts](../packages/shared/src/objectStore.ts) (S3/MinIO or local `.object-store`), and routes unreadable sheets to `manual_review_sheets` without stalling readable scoring.
6. **Versioned scoring, shift normalisation & provenance:** `marks` enforces `UNIQUE (sheet_id, revision)` and stores `sheet_id`, `key_version`, `normalisation_version`, `wrong_count`, and `reason`. Shift normalisation follows `(raw - shiftMean) / shiftSd * overallSd + overallMean` rounded to 2 decimal places.
7. **Publish-time clock gate & scoring-independent read model:** `POST /exam/publish` refuses (`409`) while `manual_review_sheets` has `PENDING` items. `results` (`:3007`) serves from Redis (`result:<applicantId>`) and PostgreSQL `published_results`, respecting `publish_at` and `POST /admin/clock`, and continues serving `200 OK` when `scoring` (`:3006`) is stopped.
8. **Offline attendance & merit determinism:** `ABSENT` attendance (`POST /attendance`) flags conflicting sheets (`ABSENT_CONFLICT`), prevents scoring, and withdraws any previously published result. Merit list (`POST /merit/rebuild`) is deterministically rebuildable from history sorted by `normalised DESC`, `wrong_count ASC`, `dob ASC`, `applicant_id ASC`.
9. **No duplicate notifications per channel, signed webhooks & DLQ isolation:** `notifications` enforces `UNIQUE (applicant_id, channel, event_key)`. Department webhooks are signed with `HMAC-SHA256` over the exact serialized payload and retried in `department_deliveries` until recovered. Corrupt sheet images route to `dlq:stream:scoring` + `dlq_alerts`.
10. **Candidate data isolation & crash-safe outbox:** HS256 JWT auth (`POST /auth/login`, `Authorization: Bearer`) and `x-applicant-id` checks return `403` on cross-candidate access and `401` on tampered/expired tokens. Every state change writes domain rows and an `outbox` row inside one PostgreSQL transaction.

## 2. Conflicts & Open Questions Resolved
1. **Gateway callback vs status query disagreement / late callbacks (Finance):**
   *Decision:* Callback IDs are deduplicated by `payment_callbacks.callback_id` PK; once a payment reaches `PAID` or `FAILED`, late conflicting callbacks are recorded for audit without overriding the terminal state.
2. **Centre cancels 3 days before exam vs deterministic full re-run (Controller):**
   *Decision:* `POST /centres/:centreId/cancel` re-allocates *only* candidates assigned to the cancelled centre into remaining seats (honoring district prefs + ground floor), leaving everyone else untouched.
3. **Unreadable sheets vs "publish only when every sheet is scored" (Scanning vs Chairman):**
   *Decision:* Machine-readable sheets score immediately without waiting; unreadable sheets queue in `manual_review_sheets` and `POST /exam/publish` blocks (`409 Conflict`) until operators resolve them (`POST /review-queue/:sheetId/resolve`). Corrupt payloads route to `dlq:stream:scoring` + `dlq_alerts`.
4. **SMS 100/s + 2% silent drop vs WhatsApp cost & late receipts (IT cell):**
   *Decision:* Send first via SMS with 429 backoff; reconcile delivery status (`POST /notifications/reconcile`) and fall back to WhatsApp only for `UNDELIVERED` SMS, deduplicating per channel via `UNIQUE (applicant_id, channel, event_key)`.
5. **Department endpoint down for a day (Recruiting departments):**
   *Decision:* Store signed payloads in `department_deliveries` and deliver via `stream:department-webhooks` + `POST /departments/deliver-pending`, so recovered departments receive the exact missed revision with valid `HMAC-SHA256` signatures.
6. **Event shape evolution (Architecture):**
   *Decision:* [streams.ts](../packages/shared/src/streams.ts) carries an explicit `version` envelope field, and [process.ts](../workers/scoring/src/process.ts) (`parseSheetScorePayload`) handles both v1 flat payloads and v2 nested payloads side by side.
7. **Redis 3.0.504 on Windows host vs Redis 7 in Docker Compose & missing Docker CLI:**
   *Decision:* `streams.ts` auto-detects `redis_version >= 5` to use native Redis Streams in Docker (`redis:7`) and falls back to atomic `LPUSH`/`RPOPLPUSH` queues on Redis 3.x. Because `docker` is not installed on this Windows host, the full 10-service/worker/simulator stack was executed and verified directly as Node processes against PostgreSQL 18 and Redis 3.0.504.

## 3. Architecture Diagram

```mermaid
flowchart LR
  WEB["React + Vite UI (:5173)"] --> PAY["Payments (:3001)"]
  WEB --> ALLOC["Allocation (:3002)"]
  WEB --> RES["Results Read Model (:3007)"]
  WEB --> SCORE["Scoring & Admin (:3006)"]
  WEB --> DEPT["Department Sim (:3010)"]

  GW["Payment Gateway Sim (:3003)"] -->|callbacks| PAY
  HUB["Scanning Hub Sim (:3004)"] -->|chunked upload| ING["Scan Ingest (:3005)"]

  PAY --> PG[("PostgreSQL (State + Outbox + Read Model)")]
  ALLOC --> PG
  ING --> PG
  SCORE --> PG
  NOTIF["Notification Worker (:3009)"] --> PG

  ING -->|blobs| OBJ[("Object Store (S3/MinIO or Local)")]
  ADMIT["Admit Card Workers"] -->|cards| OBJ

  PG -->|Outbox Relay| REDIS[("Redis Streams + Cache + DLQ")]
  REDIS -->|priority then bulk| ADMIT
  REDIS --> ING
  REDIS --> SCORE
  REDIS --> NOTIF
  REDIS -->|cache| RES
  ADMIT --> PG
  NOTIF --> VEND["SMS / WhatsApp Sim (:3008)"]
  SCORE -->|HMAC webhooks| DEPT
```

## 4. Service & Worker Boundaries
- **payments (`services/payments`, :3001):** Payments, callbacks, objections, and idempotent refunds.
- **allocation (`services/allocation`, :3002):** Centres, deterministic allocation, centre cancellation, admit card dispatch/progress, QR verification.
- **admit-card (`workers/admit-card`):** Scalable stream consumer (`admit-card-workers`) prioritizing `stream:admit-card:priority` ahead of `stream:admit-card:bulk`.
- **scan-ingest (`workers/scan-ingest`, :3005):** Resumable chunked uploads, SHA-256 batch deduplication, manual review routing, scoring fan-out.
- **scoring (`workers/scoring`, :3006):** Sheet scoring (v1 & v2), manual review resolution, offline attendance conflict checks, crash-safe rescoring, shift normalisation, merit-list rebuild, signed department webhooks, DLQ alerts, clock control.
- **results (`services/results`, :3007):** Standalone read-model API serving Redis-cached and `published_results` lookups even when `scoring` is stopped.
- **notifications (`workers/notifications`, :3009):** Rate-limited SMS dispatch with 429 back-pressure and WhatsApp reconciliation fallback.
- **web (`apps/web`, :5173):** Plain React + Vite UI with Candidate, Admin, Helpdesk, and Department views.
- **Simulators (`:3003`, `:3004`, `:3008`, `:3010`):** Payment gateway, scanning hub, SMS/WhatsApp vendors, and department webhook receiver.

## 5. Decision Records
- **PostgreSQL + raw SQL migrations over Prisma/Drizzle:** Keeps `UNIQUE`/`CHECK` invariants, `REPEATABLE READ` status reads, `FOR UPDATE SKIP LOCKED` outbox polling, and atomic transactions explicit.
- **Redis Streams + Outbox over RabbitMQ:** Redis already backs result caching; Streams provide consumer groups, explicit `XACK`, and dual-stream priority polling in one dependency.
- **Materialized read model (`published_results` + Redis) in `services/results`:** Isolates peak result-day read traffic from heavy scoring writes and survives scoring downtime.
- **S3-compatible object store adapter with local fallback:** Uses `@aws-sdk/client-s3` when `S3_ENDPOINT` (MinIO) is configured and `.object-store/` locally when running without Docker.

## 6. Scenario Verification Table

Executed end-to-end against the live stack (PostgreSQL 18, Redis 3.0.504, all 10 backend processes including 2 `admit-card` instances, and all 4 simulators) via `./scripts/run-scenario.sh all --seed 42`:

| Scenario | Status | Command | Observed Output Summary |
|---|---|---|---|
| 1: Duplicate/late/out-of-order payment callbacks + refund | **PASS** | `./scripts/run-scenario.sh 1 --seed 42` | `Scenario 1 PASSED (seed=42): DB verified 1 payment/applicant, terminal state preserved, 1 refund/objection, 1 notification/channel.` |
| 2: Deterministic allocation, no overfill, accessibility, isolation | **PASS** (60 applicants functional dataset) | `./scripts/run-scenario.sh 2 --seed 42` | `Scenario 2 PASSED (seed=42): 60 applicants allocated deterministically, 0 overfills, 0 ground-floor violations, cross-candidate access blocked.` |
| 3: Centre cancellation, minimal move, QR revocation, reissue | **PASS** | `./scripts/run-scenario.sh 3 --seed 42` | `Scenario 3 PASSED (seed=42): C1 cancelled, 5 displaced candidates moved & reissued v2 cards, old QRs revoked (410), unaffected candidates untouched.` |
| 4: Resumable bulk admit cards across crash + QR check | **PASS** | `./scripts/run-scenario.sh 4 --seed 42` | `Scenario 4 PASSED (seed=42): 20 admit cards generated across simulated crash+retry, idempotent re-run preserved v1, QR verified.` |
| 5: Priority single card regeneration | **PASS** | `./scripts/run-scenario.sh 5 --seed 42` | `Scenario 5 PASSED (seed=42): Priority reissue bumped P5-003 to v2 while 14 other cards stayed v1.` |
| 6: Concurrent admit card status checks during bulk run | **PASS** | `./scripts/run-scenario.sh 6 --seed 42` | `Scenario 6 PASSED (seed=42): 25 concurrent status checks succeeded during bulk run; all 40 cards finished.` |
| 7: Interrupted chunked upload resume + duplicate batch | **PASS** | `./scripts/run-scenario.sh 7 --seed 42` | `Scenario 7 PASSED (seed=42): interrupted upload resumed & accepted once, duplicate batch rejected, 3 sheets scored.` |
| 8: Unreadable sheets -> manual review queue & publish gate | **PASS** | `./scripts/run-scenario.sh 8 --seed 42` | `Scenario 8 PASSED (seed=42): readable sheets scored immediately, publish blocked (409) until 2 review sheets resolved, then all 4 scored & published.` |
| 9: Objections & upheld refunds exactly once | **PASS** (30 objections functional dataset) | `./scripts/run-scenario.sh 9 --seed 42` | `Scenario 9 PASSED (seed=42): 30 objections processed, 12 upheld refunded exactly once.` |
| 10: Revised key re-scoring, normalisation, reason, publish gate | **PASS** | `./scripts/run-scenario.sh 10 --seed 42` | `Scenario 10 PASSED (seed=42): pre-publish blocked (403), revised key created revision 2 with reason & normalisation, rev 1 preserved.` |
| 11: Scoring worker crash halfway through rescore | **PASS** | `./scripts/run-scenario.sh 11 --seed 42` | `Scenario 11 PASSED (seed=42): scoring crashed after 4 sheets, resumed & finished all 10 rev-2 marks with zero duplicates.` |
| 12: Exact publish minute + read model survives scoring down | **PASS** | `./scripts/run-scenario.sh 12 --seed 42` + scoring killed | `Scenario 12 PASSED (seed=42): clock-gated publish flipped 403 -> 200 at exact minute, served via independent Redis read model.` Verified `Scoring (:3006) down=True; Read model (:3007) status=200 x-read-model=redis-cache`. |
| 13: SMS rate limit (429) + silent drop -> WhatsApp fallback | **PASS** | `./scripts/run-scenario.sh 13 --seed 42` | `Scenario 13 PASSED (seed=42): 30 SMS rate-limited cleanly (24 delivered, 6 silent drops -> 6 WhatsApp fallbacks, 0 duplicates).` |
| 14: Corrected normalisation revision + offline department catch-up | **PASS** | `./scripts/run-scenario.sh 14 --seed 42` | `Scenario 14 PASSED (seed=42): shift-1 corrected (rev 2), DEPT-A verified immediately, offline DEPT-B caught up on recovery.` |
| 15: Late offline attendance (`ABSENT` conflict flagged, not scored) | **PASS** | `./scripts/run-scenario.sh 15 --seed 42` | `Scenario 15 PASSED (seed=42): late ABSENT attendance flagged ABS1 & withdrew result, blocked scoring ABS2, kept PRES published.` |
| 16: Corrupt sheet enters queue -> DLQ + alert, no blocking | **PASS** | `./scripts/run-scenario.sh 16 --seed 42` | `Scenario 16 PASSED (seed=42): corrupt sheet moved to DLQ + operator alerted; 2 valid sheets behind it scored cleanly.` |
| 17: Event schema v1 and v2 side by side | **PASS** | `./scripts/run-scenario.sh 17 --seed 42` | `Scenario 17 PASSED (seed=42): v1 and v2 SheetScoreRequested event shapes processed side-by-side.` |
| 18: Merit list deleted & rebuilt identically from history | **PASS** | `./scripts/run-scenario.sh 18 --seed 42` | `Scenario 18 PASSED (seed=42): merit list deleted, rebuilt from history identically with exact tie-breakers.` |

### Unit, Property, Scale & Frontend Verification
- `npm test` at repo root — **23/23 passed** (`@parikshahub/shared`: 4 including HS256 JWT & objectStore roundtrip, `payments`: 3, `allocation`: 4, `admit-card`: 3, `scan-ingest`: 2, `scoring`: 4, `tests/invariants.test.ts`: 3 `fast-check` property suites covering Invariants 1, 2, 3, and 4).
- `npm run bench:9lakh` — **900,000 applicants across 450 centres & 30 districts** allocated in **2,801 ms** (`308 MB` RSS, `891,940` allocated, `8,060` unallocated, 0 centre overfills).
- `npm --workspace=web run build` — Vite production bundle built cleanly (`dist/index.html`, `dist/assets/*.js`).

## 7. Known Limitations & Bugs
- **Docker Compose not executed on host:** `docker` is absent on this Windows machine, so `docker compose up --build` (including `minio` and `redis:7`) has not been container-tested here.
- **No public deployment URL / video link:** Running locally only; no cloud deployment was provisioned.
- **Auth scope:** Candidate isolation enforces HS256 JWTs (`POST /auth/login`) and `x-applicant-id` fallback; admin/operator mutating routes are unauthenticated by default so scripted scenario runs stay ergonomic without tokens.
- **Scale benchmarks:** The 9-lakh allocation benchmark measures the core in-process allocator (`2.8s`); full 9-lakh Postgres bulk insert + PDF/SMS end-to-end throughput in [operations.md](operations.md) remains estimated.

## 8. AI Usage
Code, SQL migrations, simulators, scenario assertions, property tests, React UI, and documentation were drafted with AI assistance. All 21 unit/property tests, the Vite build, all 18 live end-to-end scenarios, the scoring-shutdown read-model test, and the load test were run directly against PostgreSQL, Redis, and live HTTP processes after the final code changes.
