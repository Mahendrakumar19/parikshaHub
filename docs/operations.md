# ParikshaHub Operations & Load Runbook

## 1. Measured Result Lookup Load Tests

Executed via `npm run loadtest` ([load-results.ts](../tests/load-results.ts)) against `services/results` (`:3007`, Redis-cached read model) on a single developer machine (Windows, Node.js 22, PostgreSQL 18, Redis 3.0.504):

- **Latest run (all 12 backend/simulator processes running concurrently on host):**
  - **Endpoint:** `GET http://localhost:3007/results/:applicantId`
  - **Concurrency:** `25` keep-alive connections | **Duration:** `5.03s`
  - **Total Requests:** `3,802` | **Throughput:** `755.7 req/s` | **Errors:** `0` (`3,802` HTTP `200`)
  - **Latency (ms):** min `7.26`, p50 `32.13`, p95 `40.84`, p99 `46.18`, max `53.57`
- **Earlier isolated read-model run (10 processes):**
  - **Total Requests:** `7,355` | **Throughput:** `1,465.4 req/s` | **Errors:** `0` | **p95:** `21.88ms` | **max:** `30.67ms`
- **Baseline direct scoring DB query (`:3006`, earlier run):**
  - **Total Requests:** `5,172` | **Throughput:** `1,031.9 req/s` | **Errors:** `0` | **p95:** `40.06ms` | **max:** `392.92ms`

> [!NOTE]
> The Redis-backed read model (`:3007`) kept max tail latency bounded at `30.67–53.57ms` with `0` errors and survived killing `scoring` (`:3006`).

### Measured 9-Lakh Seat Allocation Benchmark (`npm run bench:9lakh`)
Executed via [bench-9lakh.ts](../tests/bench-9lakh.ts) (`allocate()` pre-indexed by district):
- **Dataset:** `900,000` applicants, `450` centres, `30` districts (`891,940` allocated, `8,060` unallocated)
- **Allocation Runtime:** `2,801 ms` (`665 ms` fixture generation) | **Peak RSS:** `308 MB` | **Overfills:** `0`

## 2. Scaling & Bottlenecks *(Estimates for 9 Lakh Scale)*

### What Scales
- **Stateless HTTP APIs (`results`, `payments`, `allocation`):** Scale horizontally behind Nginx/ALB.
- **Stream Workers (`admit-card`, `scoring`, `notifications`):** Scale via consumer groups (`docker compose up --scale admit-card=6`).
- **Read Path:** Redis cache (`result:<applicantId>`, `exam:publish_at`) + Postgres read replicas absorb result-day spikes even if `scoring` is offline.

### What Breaks First (Estimates)
1. **Single-node PostgreSQL connections & disk IOPS** during concurrent 9 lakh admit-card writes or uncached lookups -> mitigate with PgBouncer, batch inserts, and Redis read-through caching.
2. **SMS Vendor 100 msg/s ceiling:** 9 lakh SMS @ 100/s takes **~2.5 hours**. Meeting a 30-minute SLA (`500 msg/s`) requires sharding across multiple SMS providers or prioritizing WhatsApp.
3. **Chunked scan uploads from 30 hubs:** Store raw batch blobs in S3/MinIO (`S3_ENDPOINT` via `objectStore.ts`) rather than Postgres WAL/BYTEA in production.

## 3. Admit Card Release Day Runbook *(Estimates)*
- **Expected traffic:** ~9 lakh downloads over 48 hours (peak ~1,500–2,500 req/s in first 15 minutes).
- **Queue drain:** Enqueue bulk allocation -> `stream:admit-card:bulk` ahead of opening downloads; at ~300 cards/s across 6 `admit-card` workers, 9 lakh cards generate in ~50 minutes. `stream:admit-card:priority` drains ahead of bulk for photo updates and centre cancellations.
- **Monitoring & Alerts:** Alert on `dlq_alerts` rows > 0, `XLEN dlq:stream:* > 0`, Postgres pool saturation > 80%, and `outbox` lag (`COUNT(*) WHERE published_at IS NULL > 1000`).

## 4. Result Day Runbook *(Estimates)*
- **Expected traffic:** 20 lakh lookups in first hour (~555 req/s average, ~3,000–5,000 req/s burst at `publish_at`).
- **Pre-publish checklist:**
  1. Confirm `GET /scoring/readiness` reports `pendingManualReview === 0` and `unscoredSheets === 0`.
  2. Confirm `dlq_alerts` has 0 unresolved corrupt sheets and `ABSENT_CONFLICT` sheets are excluded.
  3. Set `POST /exam/publish` to the exact announced minute and scale `results` (`:3007`) to 4–6 instances.
- **How marks & money stay correct:** Fee/refund uniqueness is DB-enforced; marks revisions are append-only (`UNIQUE (sheet_id, revision)`); if a shift normalisation defect is discovered post-publish, gate lookups via `POST /exam/publish` (future timestamp), run `POST /scoring/fix-normalisation`, notify departments via signed `department_deliveries` (`POST /departments/deliver-pending`), and re-open `publish_at`.
- **Notification drain:** Dispatch `stream:notifications` in waves, respect `429` backoff, and run `POST /notifications/reconcile` to shift silently dropped SMS to WhatsApp.

## 5. Rough Monthly Cloud Cost *(Estimate, single region)*
- Managed PostgreSQL (4 vCPU, 16 GB RAM, 200 GB SSD + 1 read replica): ~\$280/mo
- Managed Redis (2–4 GB cluster for Streams + result cache): ~\$90/mo
- App/Worker containers (4–8 vCPU total autoscaling): ~\$180/mo
- S3-compatible Object Storage (9 lakh scans + 9 lakh PDFs ~500 GB + egress): ~\$40/mo
- Load balancer + logs/metrics: ~\$50/mo
- **Estimated Total:** **~\$640/month** (excluding external SMS/WhatsApp per-message vendor fees).
