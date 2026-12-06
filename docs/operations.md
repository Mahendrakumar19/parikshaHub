# ParikshaHub Operations & Load Runbook

## 1. Measured Result Lookup Load Tests

Executed via `npm run loadtest` ([load-results.ts](../tests/load-results.ts)) on a single developer machine (Windows, local Node.js 22, PostgreSQL 18, Redis 3.0.504):

### Standalone Read Model (`services/results` on `:3007`, Redis cache hit)
- **Endpoint:** `GET http://localhost:3007/results/:applicantId`
- **Concurrency:** `25` keep-alive connections | **Duration:** `5.02s`
- **Total Requests:** `7,355` | **Throughput:** `1,465.4 req/s` | **Errors:** `0` (`7,355` HTTP `200`)
- **Latency (ms):** min `3.26`, p50 `16.46`, p95 `21.88`, p99 `23.96`, max `30.67`

### Direct Scoring Service (`workers/scoring` on `:3006`, PostgreSQL query, earlier run)
- **Concurrency:** `25` | **Duration:** `5.01s`
- **Total Requests:** `5,172` | **Throughput:** `1,031.9 req/s` | **Errors:** `0`
- **Latency (ms):** min `8.64`, p50 `21.62`, p95 `40.06`, p99 `52.05`, max `392.92`

> [!NOTE]
> Moving lookups to the Redis-backed `services/results` read model lifted single-instance throughput by **42%** (`1,031.9` -> `1,465.4 req/s`) and cut tail latency `max` from `392.92ms` to `30.67ms`.

## 2. Scaling & Bottlenecks *(Estimates for 9 Lakh Scale)*

### What Scales
- **Stateless HTTP APIs (`results`, `payments`, `allocation`):** Scale horizontally behind a load balancer / Nginx.
- **Stream Workers (`admit-card`, `scoring`, `notifications`):** Scale via consumer groups (`docker compose up --scale admit-card=6`).
- **Read Path:** Redis cache (`result:<applicantId>`, `exam:publish_at`) + Postgres read replicas absorb result-day spikes even if `scoring` is offline.

### What Breaks First (Estimates)
1. **Single-node PostgreSQL connections & disk IOPS** during concurrent 9 lakh admit-card writes or 20 lakh/hr uncached lookups -> mitigate with PgBouncer, batch inserts, and Redis read-through caching.
2. **SMS Vendor 100 msg/s ceiling:** 9 lakh SMS @ 100/s takes **~2.5 hours** (`900,000 / 100 = 9,000s`). Hitting the 30-minute SLA (`500 msg/s`) requires pre-sharding across multiple SMS vendor accounts or sending urgent/failed deliveries over WhatsApp.
3. **Chunked scan uploads from 30 hubs:** Storing raw PNG/TIFF scans in Postgres BYTEA bloats WAL; production must stream chunks to S3/MinIO object storage and store only object keys in Postgres.

## 3. Admit Card Release Day Runbook *(Estimates)*
- **Expected traffic:** ~9 lakh downloads over 48 hours (peak ~1,500–2,500 req/s in first 15 minutes).
- **Queue drain:** Enqueue bulk allocation -> `stream:admit-card:bulk` ahead of opening downloads; at ~300 cards/s across 6 `admit-card` workers, 9 lakh cards generate in ~50 minutes. Keep `stream:admit-card:priority` active so photo reissues and centre cancellations complete in <2s.
- **Monitoring & Alerts:** Alert on `XLEN dlq:stream:admit-card:* > 0`, Postgres connection pool > 80%, and `outbox` lag (`COUNT(*) WHERE published_at IS NULL > 1000`).

## 4. Result Day Runbook *(Estimates)*
- **Expected traffic:** 20 lakh lookups in first hour (~555 req/s average, ~3,000–5,000 req/s burst at `publish_at`).
- **Pre-publish checklist:**
  1. Confirm `dlq_alerts` has 0 unresolved corrupt sheets and every shift's `marks` count matches `sheets` count.
  2. Warm `result:<applicantId>` in Redis (`syncReadModel`) and set `POST /exam/publish` to the announced minute.
  3. Scale `results` (`:3007`) to 4–6 instances behind reverse proxy.
- **How marks & money stay correct:** All fee/refund writes use Postgres `UNIQUE` constraints + transactions; marks revisions are append-only (`UNIQUE (sheet_id, revision)`); if a key defect is found post-publish, move `publish_at` to the future (`403`), run `POST /scoring/rescore` (`keyVersion + 1`), verify `marks` counts, and re-open `publish_at`.
- **Notification drain:** Dispatch `stream:notifications` in waves, respect `429` backoff, and run `POST /notifications/reconcile` after T+15 min to shift silently dropped SMS to WhatsApp.

## 5. Rough Monthly Cloud Cost *(Estimate, single region)*
- Managed PostgreSQL (4 vCPU, 16 GB RAM, 200 GB SSD + 1 read replica): ~\$280/mo
- Managed Redis (2–4 GB cluster for Streams + result cache): ~\$90/mo
- App/Worker containers (4–8 vCPU total autoscaling): ~\$180/mo
- S3-compatible Object Storage (9 lakh scans + 9 lakh PDFs ~500 GB + egress): ~\$40/mo
- Load balancer + logs/metrics: ~\$50/mo
- **Estimated Total:** **~\$640/month** (excluding external SMS/WhatsApp per-message vendor fees).
