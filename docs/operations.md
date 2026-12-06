# ParikshaHub Operations & Load Runbook

## 1. Measured Result Lookup Load Test

Executed via `npm run loadtest` ([load-results.ts](../tests/load-results.ts)) against the live `scoring` HTTP service (`:3006`) backed by PostgreSQL:

- **Endpoint:** `GET http://localhost:3006/results/:applicantId`
- **Concurrency:** `25` keep-alive connections
- **Duration:** `5.01s`
- **Total Requests:** `5,172`
- **Throughput:** `1,031.9 req/s`
- **HTTP 200 / Errors:** `5,172` OK / `0` errors
- **Latency (ms):** min `8.64`, p50 `21.62`, p95 `40.06`, p99 `52.05`, max `392.92`

> [!NOTE]
> The single-process Node + Postgres query handled ~1,032 req/s on a single developer machine with 0 errors. Read-heavy result day traffic should add Redis read-through caching (or CDN/read-replicas) after `publish_at` passes.

## 2. Release Day (Admit Cards) Runbook *(Estimates)*

- **Target volume (Estimate):** 9 lakh (900,000) candidates downloading admit cards over a peak 2-hour window (~125 downloads/s average, ~1,000–2,500 req/s burst at announcement).
- **Pre-generation:** Run `POST /allocations/run` and `POST /admit-cards/generate` ahead of release; scale `admit-card` workers (`docker compose up --scale admit-card=6`) to drain `stream:admit-card:bulk` before opening candidate downloads.
- **Reissues during live traffic:** `POST /admit-cards/:applicantId/reissue` writes to `stream:admit-card:priority`, which workers drain ahead of `stream:admit-card:bulk`, keeping reissue latency sub-second even during bulk backlogs.
- **Failure handling:** Inspect `dlq:stream:admit-card:bulk` and `dlq:stream:admit-card:priority` via `XLEN` / `LRANGE`, fix root cause, and replay or re-enqueue idempotently.

## 3. Result Day Runbook *(Estimates)*

1. **Before `publish_at`:** Set `POST /exam/publish` to the exact future ISO timestamp. Verify `GET /results/:applicantId` returns `403`.
2. **Scoring & Key Revisions:** Run `POST /answer-keys` and `POST /scoring/rescore`. Confirm `outbox` has `published_at IS NOT NULL` and `dlq:stream:scoring` is empty.
3. **At `publish_at`:** Cache published result payloads in Redis (or Postgres read replicas) and place an HTTP cache / rate limiter in front of `GET /results/:applicantId`.
   - **Estimated peak:** At 5% of 9 lakh candidates hitting within the first 60 seconds (~45,000 req/min = 750 req/s, bursts up to 5,000 req/s), 4–6 stateless `scoring` instances behind a reverse proxy + Redis cache comfortably absorb the spike.
4. **Incident Rollback:** If an answer key defect is discovered post-publish, push `publish_at` into the future via `POST /exam/publish` to immediately gate lookups (`403`), issue `POST /scoring/rescore` with `keyVersion + 1`, verify revision counts in `marks`, then re-open `publish_at`.
