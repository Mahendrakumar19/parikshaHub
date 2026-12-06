# Event and Stream Catalogue

ParikshaHub uses **Redis Streams** paired with a **PostgreSQL transactional outbox** (`outbox` table). Services and workers write domain state changes and outbox rows in the same PostgreSQL transaction; an outbox relay (`flushOutboxOnce`) polls unpublished rows (`FOR UPDATE SKIP LOCKED`) and calls `XADD` on the target Redis Stream.

## Envelope Fields (all streams)

| Field | Type | Description |
|---|---|---|
| `eventType` | `string` | Event name |
| `version` | `string (int)` | Schema version (`"1"` or `"2"`) |
| `payload` | `JSON string` | Event-specific body |
| `traceId` | `string` | Propagated `x-request-id` across HTTP -> Outbox -> Stream -> Logs |
| `attempt` | `string (int)` | Delivery attempt counter (`"0"` on initial publish) |

## Streams

### 1. `stream:payment-events`
- **Version:** v1
- **Producer:** `services/payments`
- **Events:** `PaymentInitiated`, `PaymentSucceeded`, `PaymentFailed`, `ObjectionFiled`, `RefundIssued`

### 2. `stream:allocation-events`
- **Version:** v1
- **Producer:** `services/allocation`, `workers/admit-card`
- **Events:** `AllocationCompleted`, `CentreCancelled`, `AdmitCardGenerated`, `AdmitCardReissued`

### 3. `stream:admit-card:priority` (High Priority)
- **Version:** v1
- **Producer:** `services/allocation` (`POST /admit-cards/:applicantId/reissue`, `POST /centres/:centreId/cancel`)
- **Consumer Group:** `admit-card-workers` (`workers/admit-card`)
- **Priority Rule:** Always drained ahead of `stream:admit-card:bulk`.
- **Retry / DLQ:** Max 3 retries with exponential backoff (`150ms * 2^attempt`); dead-letters to `dlq:stream:admit-card:priority`.
- **Events:** `AdmitCardReissue`: `{ jobId, applicantId, centreId, priority: true, reason? }`

### 4. `stream:admit-card:bulk`
- **Version:** v1
- **Producer:** `services/allocation` (`POST /admit-cards/generate` or `POST /allocations/run`)
- **Consumer Group:** `admit-card-workers` (`workers/admit-card`, horizontally scalable)
- **Retry / DLQ:** Max 3 retries with exponential backoff (`150ms * 2^attempt`); dead-letters to `dlq:stream:admit-card:bulk`.
- **Events:** `AdmitCardGenerate`: `{ jobId, applicantId, centreId, priority: false, simulateCrash? }`

### 5. `stream:scan-ingest`
- **Version:** v1
- **Producer:** `workers/scan-ingest` (`POST /ingest/finalise`)
- **Consumer Group:** `scan-ingest-workers`
- **Retry / DLQ:** Max 3 retries (`250ms * 2^attempt`); dead-letters to `dlq:stream:scan-ingest`.
- **Events:** `BatchIngested`: `{ uploadId, batchHash, sheetsCount, readableCount, manualReviewCount, objectRef }`

### 6. `stream:scoring`
- **Versions:** v1 and v2 supported side-by-side (`parseSheetScorePayload`)
- **Producer:** `workers/scan-ingest`, `workers/scoring`
- **Consumer Group:** `scoring-workers`
- **Retry / DLQ:** Max 2 retries (`100ms * 2^attempt`); dead-letters to `dlq:stream:scoring` and writes operator alert into `dlq_alerts` (`GET /alerts`).
- **Events:**
  - `SheetScoreRequested` (v1): `{ sheetId, applicantId, uploadId, corrupt? }`
  - `SheetScoreRequested` (v2): `{ sheet: { id, candidateId }, flags: { corrupt? } }`
  - `KeyRevised`: `{ keyVersion, reason?, simulateCrashAfter? }`
  - `RescoreCompleted`: `{ keyVersion, normVersion, updated, reason }`

### 7. `stream:notifications`
- **Version:** v1
- **Producer:** `workers/notifications` (`POST /notifications/dispatch`)
- **Consumer Group:** `notification-workers`
- **Retry / DLQ:** Max 5 retries (`200ms * 2^attempt`) for HTTP `429` vendor rate limits; dead-letters to `dlq:stream:notifications`.
- **Events:** `NotifyCandidate`: `{ applicantId, eventKey, message }`

### 8. `stream:department-webhooks`
- **Version:** v1
- **Producer:** `workers/scoring` (`POST /scoring/fix-normalisation`)
- **Consumer Group:** `scoring-workers`
- **Signing & Verification:** Every webhook POST includes `x-parikshahub-signature`, computed as `HMAC-SHA256(department.secret, rawJsonBody)`. Departments verify using constant-time `timingSafeEqual`. Failed deliveries (`503` / network error) stay `FAILED` in `department_deliveries` and are retried via `POST /departments/deliver-pending`.
- **Events:** `DepartmentNotify`: `{ deptId, revision }`
