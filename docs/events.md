# Event and Stream Catalogue

ParikshaHub uses **Redis Streams** paired with a **PostgreSQL transactional outbox** (`outbox` table). Services and workers write domain state changes and outbox rows in the same PostgreSQL transaction; an outbox relay (`flushOutboxOnce`) polls unpublished rows (`FOR UPDATE SKIP LOCKED`) and calls `XADD` on the target Redis Stream.

## Envelope Fields (all streams)

| Field | Type | Description |
|---|---|---|
| `eventType` | `string` | Event name + semantic meaning |
| `payload` | `JSON string` | Event-specific body (v1) |
| `traceId` | `string` | Propagated `x-request-id` across HTTP -> Outbox -> Stream -> Logs |
| `attempt` | `string (int)` | Delivery attempt counter (`"0"` on initial publish) |

## Streams

### 1. `stream:payment-events`
- **Version:** v1
- **Producer:** `services/payments` (via `outbox` relay)
- **Consumer:** Downstream audit/reporting
- **Events:**
  - `PaymentInitiated`: `{ applicantId, amount, gatewayTxnId }`
  - `PaymentSucceeded`: `{ applicantId, gatewayTxnId, callbackId, amount, status: "PAID" }`
  - `PaymentFailed`: `{ applicantId, gatewayTxnId, callbackId, amount, status: "FAILED" }`
  - `ObjectionFiled`: `{ objectionId, applicantId, questionId, feeAmount }`
  - `RefundIssued`: `{ objectionId, applicantId, amount }`

### 2. `stream:allocation-events`
- **Version:** v1
- **Producer:** `services/allocation`, `workers/admit-card`
- **Events:**
  - `AllocationCompleted`: `{ runId, count }`
  - `CentreCancelled`: `{ centreId, movedCount, runId }`
  - `AdmitCardGenerated`: `{ applicantId, centreId, cardVersion, qrToken, worker }`
  - `AdmitCardReissued`: `{ applicantId, centreId, cardVersion, qrToken, worker }`

### 3. `stream:admit-card:priority` (High Priority)
- **Version:** v1
- **Producer:** `services/allocation` (`POST /admit-cards/:applicantId/reissue`, `POST /centres/:centreId/cancel`)
- **Consumer Group:** `admit-card-workers` (`workers/admit-card`)
- **Priority Rule:** Always drained ahead of `stream:admit-card:bulk`.
- **Retry / DLQ:** Max 3 retries with exponential backoff (`150ms * 2^attempt`); dead-letters to `dlq:stream:admit-card:priority`.
- **Events:**
  - `AdmitCardReissue`: `{ jobId, applicantId, centreId, priority: true, reason? }`

### 4. `stream:admit-card:bulk`
- **Version:** v1
- **Producer:** `services/allocation` (`POST /admit-cards/generate` or `POST /allocations/run`)
- **Consumer Group:** `admit-card-workers` (`workers/admit-card`, horizontally scalable)
- **Retry / DLQ:** Max 3 retries with exponential backoff (`150ms * 2^attempt`); dead-letters to `dlq:stream:admit-card:bulk`.
- **Events:**
  - `AdmitCardGenerate`: `{ jobId, applicantId, centreId, priority: false, simulateCrash? }`

### 5. `stream:scan-ingest`
- **Version:** v1
- **Producer:** `workers/scan-ingest` (`POST /ingest/finalise`)
- **Consumer Group:** `scan-ingest-workers` (`workers/scan-ingest`)
- **Retry / DLQ:** Max 3 retries with backoff (`250ms * 2^attempt`); dead-letters to `dlq:stream:scan-ingest`.
- **Events:**
  - `BatchIngested`: `{ uploadId, batchHash, sheetsCount }`

### 6. `stream:scoring`
- **Version:** v1
- **Producer:** `workers/scan-ingest`, `workers/scoring`
- **Consumer Group:** `scoring-workers` (`workers/scoring`)
- **Retry / DLQ:** Max 2 retries with backoff (`100ms * 2^attempt`); dead-letters to `dlq:stream:scoring` AND inserts an operator alert into `dlq_alerts` (`GET /alerts`).
- **Events:**
  - `SheetScoreRequested`: `{ sheetId, applicantId, uploadId, corrupt? }`
  - `KeyRevised`: `{ keyVersion, reason?, simulateCrashAfter? }`
  - `RescoreCompleted`: `{ keyVersion, normVersion, updated, reason }`

### 7. `stream:notifications`
- **Version:** v1
- **Producer:** `workers/notifications` (`POST /notifications/dispatch`)
- **Consumer Group:** `notification-workers` (`workers/notifications`)
- **Retry / DLQ:** Max 5 retries with exponential backoff (`200ms * 2^attempt`) for HTTP `429` vendor rate-limit back-pressure; dead-letters to `dlq:stream:notifications`.
- **Events:**
  - `NotifyCandidate`: `{ applicantId, eventKey, message }`
