# Event and Stream Catalogue

ParikshaHub uses **Redis Streams** paired with a **PostgreSQL transactional outbox** (`outbox` table). Services and workers write domain state changes and outbox rows in the same PostgreSQL transaction; an outbox relay (`flushOutboxOnce`) polls unpublished rows (`FOR UPDATE SKIP LOCKED`) and calls `XADD` on the target Redis Stream.

## Envelope Fields (all streams)

| Field | Type | Description |
|---|---|---|
| `eventType` | `string` | Event name + semantic meaning |
| `payload` | `JSON string` | Event-specific body (versioned implicitly per stream schema v1) |
| `traceId` | `string` | Propagated `x-request-id` across HTTP -> Outbox -> Stream -> Logs |
| `attempt` | `string (int)` | Delivery attempt counter (`"0"` on initial publish) |

## Streams

### 1. `stream:payment-events`
- **Version:** v1
- **Producer:** `services/payments` (via `outbox` relay)
- **Consumer:** Downstream audit/notification hooks (future consumer group)
- **Retry / DLQ:** N/A (terminal domain events stored in DB + outbox)
- **Events:**
  - `PaymentInitiated`: `{ applicantId: string, amount: number, gatewayTxnId: string }`
  - `PaymentSucceeded`: `{ applicantId: string, gatewayTxnId: string, callbackId: string, amount: number, status: "PAID" }`
  - `PaymentFailed`: `{ applicantId: string, gatewayTxnId: string, callbackId: string, amount: number, status: "FAILED" }`
  - `RefundIssued`: `{ objectionId: string, applicantId: string, amount: number }`

### 2. `stream:allocation-events`
- **Version:** v1
- **Producer:** `services/allocation`, `workers/admit-card` (via `outbox` relay)
- **Consumer:** Audit / reporting
- **Events:**
  - `AllocationCompleted`: `{ runId: string, count: number }`
  - `AdmitCardGenerated`: `{ applicantId: string, centreId: string | null, cardVersion: number, qrToken: string, worker: string }`
  - `AdmitCardReissued`: `{ applicantId: string, centreId: string | null, cardVersion: number, qrToken: string, worker: string }`

### 3. `stream:admit-card:priority` (High Priority)
- **Version:** v1
- **Producer:** `services/allocation` (`POST /admit-cards/:applicantId/reissue`)
- **Consumer Group:** `admit-card-workers` (`workers/admit-card`)
- **Priority Rule:** Consumed ahead of `stream:admit-card:bulk` in `runStreamConsumer` polling loop.
- **Retry / DLQ:** Max 3 retries with exponential backoff (`150ms * 2^attempt`); dead-letters to `dlq:stream:admit-card:priority`.
- **Events:**
  - `AdmitCardReissue`: `{ jobId: string, applicantId: string, centreId: string | null, priority: true }`

### 4. `stream:admit-card:bulk`
- **Version:** v1
- **Producer:** `services/allocation` (`POST /admit-cards/generate` or `POST /allocations/run`)
- **Consumer Group:** `admit-card-workers` (`workers/admit-card`, horizontally scalable)
- **Retry / DLQ:** Max 3 retries with exponential backoff (`150ms * 2^attempt`); dead-letters to `dlq:stream:admit-card:bulk`.
- **Events:**
  - `AdmitCardGenerate`: `{ jobId: string, applicantId: string, centreId: string | null, priority: false, simulateCrash?: boolean }`

### 5. `stream:scan-ingest`
- **Version:** v1
- **Producer:** `workers/scan-ingest` (`POST /ingest/finalise`)
- **Consumer Group:** `scan-ingest-workers` (`workers/scan-ingest`)
- **Retry / DLQ:** Max 3 retries with exponential backoff (`250ms * 2^attempt`); dead-letters to `dlq:stream:scan-ingest`.
- **Events:**
  - `BatchIngested`: `{ uploadId: string, batchHash: string, sheetsCount: number }`

### 6. `stream:scoring`
- **Version:** v1
- **Producer:** `workers/scan-ingest` (`BatchIngested` sheet fan-out), `workers/scoring` (`POST /scoring/rescore`, `RescoreCompleted`)
- **Consumer Group:** `scoring-workers` (`workers/scoring`)
- **Retry / DLQ:** Max 3 retries with exponential backoff (`150ms * 2^attempt`); dead-letters to `dlq:stream:scoring`.
- **Events:**
  - `SheetScoreRequested`: `{ sheetId: string, applicantId: string, uploadId: string }`
  - `KeyRevised`: `{ keyVersion: number }`
  - `RescoreCompleted`: `{ keyVersion: number, normVersion: number, updated: number }`
