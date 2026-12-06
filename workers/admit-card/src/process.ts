import os from "node:os";
import { createHash, randomUUID } from "node:crypto";
import {
  createRedisClient,
  enqueueOutbox,
  log,
  putObject,
  runMigrations,
  runStreamConsumer,
  startOutboxRelay,
  STREAMS,
  withTransaction,
  type StreamEnvelope,
} from "@parikshahub/shared";

const WORKER_ID = `${os.hostname()}-${process.pid}-${randomUUID().slice(0, 6)}`;
const GROUP = "admit-card-workers";

function makeQrToken(applicantId: string, centreId: string | null, version: number): string {
  return createHash("sha256")
    .update(`${applicantId}:${centreId ?? "UNALLOCATED"}:v${version}`)
    .digest("hex")
    .slice(0, 24);
}

export async function handleAdmitCardMessage(msg: StreamEnvelope): Promise<void> {
  const applicantId = String(msg.payload.applicantId ?? "");
  const centreId = msg.payload.centreId ? String(msg.payload.centreId) : null;
  const jobId = String(msg.payload.jobId ?? "");
  const isPriority = Boolean(msg.payload.priority) || msg.eventType === "AdmitCardReissue";
  const simulateCrash = Boolean(msg.payload.simulateCrash);

  if (!applicantId || !jobId) {
    throw new Error("invalid admit card job payload");
  }

  if (simulateCrash && msg.attempt === 0) {
    log("admit-card", "simulated_crash", { traceId: msg.traceId, worker: WORKER_ID, applicantId, jobId });
    throw new Error("simulated worker crash before commit");
  }

  await withTransaction(async client => {
    const existing = await client.query<{ card_version: number; qr_token: string }>(
      `SELECT card_version, qr_token FROM admit_cards WHERE applicant_id = $1 FOR UPDATE`,
      [applicantId]
    );

    if (existing.rows.length > 0 && !isPriority) {
      // Idempotent checkpoint skip: already generated in bulk
      await client.query(
        `UPDATE admit_card_jobs SET status = 'DONE', updated_at = now() WHERE job_id = $1`,
        [jobId]
      );
      log("admit-card", "skipped_existing", { traceId: msg.traceId, worker: WORKER_ID, applicantId, jobId });
      return;
    }

    if (existing.rows.length > 0 && isPriority) {
      await client.query(
        `INSERT INTO revoked_qr_tokens (qr_token, applicant_id)
         VALUES ($1, $2)
         ON CONFLICT (qr_token) DO NOTHING`,
        [existing.rows[0].qr_token, applicantId]
      );
    }

    const nextVersion = existing.rows.length > 0 ? existing.rows[0].card_version + 1 : 1;
    const qrToken = makeQrToken(applicantId, centreId, nextVersion);
    const cardPayload = `card-${applicantId}-${centreId ?? "NONE"}-v${nextVersion}`;
    const objectRef = await putObject(
      `admit-cards/${applicantId}-v${nextVersion}.txt`,
      JSON.stringify({ applicantId, centreId, cardVersion: nextVersion, qrToken, cardPayload })
    );

    await client.query(
      `INSERT INTO admit_cards (applicant_id, centre_id, card_version, qr_token, payload, valid, trace_id)
       VALUES ($1, $2, $3, $4, $5, true, $6)
       ON CONFLICT (applicant_id) DO UPDATE SET
         centre_id = EXCLUDED.centre_id,
         card_version = EXCLUDED.card_version,
         qr_token = EXCLUDED.qr_token,
         payload = EXCLUDED.payload,
         valid = true,
         trace_id = EXCLUDED.trace_id,
         updated_at = now()`,
      [applicantId, centreId, nextVersion, qrToken, `${cardPayload}|${objectRef}`, msg.traceId]
    );

    await client.query(
      `UPDATE admit_card_jobs SET status = 'DONE', attempts = $2, updated_at = now() WHERE job_id = $1`,
      [jobId, msg.attempt + 1]
    );

    await client.query(
      `INSERT INTO notifications (applicant_id, channel, event_key, payload)
       VALUES ($1, 'email', $2, $3::jsonb)
       ON CONFLICT (applicant_id, channel, event_key) DO NOTHING`,
      [applicantId, `admit-card-v${nextVersion}`, JSON.stringify({ cardVersion: nextVersion, qrToken })]
    );

    await enqueueOutbox(
      client,
      STREAMS.ALLOCATION_EVENTS,
      isPriority ? "AdmitCardReissued" : "AdmitCardGenerated",
      { applicantId, centreId, cardVersion: nextVersion, qrToken, worker: WORKER_ID },
      msg.traceId
    );

    log("admit-card", isPriority ? "reissued" : "generated", {
      traceId: msg.traceId,
      worker: WORKER_ID,
      applicantId,
      cardVersion: nextVersion,
    });
  });
}

async function main() {
  await runMigrations();
  const redis = createRedisClient();
  startOutboxRelay(redis, 150);
  log("admit-card", "worker_started", { worker: WORKER_ID, group: GROUP });

  const ac = new AbortController();
  process.on("SIGTERM", () => ac.abort());
  process.on("SIGINT", () => ac.abort());

  await runStreamConsumer({
    redis,
    streams: [STREAMS.ADMIT_CARD_PRIORITY, STREAMS.ADMIT_CARD_BULK],
    group: GROUP,
    consumer: WORKER_ID,
    maxRetries: 3,
    baseBackoffMs: 150,
    signal: ac.signal,
    handler: handleAdmitCardMessage,
  });
}

main().catch(err => {
  console.error("admit-card worker fatal:", err);
  process.exit(1);
});
