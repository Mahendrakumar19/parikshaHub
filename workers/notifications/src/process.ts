import os from "node:os";
import { randomUUID } from "node:crypto";
import express from "express";
import {
  createRedisClient,
  enqueueOutbox,
  getPool,
  log,
  runMigrations,
  runStreamConsumer,
  startOutboxRelay,
  STREAMS,
  traceMiddleware,
  withTransaction,
  type StreamEnvelope,
} from "@parikshahub/shared";

const WORKER_ID = `${os.hostname()}-${process.pid}-${randomUUID().slice(0, 6)}`;
const VENDOR_URL = process.env.VENDOR_SIM_URL ?? "http://localhost:3008";

export function buildApp() {
  const app = express();
  app.use(express.json());
  app.use(traceMiddleware("notifications"));

  const pool = getPool();

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "notifications" });
  });

  app.post("/notifications/dispatch", async (req, res, next) => {
    try {
      const { applicantIds, eventKey, message } = req.body ?? {};
      if (!Array.isArray(applicantIds) || !eventKey) {
        return res.status(400).json({ error: "applicantIds array and eventKey required" });
      }
      await withTransaction(async client => {
        for (const applicantId of applicantIds) {
          await enqueueOutbox(
            client,
            STREAMS.NOTIFICATIONS,
            "NotifyCandidate",
            { applicantId: String(applicantId), eventKey: String(eventKey), message: String(message ?? "") },
            req.traceId
          );
        }
      });
      res.status(202).json({ enqueued: applicantIds.length, eventKey });
    } catch (err) {
      next(err);
    }
  });

  app.post("/notifications/reconcile", async (req, res, next) => {
    try {
      const eventKey = String(req.body?.eventKey ?? "");
      if (!eventKey) return res.status(400).json({ error: "eventKey required" });

      const { rows } = await pool.query<{
        id: string;
        applicant_id: string;
        vendor_msg_id: string | null;
        delivery_status: string;
      }>(
        `SELECT id, applicant_id, vendor_msg_id, delivery_status
         FROM notifications
         WHERE channel = 'sms' AND event_key = $1`,
        [eventKey]
      );

      let smsDelivered = 0;
      let fallbackWaSent = 0;

      for (const row of rows) {
        let status = "UNKNOWN";
        if (row.vendor_msg_id) {
          const stRes = await fetch(`${VENDOR_URL}/sms/status/${encodeURIComponent(row.vendor_msg_id)}`);
          const stBody = (await stRes.json()) as { status?: string };
          status = stBody.status ?? "UNKNOWN";
        }

        if (status === "DELIVERED") {
          smsDelivered++;
          await pool.query(`UPDATE notifications SET delivery_status = 'DELIVERED' WHERE id = $1`, [row.id]);
        } else {
          await pool.query(`UPDATE notifications SET delivery_status = 'UNDELIVERED' WHERE id = $1`, [row.id]);
          // Fallback to WhatsApp once per (applicant_id, 'whatsapp', eventKey)
          const ins = await pool.query<{ id: string }>(
            `INSERT INTO notifications (applicant_id, channel, event_key, payload, delivery_status)
             VALUES ($1, 'whatsapp', $2, $3::jsonb, 'PENDING')
             ON CONFLICT (applicant_id, channel, event_key) DO NOTHING
             RETURNING id`,
            [row.applicant_id, eventKey, JSON.stringify({ fallbackFrom: "sms" })]
          );
          if (ins.rows.length > 0) {
            const waRes = await fetch(`${VENDOR_URL}/whatsapp/send`, {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({ applicantId: row.applicant_id, eventKey }),
            });
            const waBody = (await waRes.json()) as { msgId?: string };
            await pool.query(
              `UPDATE notifications SET vendor_msg_id = $2, delivery_status = 'SENT' WHERE id = $1`,
              [ins.rows[0].id, waBody.msgId ?? null]
            );
            fallbackWaSent++;
          }
        }
      }

      res.json({ eventKey, totalSms: rows.length, smsDelivered, fallbackWaSent });
    } catch (err) {
      next(err);
    }
  });

  app.use((err: unknown, req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    log("notifications", "error", { traceId: req.traceId, message });
    res.status(500).json({ error: "internal error", traceId: req.traceId });
  });

  return app;
}

async function handleNotificationMessage(msg: StreamEnvelope) {
  const applicantId = String(msg.payload.applicantId ?? "");
  const eventKey = String(msg.payload.eventKey ?? "");
  if (!applicantId || !eventKey) return;

  const pool = getPool();
  // Claim slot or inspect if already sent
  const existing = await pool.query<{ id: string; delivery_status: string }>(
    `SELECT id, delivery_status FROM notifications
     WHERE applicant_id = $1 AND channel = 'sms' AND event_key = $2`,
    [applicantId, eventKey]
  );

  if (existing.rows.length > 0 && existing.rows[0].delivery_status !== "RATE_LIMITED") {
    return; // Idempotent: never send SMS twice for the same eventKey
  }

  const smsRes = await fetch(`${VENDOR_URL}/sms/send`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-request-id": msg.traceId,
    },
    body: JSON.stringify({ applicantId, eventKey, message: msg.payload.message }),
  });

  if (smsRes.status === 429) {
    await pool.query(
      `INSERT INTO notifications (applicant_id, channel, event_key, payload, delivery_status)
       VALUES ($1, 'sms', $2, '{}'::jsonb, 'RATE_LIMITED')
       ON CONFLICT (applicant_id, channel, event_key) DO NOTHING`,
      [applicantId, eventKey]
    );
    throw new Error("sms vendor rate limited (429)");
  }

  const body = (await smsRes.json()) as { msgId?: string };
  await pool.query(
    `INSERT INTO notifications (applicant_id, channel, event_key, payload, vendor_msg_id, delivery_status)
     VALUES ($1, 'sms', $2, $3::jsonb, $4, 'SENT')
     ON CONFLICT (applicant_id, channel, event_key) DO UPDATE SET
       vendor_msg_id = EXCLUDED.vendor_msg_id,
       delivery_status = 'SENT'`,
    [applicantId, eventKey, JSON.stringify({ message: msg.payload.message ?? "" }), body.msgId ?? null]
  );
}

async function main() {
  await runMigrations();
  const redis = createRedisClient();
  startOutboxRelay(redis, 150);

  const port = Number(process.env.NOTIFICATIONS_PORT ?? 3009);
  buildApp().listen(port, () => log("notifications", "listening", { port }));

  const ac = new AbortController();
  process.on("SIGTERM", () => ac.abort());
  process.on("SIGINT", () => ac.abort());

  await runStreamConsumer({
    redis,
    streams: [STREAMS.NOTIFICATIONS],
    group: "notification-workers",
    consumer: WORKER_ID,
    maxRetries: 5,
    baseBackoffMs: 200,
    signal: ac.signal,
    handler: handleNotificationMessage,
  });
}

if (process.env.NODE_ENV !== "test") {
  main().catch(err => {
    console.error("notifications worker fatal:", err);
    process.exit(1);
  });
}
