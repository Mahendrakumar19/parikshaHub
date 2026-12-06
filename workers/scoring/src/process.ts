import os from "node:os";
import { randomUUID } from "node:crypto";
import express from "express";
import {
  createRedisClient,
  log,
  runMigrations,
  runStreamConsumer,
  startOutboxRelay,
  STREAMS,
  traceMiddleware,
  type StreamEnvelope,
} from "@parikshahub/shared";
import { PgScoringStore } from "./pgStore.js";

const WORKER_ID = `${os.hostname()}-${process.pid}-${randomUUID().slice(0, 6)}`;
const GROUP = "scoring-workers";

export function buildApp(store = new PgScoringStore()) {
  const app = express();
  app.use(express.json());
  app.use(traceMiddleware("scoring"));

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "scoring" });
  });

  app.post("/answer-keys", async (req, res, next) => {
    try {
      const { keyVersion, keyData } = req.body ?? {};
      if (typeof keyVersion !== "number" || !keyData) {
        return res.status(400).json({ error: "keyVersion and keyData required" });
      }
      await store.upsertAnswerKey(keyVersion, keyData);
      res.json({ ok: true, keyVersion });
    } catch (err) {
      next(err);
    }
  });

  app.post("/scoring/rescore", async (req, res, next) => {
    try {
      const { keyVersion, keyData, reason, simulateCrashAfter } = req.body ?? {};
      if (typeof keyVersion !== "number") {
        return res.status(400).json({ error: "keyVersion required" });
      }
      const result = await store.enqueueRescore(
        keyVersion,
        {
          keyData,
          reason,
          simulateCrashAfter: typeof simulateCrashAfter === "number" ? simulateCrashAfter : undefined,
        },
        req.traceId
      );
      res.status(202).json(result);
    } catch (err) {
      next(err);
    }
  });

  app.post("/exam/publish", async (req, res, next) => {
    try {
      const publishAt = String(req.body?.publishAt ?? new Date().toISOString());
      await store.setPublishAt(publishAt);
      res.json({ ok: true, publishAt });
    } catch (err) {
      next(err);
    }
  });

  app.post("/admin/clock", async (req, res, next) => {
    try {
      const now = req.body?.now ? String(req.body.now) : null;
      await store.setClock(now);
      res.json({ ok: true, now });
    } catch (err) {
      next(err);
    }
  });

  app.get("/alerts", async (_req, res, next) => {
    try {
      res.json({ alerts: await store.getAlerts() });
    } catch (err) {
      next(err);
    }
  });

  app.get("/results/:applicantId", async (req, res, next) => {
    try {
      const actor = req.header("x-applicant-id");
      if (actor && actor !== req.params.applicantId) {
        return res.status(403).json({ error: "forbidden: cross-candidate access denied" });
      }
      const data = await store.getResultForApplicant(req.params.applicantId);
      if (!data.published) {
        return res.status(403).json({ error: "results not published yet", publishAt: data.publishAt });
      }
      if (!data.result) {
        return res.status(404).json({ error: "result not found" });
      }
      res.json(data.result);
    } catch (err) {
      next(err);
    }
  });

  app.use((err: unknown, req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    log("scoring", "error", { traceId: req.traceId, message });
    res.status(500).json({ error: "internal error", traceId: req.traceId });
  });

  return app;
}

export async function handleScoringMessage(store: PgScoringStore, msg: StreamEnvelope): Promise<void> {
  if (msg.eventType === "SheetScoreRequested") {
    if (msg.payload.corrupt) {
      throw new Error(`corrupt sheet image: ${String(msg.payload.sheetId)}`);
    }
    const sheetId = String(msg.payload.sheetId ?? "");
    if (!sheetId) throw new Error("missing sheetId");
    const inserted = await store.scoreSheetInitial(sheetId, msg.traceId);
    log("scoring", "sheet_scored", { traceId: msg.traceId, worker: WORKER_ID, sheetId, inserted });
  } else if (msg.eventType === "KeyRevised") {
    const keyVersion = Number(msg.payload.keyVersion);
    const out = await store.rescoreAllForKeyVersion(keyVersion, {
      reason: msg.payload.reason ? String(msg.payload.reason) : undefined,
      simulateCrashAfter:
        typeof msg.payload.simulateCrashAfter === "number" ? msg.payload.simulateCrashAfter : undefined,
      attempt: msg.attempt,
      traceId: msg.traceId,
    });
    log("scoring", "key_rescored", { traceId: msg.traceId, worker: WORKER_ID, keyVersion, ...out });
  }
}

async function main() {
  await runMigrations();
  const redis = createRedisClient();
  startOutboxRelay(redis, 150);

  const store = new PgScoringStore(undefined, redis);
  const port = Number(process.env.SCORING_PORT ?? 3006);
  buildApp(store).listen(port, () => log("scoring", "listening", { port }));

  const ac = new AbortController();
  process.on("SIGTERM", () => ac.abort());
  process.on("SIGINT", () => ac.abort());

  await runStreamConsumer({
    redis,
    streams: [STREAMS.SCORING],
    group: GROUP,
    consumer: WORKER_ID,
    maxRetries: 2,
    baseBackoffMs: 100,
    signal: ac.signal,
    handler: msg => handleScoringMessage(store, msg),
    onDlq: async (msg, error) => {
      await store.recordDlqAlert(msg.stream, msg.eventType, msg.payload, error, msg.traceId);
      log("scoring", "dlq_alert_recorded", { traceId: msg.traceId, eventType: msg.eventType, error });
    },
  });
}

if (process.env.NODE_ENV !== "test") {
  main().catch(err => {
    console.error("scoring worker fatal:", err);
    process.exit(1);
  });
}
