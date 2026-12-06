import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import express from "express";
import {
  createRedisClient,
  log,
  publishStreamMessage,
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

/**
 * Dual-version parser (Scenario 17):
 * Supports v1 `{ sheetId, applicantId, corrupt }` and v2 `{ sheet: { id, candidateId }, flags: { corrupt } }`.
 */
export function parseSheetScorePayload(payload: Record<string, unknown>): {
  sheetId: string;
  applicantId: string;
  corrupt: boolean;
  shapeVersion: 1 | 2;
} {
  if (payload.sheet && typeof payload.sheet === "object") {
    const sh = payload.sheet as Record<string, unknown>;
    const flags = (payload.flags as Record<string, unknown> | undefined) ?? {};
    return {
      sheetId: String(sh.id ?? ""),
      applicantId: String(sh.candidateId ?? ""),
      corrupt: Boolean(flags.corrupt ?? payload.corrupt),
      shapeVersion: 2,
    };
  }
  return {
    sheetId: String(payload.sheetId ?? ""),
    applicantId: String(payload.applicantId ?? ""),
    corrupt: Boolean(payload.corrupt),
    shapeVersion: 1,
  };
}

export function buildApp(store = new PgScoringStore(), redis?: ReturnType<typeof createRedisClient>) {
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

  // Scenario 17: emit v1 or v2 SheetScoreRequested event onto stream:scoring
  app.post("/scoring/emit-event", async (req, res, next) => {
    try {
      if (!redis) return res.status(503).json({ error: "redis unavailable" });
      const { version = 1, payload } = req.body ?? {};
      const id = await publishStreamMessage(
        redis,
        STREAMS.SCORING,
        "SheetScoreRequested",
        payload ?? {},
        req.traceId,
        0,
        Number(version)
      );
      res.status(202).json({ id, version: Number(version) });
    } catch (err) {
      next(err);
    }
  });

  // Scenario 8: Manual review queue & readiness gate
  app.get("/review-queue", async (_req, res, next) => {
    try {
      res.json({ items: await store.getReviewQueue() });
    } catch (err) {
      next(err);
    }
  });

  app.post("/review-queue/:sheetId/resolve", async (req, res, next) => {
    try {
      const answers = req.body?.answers;
      if (!answers || typeof answers !== "object") {
        return res.status(400).json({ error: "answers object required" });
      }
      const out = await store.resolveReviewSheet(req.params.sheetId, answers, req.traceId);
      res.json(out);
    } catch (err) {
      next(err);
    }
  });

  app.get("/scoring/readiness", async (_req, res, next) => {
    try {
      res.json(await store.getReadiness());
    } catch (err) {
      next(err);
    }
  });

  // Scenario 15: Offline centre attendance
  app.post("/attendance", async (req, res, next) => {
    try {
      const records = req.body?.records;
      if (!Array.isArray(records)) return res.status(400).json({ error: "records array required" });
      res.json(await store.ingestAttendance(records));
    } catch (err) {
      next(err);
    }
  });

  // Scenario 14: Departments & corrected normalisation revision
  app.post("/departments", async (req, res, next) => {
    try {
      const { deptId, name, webhookUrl, secret } = req.body ?? {};
      if (!deptId || !webhookUrl || !secret) {
        return res.status(400).json({ error: "deptId, webhookUrl, secret required" });
      }
      await store.registerDepartment(String(deptId), String(name ?? deptId), String(webhookUrl), String(secret));
      res.json({ ok: true, deptId });
    } catch (err) {
      next(err);
    }
  });

  app.post("/scoring/fix-normalisation", async (req, res, next) => {
    try {
      const { shiftId = "SHIFT-1", adjustment = 0, reason = "Normalisation correction" } = req.body ?? {};
      const out = await store.fixShiftNormalisation(String(shiftId), Number(adjustment), String(reason), req.traceId);
      res.json(out);
    } catch (err) {
      next(err);
    }
  });

  app.post("/departments/deliver-pending", async (_req, res, next) => {
    try {
      res.json(await store.deliverPendingWebhooks());
    } catch (err) {
      next(err);
    }
  });

  // Scenario 18: Merit list rebuild
  app.post("/merit/rebuild", async (_req, res, next) => {
    try {
      const merit = await store.rebuildMeritList();
      res.json({ count: merit.length, merit });
    } catch (err) {
      next(err);
    }
  });

  app.delete("/merit", async (_req, res, next) => {
    try {
      res.json(await store.deleteMeritList());
    } catch (err) {
      next(err);
    }
  });

  app.get("/merit", async (_req, res, next) => {
    try {
      res.json({ merit: await store.getMeritList() });
    } catch (err) {
      next(err);
    }
  });

  app.post("/exam/publish", async (req, res, next) => {
    try {
      const { publishAt, force } = req.body ?? {};
      if (!force) {
        const readiness = await store.getReadiness();
        if (readiness.pendingManualReview > 0) {
          return res.status(409).json({
            error: "cannot publish while manual review sheets remain pending",
            ...readiness,
          });
        }
      }
      const ts = String(publishAt ?? new Date().toISOString());
      await store.setPublishAt(ts);
      res.json({ ok: true, publishAt: ts });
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
    const parsed = parseSheetScorePayload(msg.payload);
    if (parsed.corrupt) {
      throw new Error(`corrupt sheet image: ${parsed.sheetId}`);
    }
    if (!parsed.sheetId) throw new Error("missing sheetId");
    const inserted = await store.scoreSheetInitial(parsed.sheetId, msg.traceId);
    log("scoring", "sheet_scored", {
      traceId: msg.traceId,
      worker: WORKER_ID,
      sheetId: parsed.sheetId,
      shapeVersion: parsed.shapeVersion,
      inserted,
    });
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
  } else if (msg.eventType === "DepartmentNotify") {
    const out = await store.deliverPendingWebhooks();
    log("scoring", "department_webhooks_attempted", { traceId: msg.traceId, ...out });
  }
}

async function main() {
  await runMigrations();
  const redis = createRedisClient();
  startOutboxRelay(redis, 150);

  const store = new PgScoringStore(undefined, redis);
  const port = Number(process.env.SCORING_PORT ?? 3006);
  buildApp(store, redis).listen(port, () => log("scoring", "listening", { port }));

  const ac = new AbortController();
  process.on("SIGTERM", () => ac.abort());
  process.on("SIGINT", () => ac.abort());

  await runStreamConsumer({
    redis,
    streams: [STREAMS.DEPARTMENT_WEBHOOKS, STREAMS.SCORING],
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

if (
  process.env.NODE_ENV !== "test" &&
  process.argv[1] &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  main().catch(err => {
    console.error("scoring worker fatal:", err);
    process.exit(1);
  });
}
