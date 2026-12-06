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
} from "@parikshahub/shared";
import { PgIngestStore } from "./pgStore.js";

const WORKER_ID = `${os.hostname()}-${process.pid}-${randomUUID().slice(0, 6)}`;

export function buildApp(store = new PgIngestStore()) {
  const app = express();
  app.use(express.json({ limit: "25mb" }));
  app.use(traceMiddleware("scan-ingest"));

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "scan-ingest" });
  });

  app.post("/ingest/chunks", async (req, res, next) => {
    try {
      const { uploadId, expectedChunks, chunkIndex, dataBase64 } = req.body ?? {};
      if (!uploadId || typeof expectedChunks !== "number" || typeof chunkIndex !== "number" || !dataBase64) {
        return res.status(400).json({ error: "missing chunk fields" });
      }
      const data = Buffer.from(String(dataBase64), "base64");
      const result = await store.receiveChunk(String(uploadId), expectedChunks, chunkIndex, data, req.traceId);
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  app.get("/ingest/:uploadId", async (req, res, next) => {
    try {
      const status = await store.getStatus(req.params.uploadId);
      if (!status) return res.status(404).json({ error: "upload not found" });
      res.json(status);
    } catch (err) {
      next(err);
    }
  });

  app.post("/ingest/finalise", async (req, res, next) => {
    try {
      const { uploadId, expectedChunks } = req.body ?? {};
      if (!uploadId || typeof expectedChunks !== "number") {
        return res.status(400).json({ error: "uploadId and expectedChunks required" });
      }
      const result = await store.finalise(String(uploadId), expectedChunks, req.traceId);
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  app.use((err: unknown, req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    log("scan-ingest", "error", { traceId: req.traceId, message });
    res.status(500).json({ error: "internal error", traceId: req.traceId });
  });

  return app;
}

async function main() {
  await runMigrations();
  const redis = createRedisClient();
  startOutboxRelay(redis, 150);

  const port = Number(process.env.SCAN_INGEST_PORT ?? 3005);
  buildApp().listen(port, () => log("scan-ingest", "listening", { port }));

  const ac = new AbortController();
  process.on("SIGTERM", () => ac.abort());
  process.on("SIGINT", () => ac.abort());

  await runStreamConsumer({
    redis,
    streams: [STREAMS.SCAN_INGEST],
    group: "scan-ingest-workers",
    consumer: WORKER_ID,
    signal: ac.signal,
    handler: async msg => {
      log("scan-ingest", "consumed_event", {
        traceId: msg.traceId,
        eventType: msg.eventType,
        uploadId: msg.payload.uploadId,
      });
    },
  });
}

if (process.env.NODE_ENV !== "test") {
  main().catch(err => {
    console.error("scan-ingest fatal:", err);
    process.exit(1);
  });
}
