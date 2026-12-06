import express from "express";
import type { Redis } from "ioredis";
import {
  createRedisClient,
  getCurrentTimeMs,
  getPool,
  log,
  runMigrations,
  traceMiddleware,
} from "@parikshahub/shared";

export function buildApp(redis?: Redis) {
  const app = express();
  app.use(express.json());
  app.use(traceMiddleware("results"));

  const pool = getPool();

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "results" });
  });

  app.get("/results/:applicantId", async (req, res, next) => {
    try {
      const applicantId = req.params.applicantId;
      const actor = req.header("x-applicant-id");
      if (actor && actor !== applicantId) {
        return res.status(403).json({ error: "forbidden: cross-candidate access denied" });
      }

      // Check publish gate (Redis first, Postgres fallback)
      let publishAt: string | null = null;
      let nowMs = Date.now();
      if (redis) {
        const [rPub, rNow] = await redis.mget("exam:publish_at", "exam:simulated_now");
        publishAt = rPub;
        if (rNow) {
          const t = new Date(rNow).getTime();
          if (Number.isFinite(t)) nowMs = t;
        }
      }
      if (!publishAt) {
        const pubRes = await pool.query<{ value: { publishAt?: string } }>(
          `SELECT value FROM exam_settings WHERE key = 'publish_at'`
        );
        publishAt = pubRes.rows[0]?.value?.publishAt ?? null;
        nowMs = await getCurrentTimeMs(pool);
      }

      if (!publishAt || new Date(publishAt).getTime() > nowMs) {
        return res.status(403).json({ error: "results not published yet", publishAt });
      }

      // Serve from Redis read-model cache if available
      if (redis) {
        const cached = await redis.get(`result:${applicantId}`);
        if (cached) {
          res.setHeader("x-read-model", "redis-cache");
          return res.json(JSON.parse(cached));
        }
      }

      // Fallback to Postgres published_results read model
      const { rows } = await pool.query<{
        applicant_id: string;
        sheet_id: string;
        shift_id: string;
        raw: number;
        normalised: number;
        key_version: number;
        normalisation_version: number;
        revision: number;
        reason: string;
        revisions_history: unknown[];
        updated_at: string;
      }>(
        `SELECT applicant_id, sheet_id, shift_id, raw, normalised, key_version,
                normalisation_version, revision, reason, revisions_history, updated_at
         FROM published_results WHERE applicant_id = $1`,
        [applicantId]
      );

      if (rows.length === 0) {
        return res.status(404).json({ error: "result not found" });
      }
      const r = rows[0];
      const payload = {
        applicantId: r.applicant_id,
        sheetId: r.sheet_id,
        shiftId: r.shift_id,
        raw: r.raw,
        normalised: r.normalised,
        keyVersion: r.key_version,
        normalisationVersion: r.normalisation_version,
        revision: r.revision,
        reason: r.reason,
        revisions: r.revisions_history,
        updatedAt: r.updated_at,
      };
      if (redis) {
        await redis.set(`result:${applicantId}`, JSON.stringify(payload));
      }
      res.setHeader("x-read-model", "postgres-read-model");
      res.json(payload);
    } catch (err) {
      next(err);
    }
  });

  app.use((err: unknown, req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    log("results", "error", { traceId: req.traceId, message });
    res.status(500).json({ error: "internal error", traceId: req.traceId });
  });

  return app;
}

if (process.env.NODE_ENV !== "test") {
  const port = Number(process.env.RESULTS_PORT ?? 3007);
  runMigrations()
    .then(() => {
      const redis = createRedisClient();
      buildApp(redis).listen(port, () => log("results", "listening", { port }));
    })
    .catch(err => {
      console.error("Failed to start results service:", err);
      process.exit(1);
    });
}
