import { fileURLToPath } from "node:url";
import path from "node:path";
import express from "express";
import {
  createRedisClient,
  log,
  runMigrations,
  startOutboxRelay,
  traceMiddleware,
} from "@parikshahub/shared";
import { PgAllocationStore } from "./pgStore.js";

export * from "./allocate.js";

function enforceCandidateAccess(req: express.Request, res: express.Response, targetId: string): boolean {
  const actor = req.header("x-applicant-id");
  if (actor && actor !== targetId) {
    res.status(403).json({ error: "forbidden: cross-candidate access denied" });
    return false;
  }
  return true;
}

export function buildApp(store = new PgAllocationStore()) {
  const app = express();
  app.use(express.json({ limit: "10mb" }));
  app.use(traceMiddleware("allocation"));

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "allocation" });
  });

  app.post("/centres", async (req, res, next) => {
    try {
      const centres = req.body?.centres;
      if (!Array.isArray(centres)) return res.status(400).json({ error: "centres array required" });
      await store.upsertCentres(centres);
      res.json({ ok: true, count: centres.length });
    } catch (err) {
      next(err);
    }
  });

  app.post("/centres/:centreId/cancel", async (req, res, next) => {
    try {
      const result = await store.cancelCentre(req.params.centreId, req.traceId);
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  app.post("/applicants", async (req, res, next) => {
    try {
      const applicants = req.body?.applicants;
      if (!Array.isArray(applicants)) return res.status(400).json({ error: "applicants array required" });
      await store.upsertApplicants(applicants);
      res.json({ ok: true, count: applicants.length });
    } catch (err) {
      next(err);
    }
  });

  app.post("/allocations/run", async (req, res, next) => {
    try {
      const { centres, applicants, enqueueAdmitCards } = req.body ?? {};
      const result = await store.runAllocation({
        centres,
        applicants,
        enqueueAdmitCards: Boolean(enqueueAdmitCards),
        traceId: req.traceId,
      });
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  app.get("/allocations/:applicantId", async (req, res, next) => {
    try {
      if (!enforceCandidateAccess(req, res, req.params.applicantId)) return;
      const alloc = await store.getAllocation(req.params.applicantId);
      if (!alloc) return res.status(404).json({ error: "allocation not found" });
      res.json(alloc);
    } catch (err) {
      next(err);
    }
  });

  app.post("/admit-cards/generate", async (req, res, next) => {
    try {
      const { applicantIds, crashAfter } = req.body ?? {};
      const result = await store.enqueueBulkAdmitCards({
        applicantIds,
        crashAfter: typeof crashAfter === "number" ? crashAfter : undefined,
        traceId: req.traceId,
      });
      res.status(202).json(result);
    } catch (err) {
      next(err);
    }
  });

  app.post("/admit-cards/:applicantId/reissue", async (req, res, next) => {
    try {
      const result = await store.enqueueReissueAdmitCard(req.params.applicantId, req.traceId);
      res.status(202).json(result);
    } catch (err) {
      next(err);
    }
  });

  app.get("/admit-cards/progress", async (_req, res, next) => {
    try {
      res.json(await store.getAdmitCardProgress());
    } catch (err) {
      next(err);
    }
  });

  app.get("/admit-cards/verify-qr", async (req, res, next) => {
    try {
      const token = String(req.query.token ?? "");
      if (!token) return res.status(400).json({ error: "token query parameter required" });
      const info = await store.verifyQr(token);
      if (!info) return res.status(404).json({ valid: false });
      if (!info.valid) return res.status(410).json(info);
      res.json(info);
    } catch (err) {
      next(err);
    }
  });

  app.post("/admit-cards/verify-qr", async (req, res, next) => {
    try {
      const token = String(req.body?.token ?? req.body?.qrToken ?? "");
      if (!token) return res.status(400).json({ error: "token required" });
      const info = await store.verifyQr(token);
      if (!info) return res.status(404).json({ valid: false });
      if (!info.valid) return res.status(410).json(info);
      res.json(info);
    } catch (err) {
      next(err);
    }
  });

  app.get("/admit-cards/:applicantId", async (req, res, next) => {
    try {
      if (!enforceCandidateAccess(req, res, req.params.applicantId)) return;
      const status = await store.getAdmitCardStatus(req.params.applicantId);
      if (!status) return res.status(404).json({ error: "admit card not found" });
      res.json(status);
    } catch (err) {
      next(err);
    }
  });

  app.use((err: unknown, req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    log("allocation", "error", { traceId: req.traceId, message });
    res.status(500).json({ error: "internal error", traceId: req.traceId });
  });

  return app;
}

if (
  process.env.NODE_ENV !== "test" &&
  process.argv[1] &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  const port = Number(process.env.ALLOCATION_PORT ?? 3002);
  runMigrations()
    .then(() => {
      const redis = createRedisClient();
      startOutboxRelay(redis, 150);
      buildApp().listen(port, () => log("allocation", "listening", { port }));
    })
    .catch(err => {
      console.error("Failed to start allocation service:", err);
      process.exit(1);
    });
}
