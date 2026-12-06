import express from "express";
import {
  attachAuthRoutes,
  createRedisClient,
  enforceCandidateAuth,
  log,
  runMigrations,
  startOutboxRelay,
  traceMiddleware,
} from "@parikshahub/shared";
import { PgPaymentStore } from "./pgStore.js";

export function buildApp(store = new PgPaymentStore()) {
  const app = express();
  app.use(express.json());
  app.use(traceMiddleware("payments"));
  attachAuthRoutes(app);

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "payments" });
  });

  app.post("/payments", async (req, res, next) => {
    try {
      const { applicantId, gatewayTxnId, amount } = req.body ?? {};
      if (!applicantId || !gatewayTxnId) {
        return res.status(400).json({ error: "missing applicantId or gatewayTxnId" });
      }
      const p = await store.createPending(
        String(applicantId),
        Number(amount ?? 500),
        String(gatewayTxnId),
        req.traceId
      );
      res.json(p);
    } catch (err) {
      next(err);
    }
  });

  app.post("/callbacks/gateway", async (req, res, next) => {
    try {
      const { callbackId, gatewayTxnId, status } = req.body ?? {};
      if (!callbackId || !gatewayTxnId || (status !== "SUCCESS" && status !== "FAILED")) {
        return res.status(400).json({ error: "invalid callback payload" });
      }
      const result = await store.applyCallback(
        String(callbackId),
        String(gatewayTxnId),
        status === "SUCCESS",
        req.traceId
      );
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  app.get("/payments/:applicantId", async (req, res, next) => {
    try {
      if (!enforceCandidateAuth(req, res, req.params.applicantId)) return;
      const p = await store.get(req.params.applicantId);
      if (!p) return res.status(404).json({ error: "not found" });
      res.json(p);
    } catch (err) {
      next(err);
    }
  });

  app.post("/refunds", async (req, res, next) => {
    try {
      const { objectionId, applicantId, amount } = req.body ?? {};
      if (!objectionId) return res.status(400).json({ error: "missing objectionId" });
      const result = await store.refundOnce(
        String(objectionId),
        String(applicantId ?? "UNKNOWN"),
        Number(amount ?? 500),
        req.traceId
      );
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  app.post("/objections", async (req, res, next) => {
    try {
      const { objectionId, applicantId, questionId, feeAmount } = req.body ?? {};
      if (!objectionId || !applicantId || !questionId) {
        return res.status(400).json({ error: "objectionId, applicantId, and questionId required" });
      }
      const result = await store.fileObjection(
        String(objectionId),
        String(applicantId),
        String(questionId),
        Number(feeAmount ?? 100),
        req.traceId
      );
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  app.post("/objections/:objectionId/resolve", async (req, res, next) => {
    try {
      const decision = req.body?.decision;
      if (decision !== "UPHELD" && decision !== "REJECTED") {
        return res.status(400).json({ error: "decision must be UPHELD or REJECTED" });
      }
      const result = await store.resolveObjection(req.params.objectionId, decision, req.traceId);
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  app.use((err: unknown, req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    log("payments", "error", { traceId: req.traceId, message });
    res.status(500).json({ error: "internal error", traceId: req.traceId });
  });

  return app;
}

if (process.env.NODE_ENV !== "test") {
  const port = Number(process.env.PAYMENTS_PORT ?? 3001);
  runMigrations()
    .then(() => {
      const redis = createRedisClient();
      startOutboxRelay(redis, 150);
      buildApp().listen(port, () => log("payments", "listening", { port }));
    })
    .catch(err => {
      console.error("Failed to start payments service:", err);
      process.exit(1);
    });
}
