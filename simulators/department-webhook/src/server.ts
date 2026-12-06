import { createHmac, timingSafeEqual } from "node:crypto";
import express from "express";
import { log, traceMiddleware } from "@parikshahub/shared";

interface DeptDeliveryRecord {
  deptId: string;
  revision: number;
  verified: boolean;
  receivedAt: string;
  payload: unknown;
}

export function buildApp() {
  const app = express();
  app.use(express.json({
    verify: (req, _res, buf) => {
      (req as express.Request & { rawBody?: Buffer }).rawBody = buf;
    },
  }));
  app.use(traceMiddleware("department-webhook-sim"));

  let downDepts = new Set<string>();
  const secrets = new Map<string, string>();
  const deliveries: DeptDeliveryRecord[] = [];

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "department-webhook-sim", downDepts: [...downDepts] });
  });

  app.get("/control", (_req, res) => {
    res.json({ downDepts: [...downDepts], deliveries });
  });

  app.post("/control", (req, res) => {
    const b = req.body ?? {};
    if (b.reset) {
      downDepts.clear();
      secrets.clear();
      deliveries.length = 0;
    }
    if (typeof b.deptId === "string") {
      if (b.down === true) downDepts.add(b.deptId);
      if (b.down === false) downDepts.delete(b.deptId);
      if (typeof b.secret === "string") secrets.set(b.deptId, b.secret);
    }
    res.json({ ok: true, downDepts: [...downDepts], deliveriesCount: deliveries.length });
  });

  app.post("/webhook/:deptId", (req, res) => {
    const deptId = req.params.deptId;
    if (downDepts.has(deptId)) {
      return res.status(503).json({ error: `department ${deptId} temporarily unavailable` });
    }

    const secret = secrets.get(deptId) ?? `secret-${deptId}`;
    const sig = String(req.header("x-parikshahub-signature") ?? "");
    const rawBody = (req as express.Request & { rawBody?: Buffer }).rawBody ?? Buffer.from(JSON.stringify(req.body));
    const expected = createHmac("sha256", secret).update(rawBody).digest("hex");

    const sigBuf = Buffer.from(sig);
    const expBuf = Buffer.from(expected);
    const verified = sigBuf.length === expBuf.length && timingSafeEqual(sigBuf, expBuf);

    if (!verified) {
      return res.status(401).json({ error: "invalid HMAC signature", verified: false });
    }

    deliveries.push({
      deptId,
      revision: Number(req.body?.revision ?? 0),
      verified: true,
      receivedAt: new Date().toISOString(),
      payload: req.body,
    });
    log("department-webhook-sim", "webhook_verified", { traceId: req.traceId, deptId, revision: req.body?.revision });
    res.json({ ok: true, verified: true });
  });

  return app;
}

if (process.env.NODE_ENV !== "test") {
  const port = Number(process.env.DEPT_SIM_PORT ?? 3010);
  buildApp().listen(port, () => log("department-webhook-sim", "listening", { port }));
}
