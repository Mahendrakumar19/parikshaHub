import { randomUUID } from "node:crypto";
import express from "express";
import { log, traceMiddleware } from "@parikshahub/shared";

interface VendorSwitches {
  smsRateLimitPerSec: number;
  smsDropEveryN: number; // e.g., 50 = 2% silent drop, 0 = no drop
  waReceiptDelayMs: number;
}

const defaultSwitches = (): VendorSwitches => ({
  smsRateLimitPerSec: 100,
  smsDropEveryN: 50,
  waReceiptDelayMs: 80,
});

export function buildApp() {
  const app = express();
  app.use(express.json());
  app.use(traceMiddleware("notification-vendors-sim"));

  let switches = defaultSwitches();
  let smsCount = 0;
  let windowStart = Date.now();
  let windowCount = 0;

  const smsRecords = new Map<string, { applicantId: string; delivered: boolean }>();
  const waRecords = new Map<string, { applicantId: string; status: "PENDING" | "DELIVERED" }>();

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "notification-vendors-sim", switches });
  });

  app.get("/control", (_req, res) => {
    res.json({ switches, smsCount, waCount: waRecords.size });
  });

  app.post("/control", (req, res) => {
    const b = req.body ?? {};
    if (b.reset) {
      switches = defaultSwitches();
      smsCount = 0;
      smsRecords.clear();
      waRecords.clear();
    } else {
      switches = {
        smsRateLimitPerSec: typeof b.smsRateLimitPerSec === "number" ? b.smsRateLimitPerSec : switches.smsRateLimitPerSec,
        smsDropEveryN: typeof b.smsDropEveryN === "number" ? b.smsDropEveryN : switches.smsDropEveryN,
        waReceiptDelayMs: typeof b.waReceiptDelayMs === "number" ? b.waReceiptDelayMs : switches.waReceiptDelayMs,
      };
    }
    res.json({ ok: true, switches });
  });

  app.post("/sms/send", (req, res) => {
    const now = Date.now();
    if (now - windowStart >= 1000) {
      windowStart = now;
      windowCount = 0;
    }
    if (windowCount >= switches.smsRateLimitPerSec) {
      return res.status(429).json({ error: "sms vendor rate limit exceeded" });
    }
    windowCount++;
    smsCount++;

    const msgId = `sms-${randomUUID().slice(0, 8)}`;
    const applicantId = String(req.body?.applicantId ?? "");
    const dropped = switches.smsDropEveryN > 0 && smsCount % switches.smsDropEveryN === 0;

    // Silent drop: vendor returns 202 Accepted either way!
    smsRecords.set(msgId, { applicantId, delivered: !dropped });
    res.status(202).json({ accepted: true, msgId });
  });

  app.get("/sms/status/:msgId", (req, res) => {
    const rec = smsRecords.get(req.params.msgId);
    if (!rec) return res.status(404).json({ status: "UNKNOWN" });
    res.json({ msgId: req.params.msgId, status: rec.delivered ? "DELIVERED" : "UNDELIVERED" });
  });

  app.post("/whatsapp/send", (req, res) => {
    const msgId = `wa-${randomUUID().slice(0, 8)}`;
    const applicantId = String(req.body?.applicantId ?? "");
    waRecords.set(msgId, { applicantId, status: "PENDING" });
    setTimeout(() => {
      const r = waRecords.get(msgId);
      if (r) r.status = "DELIVERED";
    }, switches.waReceiptDelayMs);
    res.status(202).json({ accepted: true, msgId });
  });

  app.get("/whatsapp/status/:msgId", (req, res) => {
    const rec = waRecords.get(req.params.msgId);
    if (!rec) return res.status(404).json({ status: "UNKNOWN" });
    res.json({ msgId: req.params.msgId, status: rec.status });
  });

  return app;
}

if (process.env.NODE_ENV !== "test") {
  const port = Number(process.env.VENDOR_SIM_PORT ?? 3008);
  buildApp().listen(port, () => log("notification-vendors-sim", "listening", { port }));
}
