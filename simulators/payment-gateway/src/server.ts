import express from "express";
import { log, traceMiddleware } from "@parikshahub/shared";

interface GatewaySwitches {
  timeout: boolean;
  duplicateCallback: boolean;
  lateCallback: boolean;
  lateDelayMs: number;
  outOfOrder: boolean;
}

const defaultSwitches = (): GatewaySwitches => ({
  timeout: false,
  duplicateCallback: false,
  lateCallback: false,
  lateDelayMs: 250,
  outOfOrder: false,
});

export function buildApp() {
  const app = express();
  app.use(express.json());
  app.use(traceMiddleware("payment-gateway-sim"));

  let switches = defaultSwitches();
  const paymentsTarget = process.env.PAYMENTS_URL ?? "http://localhost:3001";

  async function sendCallback(
    callbackId: string,
    gatewayTxnId: string,
    status: "SUCCESS" | "FAILED",
    traceId?: string
  ) {
    const res = await fetch(`${paymentsTarget}/callbacks/gateway`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(traceId ? { "x-request-id": traceId } : {}),
      },
      body: JSON.stringify({ callbackId, gatewayTxnId, status }),
    });
    return { status: res.status, body: await res.json() };
  }

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "payment-gateway-sim", switches });
  });

  app.get("/control", (_req, res) => {
    res.json({ switches });
  });

  app.post("/control", (req, res) => {
    const body = req.body ?? {};
    if (body.reset) {
      switches = defaultSwitches();
    } else {
      switches = {
        timeout: body.timeout ?? switches.timeout,
        duplicateCallback: body.duplicateCallback ?? switches.duplicateCallback,
        lateCallback: body.lateCallback ?? switches.lateCallback,
        lateDelayMs: typeof body.lateDelayMs === "number" ? body.lateDelayMs : switches.lateDelayMs,
        outOfOrder: body.outOfOrder ?? switches.outOfOrder,
      };
    }
    log("payment-gateway-sim", "switches_updated", { traceId: req.traceId, switches });
    res.json({ ok: true, switches });
  });

  app.post("/gateway/pay", async (req, res, next) => {
    try {
      const { gatewayTxnId, status = "SUCCESS" } = req.body ?? {};
      if (!gatewayTxnId) return res.status(400).json({ error: "gatewayTxnId required" });

      const txnId = String(gatewayTxnId);
      const cbId = `${txnId}-cb-1`;
      const results: unknown[] = [];

      if (switches.timeout) {
        log("payment-gateway-sim", "simulated_timeout", { traceId: req.traceId, gatewayTxnId: txnId });
        if (switches.lateCallback) {
          setTimeout(() => {
            sendCallback(cbId, txnId, status, req.traceId).catch(err =>
              log("payment-gateway-sim", "late_callback_err", { err: String(err) })
            );
          }, switches.lateDelayMs);
        }
        return res.status(504).json({ error: "gateway timeout (simulated)", scheduledLate: switches.lateCallback });
      }

      if (switches.outOfOrder) {
        // Send FAILED first, then late SUCCESS with a different callbackId
        results.push(await sendCallback(`${txnId}-cb-fail`, txnId, "FAILED", req.traceId));
        results.push(await sendCallback(`${txnId}-cb-late-ok`, txnId, "SUCCESS", req.traceId));
      } else {
        results.push(await sendCallback(cbId, txnId, status, req.traceId));
        if (switches.duplicateCallback) {
          results.push(await sendCallback(cbId, txnId, status, req.traceId));
        }
        if (switches.lateCallback) {
          await new Promise(r => setTimeout(r, switches.lateDelayMs));
          results.push(await sendCallback(cbId, txnId, status, req.traceId));
        }
      }

      res.json({ ok: true, gatewayTxnId: txnId, callbacksSent: results });
    } catch (err) {
      next(err);
    }
  });

  app.use((err: unknown, req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    log("payment-gateway-sim", "error", { traceId: req.traceId, message });
    res.status(500).json({ error: "internal error", traceId: req.traceId });
  });

  return app;
}

if (process.env.NODE_ENV !== "test") {
  const port = Number(process.env.GATEWAY_SIM_PORT ?? 3003);
  buildApp().listen(port, () => log("payment-gateway-sim", "listening", { port }));
}
