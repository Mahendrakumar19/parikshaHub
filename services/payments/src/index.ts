import express from "express";
import { PaymentStore } from "./store.js";
import { startPayment, handleGatewayCallback } from "./payments.js";

export function buildApp(store = new PaymentStore()) {
  const app = express();
  app.use(express.json());

  app.post("/payments", (req, res) => {
    const { applicantId, gatewayTxnId } = req.body;
    if (!applicantId || !gatewayTxnId) return res.status(400).json({ error: "missing fields" });
    res.json(startPayment(store, applicantId, gatewayTxnId));
  });

  app.post("/callbacks/gateway", (req, res) => {
    res.json(handleGatewayCallback(store, req.body));
  });

  app.get("/payments/:applicantId", (req, res) => {
    const p = store.get(req.params.applicantId);
    if (!p) return res.status(404).json({ error: "not found" });
    res.json(p);
  });

  return app;
}

if (process.env.NODE_ENV !== "test") {
  buildApp().listen(3001, () => console.log("payments on :3001"));
}
