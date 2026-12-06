import { PaymentStore } from "./store.js";

// Pure business rules, separated from HTTP so they can be tested directly.
export function startPayment(store: PaymentStore, applicantId: string, gatewayTxnId: string) {
  return store.createPending(applicantId, 500, gatewayTxnId);
}

export function handleGatewayCallback(
  store: PaymentStore,
  body: { callbackId: string; gatewayTxnId: string; status: "SUCCESS" | "FAILED" }
) {
  const applied = store.applyCallback(body.callbackId, body.gatewayTxnId, body.status === "SUCCESS");
  return { applied };
}
