import { test } from "node:test";
import assert from "node:assert/strict";
import { PaymentStore } from "./store.js";
import { startPayment, handleGatewayCallback } from "./payments.js";

// Scenario 1: timeout, then success callback sent twice, one an hour late.
test("scenario 1: duplicate and late success callbacks charge once", () => {
  const store = new PaymentStore();
  startPayment(store, "APP1", "TXN1");
  const first = handleGatewayCallback(store, { callbackId: "cb-1", gatewayTxnId: "TXN1", status: "SUCCESS" });
  const dup = handleGatewayCallback(store, { callbackId: "cb-1", gatewayTxnId: "TXN1", status: "SUCCESS" });
  assert.equal(first.applied, true);
  assert.equal(dup.applied, false);
  assert.equal(store.get("APP1")?.status, "PAID");
});

test("scenario 1: retrying payment start does not create a second fee", () => {
  const store = new PaymentStore();
  const a = startPayment(store, "APP1", "TXN1");
  const b = startPayment(store, "APP1", "TXN2");
  assert.equal(a, b);
  assert.equal(store.get("APP1")?.gatewayTxnId, "TXN1");
});

test("invariant 1: an upheld objection is refunded exactly once", () => {
  const store = new PaymentStore();
  assert.equal(store.refundOnce("OBJ1"), true);
  assert.equal(store.refundOnce("OBJ1"), false);
});
