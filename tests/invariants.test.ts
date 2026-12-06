import { test } from "node:test";
import assert from "node:assert/strict";
import fc from "fast-check";
import { PaymentStore } from "../services/payments/src/store.js";
import { allocate, type Applicant, type Centre } from "../services/allocation/src/allocate.js";

type PayOp =
  | { type: "start"; applicantId: string; txnId: string }
  | { type: "callback"; callbackId: string; txnId: string; success: boolean }
  | { type: "refund"; objectionId: string };

test("property: random payment callback sequences preserve Invariant 1 (no double charge, terminal state sticky, refund once)", () => {
  const applicantArb = fc.constantFrom("A1", "A2", "A3");
  const txnArb = fc.constantFrom("T1", "T2", "T3", "T4");
  const cbArb = fc.constantFrom("CB1", "CB2", "CB3", "CB4", "CB5");
  const objArb = fc.constantFrom("OBJ1", "OBJ2", "OBJ3");

  const opArb: fc.Arbitrary<PayOp> = fc.oneof(
    fc.record({ type: fc.constant("start" as const), applicantId: applicantArb, txnId: txnArb }),
    fc.record({
      type: fc.constant("callback" as const),
      callbackId: cbArb,
      txnId: txnArb,
      success: fc.boolean(),
    }),
    fc.record({ type: fc.constant("refund" as const), objectionId: objArb })
  );

  fc.assert(
    fc.property(fc.array(opArb, { minLength: 1, maxLength: 60 }), ops => {
      const store = new PaymentStore();
      const firstTxnByApplicant = new Map<string, string>();
      const terminalStatusByApplicant = new Map<string, "PAID" | "FAILED">();
      const seenCallbacks = new Set<string>();
      const refundedObjects = new Set<string>();

      for (const op of ops) {
        if (op.type === "start") {
          const p = store.createPending(op.applicantId, 500, op.txnId);
          if (!firstTxnByApplicant.has(op.applicantId)) {
            firstTxnByApplicant.set(op.applicantId, op.txnId);
          }
          // Same applicant always keeps their single fee record
          assert.equal(p.gatewayTxnId, firstTxnByApplicant.get(op.applicantId));
        } else if (op.type === "callback") {
          const applied = store.applyCallback(op.callbackId, op.txnId, op.success);
          if (seenCallbacks.has(op.callbackId)) {
            assert.equal(applied, false, "duplicate callbackId must never apply twice");
          }
          seenCallbacks.add(op.callbackId);

          // Any applicant already in a terminal state must stay in that exact terminal state
          for (const [appId, term] of terminalStatusByApplicant) {
            assert.equal(store.get(appId)?.status, term, "terminal state must never be overridden");
          }
          for (const appId of firstTxnByApplicant.keys()) {
            const st = store.get(appId)?.status;
            if (st === "PAID" || st === "FAILED") {
              terminalStatusByApplicant.set(appId, st);
            }
          }
        } else if (op.type === "refund") {
          const refunded = store.refundOnce(op.objectionId);
          if (refundedObjects.has(op.objectionId)) {
            assert.equal(refunded, false, "objection must never be refunded twice");
          } else {
            assert.equal(refunded, true);
            refundedObjects.add(op.objectionId);
          }
        }
      }
    }),
    { numRuns: 250 }
  );
});

test("property: random allocation inputs never overfill centres and remain deterministic across permutations", () => {
  const districtArb = fc.constantFrom("D1", "D2", "D3");
  const centreArb: fc.Arbitrary<Centre> = fc.record({
    id: fc.stringMatching(/^C[0-9]{1,2}$/),
    district: districtArb,
    seats: fc.integer({ min: 0, max: 10 }),
    groundFloor: fc.boolean(),
  });
  const applicantArb: fc.Arbitrary<Applicant> = fc.record({
    id: fc.stringMatching(/^A[0-9]{1,3}$/),
    applicationTime: fc.integer({ min: 1, max: 500 }),
    districtPrefs: fc.array(districtArb, { minLength: 1, maxLength: 3 }),
    needsGroundFloor: fc.boolean(),
  });

  fc.assert(
    fc.property(
      fc.uniqueArray(centreArb, { selector: c => c.id, minLength: 1, maxLength: 8 }),
      fc.uniqueArray(applicantArb, { selector: a => a.id, minLength: 1, maxLength: 40 }),
      (centres, applicants) => {
        const res1 = allocate(centres, applicants);
        const res2 = allocate([...centres].reverse(), [...applicants].reverse());

        // Determinism
        assert.deepEqual(res1, res2);

        // No overfill
        const counts = new Map<string, number>();
        for (const r of res1) {
          if (r.centreId) counts.set(r.centreId, (counts.get(r.centreId) ?? 0) + 1);
        }
        for (const c of centres) {
          assert.ok((counts.get(c.id) ?? 0) <= c.seats, `centre ${c.id} overfilled`);
        }

        // Ground-floor honor
        const centreMap = new Map(centres.map(c => [c.id, c]));
        const appMap = new Map(applicants.map(a => [a.id, a]));
        for (const r of res1) {
          if (r.centreId && appMap.get(r.applicantId)?.needsGroundFloor) {
            assert.equal(centreMap.get(r.centreId)?.groundFloor, true);
          }
        }
      }
    ),
    { numRuns: 200 }
  );
});
