// In-memory store. Production would use Postgres with a unique constraint
// on gateway_txn_id and a transaction around status changes.
export type PaymentStatus = "PENDING" | "PAID" | "FAILED";

export interface Payment {
  applicantId: string;
  amount: number;
  status: PaymentStatus;
  gatewayTxnId: string;
}

export class PaymentStore {
  private payments = new Map<string, Payment>();
  private seenCallbacks = new Set<string>();
  private refunds = new Set<string>(); // objectionId

  createPending(applicantId: string, amount: number, gatewayTxnId: string): Payment {
    const existing = this.payments.get(applicantId);
    if (existing) return existing; // one fee per applicant
    const p: Payment = { applicantId, amount, status: "PENDING", gatewayTxnId };
    this.payments.set(applicantId, p);
    return p;
  }

  get(applicantId: string): Payment | undefined {
    return this.payments.get(applicantId);
  }

  // Idempotent: the same callback id applied twice has no further effect.
  applyCallback(callbackId: string, gatewayTxnId: string, success: boolean): boolean {
    if (this.seenCallbacks.has(callbackId)) return false;
    this.seenCallbacks.add(callbackId);
    const p = [...this.payments.values()].find(x => x.gatewayTxnId === gatewayTxnId);
    if (!p) return false;
    // A late success must not override a terminal state.
    if (p.status === "PENDING") p.status = success ? "PAID" : "FAILED";
    return true;
  }

  // Refund exactly once per objection.
  refundOnce(objectionId: string): boolean {
    if (this.refunds.has(objectionId)) return false;
    this.refunds.add(objectionId);
    return true;
  }
}
