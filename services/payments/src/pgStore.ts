import type pg from "pg";
import { withTransaction, enqueueOutbox, STREAMS, getPool } from "@parikshahub/shared";
import type { Payment, PaymentStatus } from "./store.js";

export interface CallbackResult {
  applied: boolean;
  status?: PaymentStatus;
  stateChanged?: boolean;
}

export class PgPaymentStore {
  constructor(private pool: pg.Pool = getPool()) {}

  async createPending(
    applicantId: string,
    amount: number,
    gatewayTxnId: string,
    traceId?: string
  ): Promise<Payment> {
    return withTransaction(async client => {
      const inserted = await client.query<{
        applicant_id: string;
        amount: number;
        status: PaymentStatus;
        gateway_txn_id: string;
      }>(
        `INSERT INTO payments (applicant_id, amount, status, gateway_txn_id, trace_id)
         VALUES ($1, $2, 'PENDING', $3, $4)
         ON CONFLICT (applicant_id) DO NOTHING
         RETURNING applicant_id, amount, status, gateway_txn_id`,
        [applicantId, amount, gatewayTxnId, traceId ?? null]
      );

      if (inserted.rows.length > 0) {
        const r = inserted.rows[0];
        await enqueueOutbox(
          client,
          STREAMS.PAYMENT_EVENTS,
          "PaymentInitiated",
          { applicantId: r.applicant_id, amount: r.amount, gatewayTxnId: r.gateway_txn_id },
          traceId
        );
        return {
          applicantId: r.applicant_id,
          amount: r.amount,
          status: r.status,
          gatewayTxnId: r.gateway_txn_id,
        };
      }

      const existing = await client.query<{
        applicant_id: string;
        amount: number;
        status: PaymentStatus;
        gateway_txn_id: string;
      }>(
        `SELECT applicant_id, amount, status, gateway_txn_id
         FROM payments WHERE applicant_id = $1`,
        [applicantId]
      );
      const r = existing.rows[0];
      return {
        applicantId: r.applicant_id,
        amount: r.amount,
        status: r.status,
        gatewayTxnId: r.gateway_txn_id,
      };
    });
  }

  async get(applicantId: string): Promise<Payment | undefined> {
    const { rows } = await this.pool.query<{
      applicant_id: string;
      amount: number;
      status: PaymentStatus;
      gateway_txn_id: string;
    }>(
      `SELECT applicant_id, amount, status, gateway_txn_id
       FROM payments WHERE applicant_id = $1`,
      [applicantId]
    );
    if (rows.length === 0) return undefined;
    const r = rows[0];
    return {
      applicantId: r.applicant_id,
      amount: r.amount,
      status: r.status,
      gatewayTxnId: r.gateway_txn_id,
    };
  }

  async applyCallback(
    callbackId: string,
    gatewayTxnId: string,
    success: boolean,
    traceId?: string
  ): Promise<CallbackResult> {
    const cbStatus = success ? "SUCCESS" : "FAILED";
    return withTransaction(async client => {
      const cbInsert = await client.query(
        `INSERT INTO payment_callbacks (callback_id, gateway_txn_id, status, applied, trace_id)
         VALUES ($1, $2, $3, true, $4)
         ON CONFLICT (callback_id) DO NOTHING
         RETURNING callback_id`,
        [callbackId, gatewayTxnId, cbStatus, traceId ?? null]
      );

      if (cbInsert.rows.length === 0) {
        return { applied: false };
      }

      const { rows } = await client.query<{
        applicant_id: string;
        amount: number;
        status: PaymentStatus;
      }>(
        `SELECT applicant_id, amount, status
         FROM payments WHERE gateway_txn_id = $1
         FOR UPDATE`,
        [gatewayTxnId]
      );

      if (rows.length === 0) {
        await client.query(
          `UPDATE payment_callbacks SET applied = false WHERE callback_id = $1`,
          [callbackId]
        );
        return { applied: false };
      }

      const current = rows[0];
      let finalStatus: PaymentStatus = current.status;
      let stateChanged = false;

      // Late success or failure must never override a terminal state.
      if (current.status === "PENDING") {
        finalStatus = success ? "PAID" : "FAILED";
        stateChanged = true;
        await client.query(
          `UPDATE payments SET status = $1, updated_at = now() WHERE gateway_txn_id = $2`,
          [finalStatus, gatewayTxnId]
        );

        await enqueueOutbox(
          client,
          STREAMS.PAYMENT_EVENTS,
          finalStatus === "PAID" ? "PaymentSucceeded" : "PaymentFailed",
          {
            applicantId: current.applicant_id,
            gatewayTxnId,
            callbackId,
            amount: current.amount,
            status: finalStatus,
          },
          traceId
        );

        if (finalStatus === "PAID") {
          await client.query(
            `INSERT INTO notifications (applicant_id, channel, event_key, payload)
             VALUES ($1, 'email', $2, $3::jsonb)
             ON CONFLICT (applicant_id, channel, event_key) DO NOTHING`,
            [
              current.applicant_id,
              `payment-paid-${gatewayTxnId}`,
              JSON.stringify({ status: "PAID", amount: current.amount }),
            ]
          );
        }
      }

      return { applied: true, status: finalStatus, stateChanged };
    });
  }

  async refundOnce(
    objectionId: string,
    applicantId = "UNKNOWN",
    amount = 500,
    traceId?: string
  ): Promise<{ refunded: boolean; objectionId: string }> {
    return withTransaction(async client => {
      const { rows } = await client.query(
        `INSERT INTO refunds (objection_id, applicant_id, amount, trace_id)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (objection_id) DO NOTHING
         RETURNING id`,
        [objectionId, applicantId, amount, traceId ?? null]
      );
      if (rows.length === 0) {
        return { refunded: false, objectionId };
      }
      await enqueueOutbox(
        client,
        STREAMS.PAYMENT_EVENTS,
        "RefundIssued",
        { objectionId, applicantId, amount },
        traceId
      );
      return { refunded: true, objectionId };
    });
  }
}
