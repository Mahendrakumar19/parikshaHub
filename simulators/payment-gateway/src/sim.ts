// Simulates the gateway: a success callback sent twice, the second one late.
export interface Callback { callbackId: string; gatewayTxnId: string; status: "SUCCESS" | "FAILED"; delayMs: number }

export function duplicateSuccessCallbacks(txnId: string): Callback[] {
  return [
    { callbackId: `${txnId}-cb-1`, gatewayTxnId: txnId, status: "SUCCESS", delayMs: 0 },
    { callbackId: `${txnId}-cb-1`, gatewayTxnId: txnId, status: "SUCCESS", delayMs: 3_600_000 },
  ];
}
