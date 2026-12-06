import assert from "node:assert/strict";
import pg from "pg";
import { Redis } from "ioredis";

const PAYMENTS_URL = process.env.PAYMENTS_URL ?? "http://localhost:3001";
const ALLOCATION_URL = process.env.ALLOCATION_URL ?? "http://localhost:3002";
const GATEWAY_SIM_URL = process.env.GATEWAY_SIM_URL ?? "http://localhost:3003";
const SCAN_HUB_SIM_URL = process.env.SCAN_HUB_SIM_URL ?? "http://localhost:3004";
const SCAN_INGEST_URL = process.env.SCAN_INGEST_URL ?? "http://localhost:3005";
const SCORING_URL = process.env.SCORING_URL ?? "http://localhost:3006";
const RESULTS_URL = process.env.RESULTS_URL ?? "http://localhost:3007";
const VENDOR_SIM_URL = process.env.VENDOR_SIM_URL ?? "http://localhost:3008";
const NOTIFICATIONS_URL = process.env.NOTIFICATIONS_URL ?? "http://localhost:3009";
const DEPT_SIM_URL = process.env.DEPT_SIM_URL ?? "http://localhost:3010";
const DATABASE_URL = process.env.DATABASE_URL ?? "postgres://parikshahub:parikshahub@localhost:5432/parikshahub";
const REDIS_URL = process.env.REDIS_URL ?? "redis://localhost:6379";

function mulberry32(seed: number) {
  let a = seed >>> 0;
  return function () {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

async function reqJson<T = any>(url: string, init?: RequestInit): Promise<{ status: number; data: T; headers: Headers }> {
  const res = await fetch(url, {
    ...init,
    headers: {
      "content-type": "application/json",
      ...(init?.headers ?? {}),
    },
  });
  const text = await res.text();
  let data: any = {};
  try {
    data = text ? JSON.parse(text) : {};
  } catch {
    data = { raw: text };
  }
  return { status: res.status, data, headers: res.headers };
}

async function checkHealth(skipScoring = false) {
  const targets: [string, string][] = [
    ["payments", `${PAYMENTS_URL}/health`],
    ["allocation", `${ALLOCATION_URL}/health`],
    ["payment-gateway-sim", `${GATEWAY_SIM_URL}/health`],
    ["scanning-hub-sim", `${SCAN_HUB_SIM_URL}/health`],
    ["scan-ingest", `${SCAN_INGEST_URL}/health`],
    ["results", `${RESULTS_URL}/health`],
    ["notification-vendors-sim", `${VENDOR_SIM_URL}/health`],
    ["notifications", `${NOTIFICATIONS_URL}/health`],
    ["department-webhook-sim", `${DEPT_SIM_URL}/health`],
  ];
  if (!skipScoring) targets.push(["scoring", `${SCORING_URL}/health`]);

  for (const [name, url] of targets) {
    try {
      const r = await reqJson(url);
      if (r.status !== 200) throw new Error(`HTTP ${r.status}`);
    } catch (err) {
      throw new Error(`Service ${name} unreachable at ${url}. Start the stack first. (${String(err)})`);
    }
  }
}

async function waitUntil(fn: () => Promise<boolean>, timeoutMs = 20000, intervalMs = 150): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await fn()) return;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function resetDb(pool: pg.Pool, redis: Redis) {
  await pool.query(`
    TRUNCATE TABLE
      merit_list,
      department_deliveries,
      departments,
      attendance,
      manual_review_sheets,
      dlq_alerts,
      published_results,
      revoked_qr_tokens,
      objections,
      notifications,
      marks,
      answer_keys,
      sheets,
      ingest_chunks,
      ingest_batches,
      admit_card_jobs,
      admit_cards,
      allocations,
      applicants,
      centres,
      outbox,
      refunds,
      payment_callbacks,
      payments,
      exam_settings
    RESTART IDENTITY CASCADE
  `);
  await redis.flushdb();
}

async function runScenario1(pool: pg.Pool, seed: number) {
  const rng = mulberry32(seed);
  const tag = `S1-${seed}-${Math.floor(rng() * 10000)}`;
  const app1 = `${tag}-APP1`;
  const txn1 = `${tag}-TXN1`;
  const app2 = `${tag}-APP2`;
  const txn2 = `${tag}-TXN2`;
  const traceId = `trace-s1-${seed}`;

  await reqJson(`${GATEWAY_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });

  const p1 = await reqJson(`${PAYMENTS_URL}/payments`, {
    method: "POST",
    headers: { "x-request-id": traceId },
    body: JSON.stringify({ applicantId: app1, gatewayTxnId: txn1 }),
  });
  const p1Retry = await reqJson(`${PAYMENTS_URL}/payments`, {
    method: "POST",
    headers: { "x-request-id": traceId },
    body: JSON.stringify({ applicantId: app1, gatewayTxnId: `${txn1}-OTHER` }),
  });
  assert.equal(p1.status, 200);
  assert.equal(p1.headers.get("x-request-id"), traceId);
  assert.equal(p1Retry.data.gatewayTxnId, txn1);

  await reqJson(`${GATEWAY_SIM_URL}/control`, {
    method: "POST",
    body: JSON.stringify({ duplicateCallback: true, lateCallback: true, lateDelayMs: 200 }),
  });
  const payRes = await reqJson(`${GATEWAY_SIM_URL}/gateway/pay`, {
    method: "POST",
    headers: { "x-request-id": traceId },
    body: JSON.stringify({ gatewayTxnId: txn1, status: "SUCCESS" }),
  });
  assert.equal(payRes.status, 200);

  await reqJson(`${PAYMENTS_URL}/payments`, {
    method: "POST",
    body: JSON.stringify({ applicantId: app2, gatewayTxnId: txn2 }),
  });
  await reqJson(`${GATEWAY_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${GATEWAY_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ outOfOrder: true }) });
  await reqJson(`${GATEWAY_SIM_URL}/gateway/pay`, {
    method: "POST",
    body: JSON.stringify({ gatewayTxnId: txn2 }),
  });

  const objId = `${tag}-OBJ1`;
  const r1 = await reqJson(`${PAYMENTS_URL}/refunds`, {
    method: "POST",
    body: JSON.stringify({ objectionId: objId, applicantId: app1, amount: 500 }),
  });
  const r2 = await reqJson(`${PAYMENTS_URL}/refunds`, {
    method: "POST",
    body: JSON.stringify({ objectionId: objId, applicantId: app1, amount: 500 }),
  });
  assert.equal(r1.data.refunded, true);
  assert.equal(r2.data.refunded, false);

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM outbox WHERE published_at IS NULL`);
    return Number(rows[0].c) === 0;
  });

  const dbApp1 = await pool.query(`SELECT * FROM payments WHERE applicant_id = $1`, [app1]);
  assert.equal(dbApp1.rows.length, 1);
  assert.equal(dbApp1.rows[0].status, "PAID");
  assert.equal(dbApp1.rows[0].trace_id, traceId);

  const dbApp2 = await pool.query(`SELECT * FROM payments WHERE applicant_id = $1`, [app2]);
  assert.equal(dbApp2.rows.length, 1);
  assert.equal(dbApp2.rows[0].status, "FAILED");

  const dbRefunds = await pool.query(`SELECT * FROM refunds WHERE objection_id = $1`, [objId]);
  assert.equal(dbRefunds.rows.length, 1);

  const dbNotifs = await pool.query(
    `SELECT * FROM notifications WHERE applicant_id = $1 AND channel = 'email'`,
    [app1]
  );
  assert.equal(dbNotifs.rows.length, 1);

  console.log(`Scenario 1 PASSED (seed=${seed}): DB verified 1 payment/applicant, terminal state preserved, 1 refund/objection, 1 notification/channel.`);
}

async function runScenario2(pool: pg.Pool, seed: number) {
  const rng = mulberry32(seed);
  const districts = ["D1", "D2", "D3"];
  const centres = [
    { id: "C1", district: "D1", seats: 10, groundFloor: true },
    { id: "C2", district: "D1", seats: 12, groundFloor: false },
    { id: "C3", district: "D2", seats: 15, groundFloor: true },
    { id: "C4", district: "D3", seats: 8, groundFloor: false },
  ];
  const applicants = Array.from({ length: 60 }, (_, i) => {
    const d1 = districts[Math.floor(rng() * districts.length)];
    const d2 = districts[Math.floor(rng() * districts.length)];
    return {
      id: `A-${String(i + 1).padStart(3, "0")}`,
      applicationTime: 1000 + Math.floor(rng() * 5000),
      districtPrefs: [d1, d2],
      needsGroundFloor: rng() < 0.25,
    };
  });

  const run1 = await reqJson(`${ALLOCATION_URL}/allocations/run`, {
    method: "POST",
    body: JSON.stringify({ centres, applicants }),
  });
  assert.equal(run1.status, 200);

  const shuffledApplicants = [...applicants].sort(() => rng() - 0.5);
  const shuffledCentres = [...centres].reverse();
  const run2 = await reqJson(`${ALLOCATION_URL}/allocations/run`, {
    method: "POST",
    body: JSON.stringify({ centres: shuffledCentres, applicants: shuffledApplicants }),
  });
  assert.equal(run2.status, 200);
  assert.deepEqual(run1.data.allocations, run2.data.allocations);

  const forbidden = await reqJson(`${ALLOCATION_URL}/allocations/A-001`, {
    headers: { "x-applicant-id": "A-002" },
  });
  assert.equal(forbidden.status, 403);

  // Verify signed JWT auth isolation
  const loginRes = await reqJson(`${ALLOCATION_URL}/auth/login`, {
    method: "POST",
    body: JSON.stringify({ username: "A-001", password: "demo-candidate" }),
  });
  assert.equal(loginRes.status, 200);
  const selfAccess = await reqJson(`${ALLOCATION_URL}/allocations/A-001`, {
    headers: { authorization: `Bearer ${loginRes.data.token}` },
  });
  assert.equal(selfAccess.status, 200);
  const crossJwt = await reqJson(`${ALLOCATION_URL}/allocations/A-002`, {
    headers: { authorization: `Bearer ${loginRes.data.token}` },
  });
  assert.equal(crossJwt.status, 403);

  const overfilled = await pool.query(`
    SELECT c.id FROM centres c
    LEFT JOIN allocations al ON al.centre_id = c.id
    GROUP BY c.id, c.seats HAVING COUNT(al.applicant_id) > c.seats
  `);
  assert.equal(overfilled.rows.length, 0);

  const gf = await pool.query(`
    SELECT ap.id FROM applicants ap
    JOIN allocations al ON al.applicant_id = ap.id
    JOIN centres c ON c.id = al.centre_id
    WHERE ap.needs_ground_floor = true AND c.ground_floor = false
  `);
  assert.equal(gf.rows.length, 0);

  console.log(`Scenario 2 PASSED (seed=${seed}): 60 applicants allocated deterministically, 0 overfills, 0 ground-floor violations, cross-candidate access blocked.`);
}

async function runScenario3(pool: pg.Pool, seed: number) {
  const centres = [
    { id: "C1", district: "D1", seats: 5, groundFloor: true },
    { id: "C2", district: "D1", seats: 10, groundFloor: true },
    { id: "C3", district: "D2", seats: 10, groundFloor: false },
  ];
  const applicants = Array.from({ length: 8 }, (_, i) => ({
    id: `S3-${String(i + 1).padStart(2, "0")}`,
    applicationTime: i + 1,
    districtPrefs: ["D1", "D2"],
    needsGroundFloor: i < 3,
  }));

  await reqJson(`${ALLOCATION_URL}/allocations/run`, {
    method: "POST",
    body: JSON.stringify({ centres, applicants, enqueueAdmitCards: true }),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM admit_cards WHERE valid = true`);
    return Number(rows[0].c) === 8;
  });

  const beforeC2 = await pool.query<{ applicant_id: string }>(
    `SELECT applicant_id FROM allocations WHERE centre_id = 'C2' ORDER BY applicant_id`
  );
  const oldC1Tokens = await pool.query<{ applicant_id: string; qr_token: string }>(
    `SELECT ac.applicant_id, ac.qr_token
     FROM admit_cards ac
     JOIN allocations al ON al.applicant_id = ac.applicant_id
     WHERE al.centre_id = 'C1'`
  );
  assert.equal(oldC1Tokens.rows.length, 5);

  const cancelRes = await reqJson(`${ALLOCATION_URL}/centres/C1/cancel`, { method: "POST" });
  assert.equal(cancelRes.status, 200);
  assert.equal(cancelRes.data.movedCount, 5);

  // Non-displaced C2 candidates did not move
  const afterC2 = await pool.query<{ applicant_id: string }>(
    `SELECT applicant_id FROM allocations WHERE centre_id = 'C2' AND applicant_id = ANY($1::text[]) ORDER BY applicant_id`,
    [beforeC2.rows.map(r => r.applicant_id)]
  );
  assert.equal(afterC2.rows.length, beforeC2.rows.length, "unaffected candidates must not move");

  // Old QR tokens are revoked (HTTP 410, valid: false)
  for (const old of oldC1Tokens.rows) {
    const qrCheck = await reqJson(`${ALLOCATION_URL}/admit-cards/verify-qr?token=${old.qr_token}`);
    assert.equal(qrCheck.status, 410);
    assert.equal(qrCheck.data.valid, false);
    assert.equal(qrCheck.data.revoked, true);
  }

  // Wait for priority reissues to complete (v2 cards)
  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM admit_cards WHERE card_version = 2 AND valid = true`);
    return Number(rows[0].c) === 5;
  });

  // New QR token is valid, each displaced applicant notified once
  const newCard = await reqJson(`${ALLOCATION_URL}/admit-cards/${oldC1Tokens.rows[0].applicant_id}`);
  const newQrCheck = await reqJson(`${ALLOCATION_URL}/admit-cards/verify-qr?token=${newCard.data.card.qrToken}`);
  assert.equal(newQrCheck.status, 200);
  assert.equal(newQrCheck.data.valid, true);

  const notifs = await pool.query(
    `SELECT COUNT(*) AS c FROM notifications WHERE event_key = 'centre-cancelled-C1' AND channel = 'sms'`
  );
  assert.equal(Number(notifs.rows[0].c), 5);

  console.log(`Scenario 3 PASSED (seed=${seed}): C1 cancelled, 5 displaced candidates moved & reissued v2 cards, old QRs revoked (410), unaffected candidates untouched.`);
}

async function runScenario4(pool: pg.Pool, seed: number) {
  const centres = [{ id: "C1", district: "D1", seats: 50, groundFloor: true }];
  const applicants = Array.from({ length: 20 }, (_, i) => ({
    id: `AC-${String(i + 1).padStart(3, "0")}`,
    applicationTime: i + 1,
    districtPrefs: ["D1"],
    needsGroundFloor: false,
  }));

  await reqJson(`${ALLOCATION_URL}/allocations/run`, {
    method: "POST",
    body: JSON.stringify({ centres, applicants }),
  });

  const gen = await reqJson(`${ALLOCATION_URL}/admit-cards/generate`, {
    method: "POST",
    body: JSON.stringify({ crashAfter: 7 }),
  });
  assert.equal(gen.status, 202);
  assert.equal(gen.data.enqueued, 20);

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM admit_cards`);
    return Number(rows[0].c) === 20;
  }, 20000);

  await reqJson(`${ALLOCATION_URL}/admit-cards/generate`, {
    method: "POST",
    body: JSON.stringify({}),
  });
  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM admit_card_jobs WHERE status = 'PENDING'`);
    return Number(rows[0].c) === 0;
  }, 15000);

  const versions = await pool.query(`SELECT COUNT(*) AS c FROM admit_cards WHERE card_version = 1`);
  assert.equal(Number(versions.rows[0].c), 20);

  const cardRes = await reqJson(`${ALLOCATION_URL}/admit-cards/AC-001`);
  assert.equal(cardRes.status, 200);
  const qrRes = await reqJson(`${ALLOCATION_URL}/admit-cards/verify-qr?token=${cardRes.data.card.qrToken}`);
  assert.equal(qrRes.status, 200);
  assert.equal(qrRes.data.valid, true);
  assert.equal(qrRes.data.applicantId, "AC-001");

  console.log(`Scenario 4 PASSED (seed=${seed}): 20 admit cards generated across simulated crash+retry, idempotent re-run preserved v1, QR verified.`);
}

async function runScenario5(pool: pg.Pool, seed: number) {
  const centres = [{ id: "C1", district: "D1", seats: 40, groundFloor: true }];
  const applicants = Array.from({ length: 15 }, (_, i) => ({
    id: `P5-${String(i + 1).padStart(3, "0")}`,
    applicationTime: i + 1,
    districtPrefs: ["D1"],
    needsGroundFloor: false,
  }));

  await reqJson(`${ALLOCATION_URL}/allocations/run`, {
    method: "POST",
    body: JSON.stringify({ centres, applicants }),
  });
  await reqJson(`${ALLOCATION_URL}/admit-cards/generate`, {
    method: "POST",
    body: JSON.stringify({}),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM admit_cards`);
    return Number(rows[0].c) === 15;
  });

  const reissue = await reqJson(`${ALLOCATION_URL}/admit-cards/P5-003/reissue`, { method: "POST" });
  assert.equal(reissue.status, 202);

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT card_version FROM admit_cards WHERE applicant_id = 'P5-003'`);
    return Number(rows[0]?.card_version) === 2;
  });

  const others = await pool.query(`SELECT COUNT(*) AS c FROM admit_cards WHERE applicant_id != 'P5-003' AND card_version = 1`);
  assert.equal(Number(others.rows[0].c), 14);

  console.log(`Scenario 5 PASSED (seed=${seed}): Priority reissue bumped P5-003 to v2 while 14 other cards stayed v1.`);
}

async function runScenario7(pool: pg.Pool, seed: number) {
  const sheets = [
    { sheetId: `SH-${seed}-1`, applicantId: `AP-${seed}-1`, answers: { Q1: "A", Q2: "B", Q3: "C" } },
    { sheetId: `SH-${seed}-2`, applicantId: `AP-${seed}-2`, answers: { Q1: "A", Q2: "D", Q3: "C" } },
    { sheetId: `SH-${seed}-3`, applicantId: `AP-${seed}-3`, answers: { Q1: "B", Q2: "B", Q3: "" } },
  ];

  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"], Q3: ["C"] } }),
  });

  const uploadId = `HUB-${seed}-1`;
  await reqJson(`${SCAN_HUB_SIM_URL}/control`, {
    method: "POST",
    body: JSON.stringify({ breakHalfway: true, uploadTwice: false }),
  });
  const interrupted = await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId, sheets, chunkSize: 64 }),
  });
  assert.equal(interrupted.status, 206);

  const resumed = await reqJson(`${SCAN_HUB_SIM_URL}/hub/resume`, {
    method: "POST",
    body: JSON.stringify({ uploadId }),
  });
  assert.equal(resumed.status, 200);
  assert.equal(resumed.data.finaliseRes.status, "ACCEPTED");

  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ uploadTwice: true }) });
  const dupRun = await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `HUB-${seed}-2`, sheets, chunkSize: 64 }),
  });
  assert.equal(dupRun.data.firstFinalise.status, "DUPLICATE");
  assert.equal(dupRun.data.duplicateFinalise.status, "DUPLICATE");

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks`);
    return Number(rows[0].c) === 3;
  });

  const sheetCount = await pool.query(`SELECT COUNT(*) AS c FROM sheets`);
  assert.equal(Number(sheetCount.rows[0].c), 3);

  console.log(`Scenario 7 PASSED (seed=${seed}): interrupted upload resumed & accepted once, duplicate batch rejected, 3 sheets scored.`);
}

async function runScenario9(pool: pg.Pool, seed: number) {
  const rng = mulberry32(seed);
  const total = 30;
  const upheldSet = new Set<string>();
  for (let i = 1; i <= total; i++) {
    const objId = `OBJ-${seed}-${i}`;
    await reqJson(`${PAYMENTS_URL}/objections`, {
      method: "POST",
      body: JSON.stringify({ objectionId: objId, applicantId: `A-${i}`, questionId: `Q-${(i % 5) + 1}`, feeAmount: 100 }),
    });
    const uphold = rng() < 0.4;
    if (uphold) upheldSet.add(objId);
    await reqJson(`${PAYMENTS_URL}/objections/${objId}/resolve`, {
      method: "POST",
      body: JSON.stringify({ decision: uphold ? "UPHELD" : "REJECTED" }),
    });
    // Retry resolve to verify idempotency
    if (uphold) {
      const retry = await reqJson(`${PAYMENTS_URL}/objections/${objId}/resolve`, {
        method: "POST",
        body: JSON.stringify({ decision: "UPHELD" }),
      });
      assert.equal(retry.data.refunded, false, "duplicate resolve must not double refund");
    }
  }

  const refunds = await pool.query(`SELECT objection_id FROM refunds`);
  assert.equal(refunds.rows.length, upheldSet.size, "every upheld objection refunded exactly once");

  console.log(`Scenario 9 PASSED (seed=${seed}): ${total} objections processed, ${upheldSet.size} upheld refunded exactly once.`);
}

async function runScenario10(pool: pg.Pool, seed: number) {
  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"], Q3: ["C"] } }),
  });
  const sheets = [
    { sheetId: `R10-${seed}-1`, applicantId: `CAND-${seed}-1`, shiftId: "SHIFT-1", answers: { Q1: "A", Q2: "B", Q3: "C" } },
    { sheetId: `R10-${seed}-2`, applicantId: `CAND-${seed}-2`, shiftId: "SHIFT-1", answers: { Q1: "A", Q2: "D", Q3: "C" } },
    { sheetId: `R10-${seed}-3`, applicantId: `CAND-${seed}-3`, shiftId: "SHIFT-2", answers: { Q1: "A", Q2: "X", Q3: "" } },
  ];

  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  const up = await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `U10-${seed}`, sheets, chunkSize: 128 }),
  });
  assert.equal(up.data.firstFinalise.status, "ACCEPTED");

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks WHERE revision = 1`);
    return Number(rows[0].c) === 3;
  });

  const future = new Date(Date.now() + 60_000).toISOString();
  await reqJson(`${SCORING_URL}/exam/publish`, { method: "POST", body: JSON.stringify({ publishAt: future }) });
  const earlyRes = await reqJson(`${RESULTS_URL}/results/CAND-${seed}-1`);
  assert.equal(earlyRes.status, 403);

  const rescore = await reqJson(`${SCORING_URL}/scoring/rescore`, {
    method: "POST",
    body: JSON.stringify({
      keyVersion: 2,
      keyData: { Q1: ["A"], Q2: ["D"], Q3: [] },
      reason: "Revised key v2: Q2 updated to D, Q3 dropped (+1 all)",
    }),
  });
  assert.equal(rescore.status, 202);

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks WHERE revision = 2`);
    return Number(rows[0].c) === 3;
  });

  await reqJson(`${SCORING_URL}/exam/publish`, {
    method: "POST",
    body: JSON.stringify({ publishAt: new Date(Date.now() - 1000).toISOString() }),
  });

  const cross = await reqJson(`${RESULTS_URL}/results/CAND-${seed}-1`, {
    headers: { "x-applicant-id": `CAND-${seed}-2` },
  });
  assert.equal(cross.status, 403);

  const finalRes = await reqJson(`${RESULTS_URL}/results/CAND-${seed}-1`);
  assert.equal(finalRes.status, 200);
  assert.equal(finalRes.data.revision, 2);
  assert.equal(finalRes.data.keyVersion, 2);
  assert.equal(finalRes.data.normalisationVersion, 2);
  assert.equal(finalRes.data.sheetId, `R10-${seed}-1`);
  assert.equal(finalRes.data.revisions.length, 2, "revision history explains mark changes");

  const rev1 = await pool.query(`SELECT COUNT(*) AS c FROM marks WHERE revision = 1`);
  assert.equal(Number(rev1.rows[0].c), 3);

  console.log(`Scenario 10 PASSED (seed=${seed}): pre-publish blocked (403), revised key created revision 2 with reason & normalisation, rev 1 preserved.`);
}

async function runScenario11(pool: pg.Pool, seed: number) {
  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"] } }),
  });
  const sheets = Array.from({ length: 10 }, (_, i) => ({
    sheetId: `S11-${seed}-${i}`,
    applicantId: `C11-${seed}-${i}`,
    answers: { Q1: "A", Q2: "B" },
  }));

  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `U11-${seed}`, sheets, chunkSize: 256 }),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks WHERE revision = 1`);
    return Number(rows[0].c) === 10;
  });

  // Crash halfway during rescore (after 4 sheets), then resume via stream retry
  await reqJson(`${SCORING_URL}/scoring/rescore`, {
    method: "POST",
    body: JSON.stringify({
      keyVersion: 2,
      keyData: { Q1: ["A"], Q2: ["C"] },
      reason: "Key v2 crash-resume test",
      simulateCrashAfter: 4,
    }),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks WHERE revision = 2`);
    return Number(rows[0].c) === 10;
  }, 20000);

  const dupCheck = await pool.query(`
    SELECT sheet_id, revision, COUNT(*) FROM marks GROUP BY sheet_id, revision HAVING COUNT(*) > 1
  `);
  assert.equal(dupCheck.rows.length, 0);

  console.log(`Scenario 11 PASSED (seed=${seed}): scoring crashed after 4 sheets, resumed & finished all 10 rev-2 marks with zero duplicates.`);
}

async function runScenario12(pool: pg.Pool, seed: number) {
  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"] } }),
  });
  const sheets = [
    { sheetId: `S12-${seed}-1`, applicantId: `C12-${seed}-1`, answers: { Q1: "A", Q2: "B" } },
  ];
  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `U12-${seed}`, sheets, chunkSize: 256 }),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM published_results`);
    return Number(rows[0].c) === 1;
  });

  const publishMinute = "2026-12-06T20:00:00.000Z";
  await reqJson(`${SCORING_URL}/exam/publish`, { method: "POST", body: JSON.stringify({ publishAt: publishMinute }) });

  // 1 second before publish minute -> 403
  await reqJson(`${SCORING_URL}/admin/clock`, { method: "POST", body: JSON.stringify({ now: "2026-12-06T19:59:59.000Z" }) });
  const before = await reqJson(`${RESULTS_URL}/results/C12-${seed}-1`);
  assert.equal(before.status, 403);

  // At exact publish minute -> 200 from Redis read model
  await reqJson(`${SCORING_URL}/admin/clock`, { method: "POST", body: JSON.stringify({ now: publishMinute }) });
  const atMinute = await reqJson(`${RESULTS_URL}/results/C12-${seed}-1`);
  assert.equal(atMinute.status, 200);
  assert.equal(atMinute.headers.get("x-read-model"), "redis-cache");

  // Reset simulated clock
  await reqJson(`${SCORING_URL}/admin/clock`, { method: "POST", body: JSON.stringify({ now: null }) });

  console.log(`Scenario 12 PASSED (seed=${seed}): clock-gated publish flipped 403 -> 200 at exact minute, served via independent Redis read model.`);
}

async function runScenario13(pool: pg.Pool, seed: number) {
  await reqJson(`${VENDOR_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${VENDOR_SIM_URL}/control`, {
    method: "POST",
    body: JSON.stringify({ smsRateLimitPerSec: 15, smsDropEveryN: 5, waReceiptDelayMs: 30 }),
  });

  const applicantIds = Array.from({ length: 30 }, (_, i) => `N13-${seed}-${i + 1}`);
  const eventKey = `result-pub-${seed}`;

  // Dispatch twice (duplicate batch request) -> must NOT send duplicate SMS!
  await reqJson(`${NOTIFICATIONS_URL}/notifications/dispatch`, {
    method: "POST",
    body: JSON.stringify({ applicantIds, eventKey, message: "Result published" }),
  });
  await reqJson(`${NOTIFICATIONS_URL}/notifications/dispatch`, {
    method: "POST",
    body: JSON.stringify({ applicantIds, eventKey, message: "Result published" }),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(
      `SELECT COUNT(*) AS c FROM notifications WHERE channel = 'sms' AND event_key = $1 AND delivery_status = 'SENT'`,
      [eventKey]
    );
    return Number(rows[0].c) === 30;
  }, 20000);

  const rec = await reqJson(`${NOTIFICATIONS_URL}/notifications/reconcile`, {
    method: "POST",
    body: JSON.stringify({ eventKey }),
  });
  assert.equal(rec.status, 200);
  assert.equal(rec.data.totalSms, 30);
  assert.equal(rec.data.smsDelivered, 24);
  assert.equal(rec.data.fallbackWaSent, 6);

  // Verify zero duplicate per channel
  const dupNotifs = await pool.query(`
    SELECT applicant_id, channel, event_key, COUNT(*)
    FROM notifications GROUP BY applicant_id, channel, event_key HAVING COUNT(*) > 1
  `);
  assert.equal(dupNotifs.rows.length, 0);

  console.log(`Scenario 13 PASSED (seed=${seed}): 30 SMS rate-limited cleanly (24 delivered, 6 silent drops -> 6 WhatsApp fallbacks, 0 duplicates).`);
}

async function runScenario16(pool: pg.Pool, seed: number) {
  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"] } }),
  });

  const sheets = [
    { sheetId: `S16-${seed}-BAD`, applicantId: `C16-${seed}-BAD`, corrupt: true, answers: {} },
    { sheetId: `S16-${seed}-OK1`, applicantId: `C16-${seed}-OK1`, answers: { Q1: "A", Q2: "B" } },
    { sheetId: `S16-${seed}-OK2`, applicantId: `C16-${seed}-OK2`, answers: { Q1: "A", Q2: "X" } },
  ];

  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `U16-${seed}`, sheets, chunkSize: 512 }),
  });

  // Valid sheets behind the corrupt sheet must finish scoring
  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks`);
    return Number(rows[0].c) === 2;
  }, 20000);

  // Corrupt sheet must land in DLQ alerts
  await waitUntil(async () => {
    const res = await reqJson(`${SCORING_URL}/alerts`);
    return (res.data.alerts?.length ?? 0) >= 1;
  }, 20000);

  const alerts = await reqJson(`${SCORING_URL}/alerts`);
  assert.ok(alerts.data.alerts[0].error.includes("corrupt sheet image"));

  console.log(`Scenario 16 PASSED (seed=${seed}): corrupt sheet moved to DLQ + operator alerted; 2 valid sheets behind it scored cleanly.`);
}

async function runScenario6(pool: pg.Pool, seed: number) {
  const centres = [{ id: "C1", district: "D1", seats: 50, groundFloor: true }];
  const applicants = Array.from({ length: 40 }, (_, i) => ({
    id: `S6-${seed}-${i + 1}`,
    applicationTime: i + 1,
    districtPrefs: ["D1"],
    needsGroundFloor: false,
  }));

  await reqJson(`${ALLOCATION_URL}/allocations/run`, {
    method: "POST",
    body: JSON.stringify({ centres, applicants }),
  });
  await reqJson(`${ALLOCATION_URL}/admit-cards/generate`, {
    method: "POST",
    body: JSON.stringify({}),
  });

  // Hammer status endpoint concurrently while generation runs
  const responses = await Promise.all(
    applicants.slice(0, 25).map(a => reqJson(`${ALLOCATION_URL}/admit-cards/${a.id}`))
  );
  for (const r of responses) {
    assert.equal(r.status, 200);
    assert.ok(r.data.status === "PENDING" || r.data.status === "READY");
    assert.ok(r.data.batchProgress.totalJobs === 40);
  }

  await waitUntil(async () => {
    const prog = await reqJson(`${ALLOCATION_URL}/admit-cards/progress`);
    return prog.data.doneJobs === 40;
  }, 20000);

  console.log(`Scenario 6 PASSED (seed=${seed}): 25 concurrent status checks succeeded during bulk run; all 40 cards finished.`);
}

async function runScenario8(pool: pg.Pool, seed: number) {
  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"] } }),
  });

  const sheets = [
    { sheetId: `S8-${seed}-R1`, applicantId: `C8-${seed}-1`, answers: { Q1: "A", Q2: "B" } },
    { sheetId: `S8-${seed}-R2`, applicantId: `C8-${seed}-2`, answers: { Q1: "A", Q2: "X" } },
    { sheetId: `S8-${seed}-U1`, applicantId: `C8-${seed}-3`, unreadable: true, answers: {} },
    { sheetId: `S8-${seed}-U2`, applicantId: `C8-${seed}-4`, unreadable: true, answers: {} },
  ];

  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `U8-${seed}`, sheets, chunkSize: 512 }),
  });

  // Readable sheets score without waiting for manual review
  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks`);
    return Number(rows[0].c) === 2;
  });

  const rq = await reqJson(`${SCORING_URL}/review-queue`);
  assert.equal(rq.data.items.length, 2);

  // Publish must wait while manual review items are pending (409)
  const blockedPub = await reqJson(`${SCORING_URL}/exam/publish`, {
    method: "POST",
    body: JSON.stringify({ publishAt: new Date(Date.now() - 1000).toISOString() }),
  });
  assert.equal(blockedPub.status, 409);

  // Resolve both manual review sheets -> scoring completes and publish succeeds
  await reqJson(`${SCORING_URL}/review-queue/S8-${seed}-U1/resolve`, {
    method: "POST",
    body: JSON.stringify({ answers: { Q1: "A", Q2: "B" } }),
  });
  await reqJson(`${SCORING_URL}/review-queue/S8-${seed}-U2/resolve`, {
    method: "POST",
    body: JSON.stringify({ answers: { Q1: "B", Q2: "B" } }),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks`);
    return Number(rows[0].c) === 4;
  });

  const okPub = await reqJson(`${SCORING_URL}/exam/publish`, {
    method: "POST",
    body: JSON.stringify({ publishAt: new Date(Date.now() - 1000).toISOString() }),
  });
  assert.equal(okPub.status, 200);

  console.log(`Scenario 8 PASSED (seed=${seed}): readable sheets scored immediately, publish blocked (409) until 2 review sheets resolved, then all 4 scored & published.`);
}

async function runScenario14(pool: pg.Pool, seed: number) {
  await reqJson(`${DEPT_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${DEPT_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ deptId: "DEPT-A", down: false, secret: "sec-a" }) });
  await reqJson(`${DEPT_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ deptId: "DEPT-B", down: true, secret: "sec-b" }) });

  await reqJson(`${SCORING_URL}/departments`, {
    method: "POST",
    body: JSON.stringify({ deptId: "DEPT-A", name: "Revenue", webhookUrl: `${DEPT_SIM_URL}/webhook/DEPT-A`, secret: "sec-a" }),
  });
  await reqJson(`${SCORING_URL}/departments`, {
    method: "POST",
    body: JSON.stringify({ deptId: "DEPT-B", name: "Police", webhookUrl: `${DEPT_SIM_URL}/webhook/DEPT-B`, secret: "sec-b" }),
  });

  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"] } }),
  });
  const sheets = [
    { sheetId: `S14-${seed}-1`, applicantId: `C14-${seed}-1`, shiftId: "SHIFT-1", answers: { Q1: "A", Q2: "B" } },
    { sheetId: `S14-${seed}-2`, applicantId: `C14-${seed}-2`, shiftId: "SHIFT-2", answers: { Q1: "A", Q2: "X" } },
  ];
  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `U14-${seed}`, sheets, chunkSize: 512 }),
  });
  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks WHERE revision = 1`);
    return Number(rows[0].c) === 2;
  });

  const fix = await reqJson(`${SCORING_URL}/scoring/fix-normalisation`, {
    method: "POST",
    body: JSON.stringify({ shiftId: "SHIFT-1", adjustment: 3.5, reason: "Shift-1 SD correction" }),
  });
  assert.equal(fix.status, 200);
  assert.equal(fix.data.revision, 2);

  // Wait for DEPT-A delivery while DEPT-B fails (503)
  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM department_deliveries WHERE dept_id = 'DEPT-A' AND status = 'DELIVERED'`);
    return Number(rows[0].c) === 1;
  });

  // Bring DEPT-B back up and retry pending deliveries
  await reqJson(`${DEPT_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ deptId: "DEPT-B", down: false }) });
  await reqJson(`${SCORING_URL}/departments/deliver-pending`, { method: "POST" });

  const ctrl = await reqJson(`${DEPT_SIM_URL}/control`);
  assert.equal(ctrl.data.deliveries.length, 2);
  assert.ok(ctrl.data.deliveries.every((d: any) => d.verified === true));

  console.log(`Scenario 14 PASSED (seed=${seed}): shift-1 corrected (rev 2), DEPT-A verified immediately, offline DEPT-B caught up on recovery.`);
}

async function runScenario15(pool: pg.Pool, seed: number) {
  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"] } }),
  });

  const batch1 = [
    { sheetId: `S15-${seed}-ABS1`, applicantId: `C15-${seed}-ABS1`, answers: { Q1: "A", Q2: "B" } },
    { sheetId: `S15-${seed}-PRES`, applicantId: `C15-${seed}-PRES`, answers: { Q1: "A", Q2: "B" } },
  ];
  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `U15A-${seed}`, sheets: batch1, chunkSize: 512 }),
  });
  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks`);
    return Number(rows[0].c) === 2;
  });

  // Late offline attendance arrives marking ABS1 and ABS2 absent
  await reqJson(`${SCORING_URL}/attendance`, {
    method: "POST",
    body: JSON.stringify({
      records: [
        { applicantId: `C15-${seed}-ABS1`, centreId: "C1", status: "ABSENT" },
        { applicantId: `C15-${seed}-ABS2`, centreId: "C1", status: "ABSENT" },
        { applicantId: `C15-${seed}-PRES`, centreId: "C1", status: "PRESENT" },
      ],
    }),
  });

  // Upload ABS2 after attendance -> must be flagged and NOT scored
  await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({
      uploadId: `U15B-${seed}`,
      sheets: [{ sheetId: `S15-${seed}-ABS2`, applicantId: `C15-${seed}-ABS2`, answers: { Q1: "A", Q2: "B" } }],
      chunkSize: 512,
    }),
  });
  await new Promise(r => setTimeout(r, 600));

  const abs2Marks = await pool.query(`SELECT * FROM marks WHERE sheet_id = $1`, [`S15-${seed}-ABS2`]);
  assert.equal(abs2Marks.rows.length, 0, "ABSENT candidate uploaded after attendance must not be scored");

  const flagged = await pool.query(`SELECT sheet_id FROM sheets WHERE flagged_reason = 'ABSENT_CONFLICT' ORDER BY sheet_id`);
  assert.equal(flagged.rows.length, 2);

  await reqJson(`${SCORING_URL}/exam/publish`, { method: "POST", body: JSON.stringify({ publishAt: new Date(Date.now() - 1000).toISOString() }) });
  const abs1Res = await reqJson(`${RESULTS_URL}/results/C15-${seed}-ABS1`);
  assert.equal(abs1Res.status, 404, "ABSENT candidate must not remain in published results");
  const presRes = await reqJson(`${RESULTS_URL}/results/C15-${seed}-PRES`);
  assert.equal(presRes.status, 200);

  console.log(`Scenario 15 PASSED (seed=${seed}): late ABSENT attendance flagged ABS1 & withdrew result, blocked scoring ABS2, kept PRES published.`);
}

async function runScenario17(pool: pg.Pool, seed: number) {
  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"] } }),
  });

  await pool.query(
    `INSERT INTO sheets (sheet_id, applicant_id, answers) VALUES
       ($1, $2, '{"Q1":"A","Q2":"B"}'::jsonb),
       ($3, $4, '{"Q1":"A","Q2":"X"}'::jsonb)`,
    [`S17-${seed}-V1`, `C17-${seed}-1`, `S17-${seed}-V2`, `C17-${seed}-2`]
  );

  // Emit both v1 and v2 event shapes onto stream:scoring side-by-side
  await reqJson(`${SCORING_URL}/scoring/emit-event`, {
    method: "POST",
    body: JSON.stringify({ version: 1, payload: { sheetId: `S17-${seed}-V1`, applicantId: `C17-${seed}-1` } }),
  });
  await reqJson(`${SCORING_URL}/scoring/emit-event`, {
    method: "POST",
    body: JSON.stringify({ version: 2, payload: { sheet: { id: `S17-${seed}-V2`, candidateId: `C17-${seed}-2` }, flags: { corrupt: false } } }),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks`);
    return Number(rows[0].c) === 2;
  });

  console.log(`Scenario 17 PASSED (seed=${seed}): v1 and v2 SheetScoreRequested event shapes processed side-by-side.`);
}

async function runScenario18(pool: pg.Pool, seed: number) {
  await reqJson(`${ALLOCATION_URL}/applicants`, {
    method: "POST",
    body: JSON.stringify({
      applicants: [
        { id: `M18-${seed}-1`, applicationTime: 1, districtPrefs: ["D1"], needsGroundFloor: false, dob: "1996-05-01" },
        { id: `M18-${seed}-2`, applicationTime: 2, districtPrefs: ["D1"], needsGroundFloor: false, dob: "1997-05-01" },
        { id: `M18-${seed}-3`, applicationTime: 3, districtPrefs: ["D1"], needsGroundFloor: false, dob: "1995-01-01" },
        { id: `M18-${seed}-4`, applicationTime: 4, districtPrefs: ["D1"], needsGroundFloor: false, dob: "1999-01-01" },
      ],
    }),
  });
  await reqJson(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"], Q3: ["C"], Q4: ["D"] } }),
  });

  // M18-1 & M18-2 tie on raw=2.75? Let's make M18-2 have fewer wrong answers, and M18-3 & M18-4 exact tie except DOB!
  const sheets = [
    { sheetId: `S18-${seed}-1`, applicantId: `M18-${seed}-1`, answers: { Q1: "A", Q2: "X", Q3: "X", Q4: "X" } }, // raw=0.25, wrong=3
    { sheetId: `S18-${seed}-2`, applicantId: `M18-${seed}-2`, answers: { Q1: "A", Q2: "B", Q3: "C", Q4: "D" } }, // raw=4, wrong=0
    { sheetId: `S18-${seed}-3`, applicantId: `M18-${seed}-3`, answers: { Q1: "A", Q2: "B", Q3: "X", Q4: "" } },  // raw=1.75, wrong=1, dob=1995
    { sheetId: `S18-${seed}-4`, applicantId: `M18-${seed}-4`, answers: { Q1: "A", Q2: "B", Q3: "X", Q4: "" } },  // raw=1.75, wrong=1, dob=1999
  ];
  await reqJson(`${SCAN_HUB_SIM_URL}/control`, { method: "POST", body: JSON.stringify({ reset: true }) });
  await reqJson(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    body: JSON.stringify({ uploadId: `U18-${seed}`, sheets, chunkSize: 512 }),
  });

  await waitUntil(async () => {
    const { rows } = await pool.query(`SELECT COUNT(*) AS c FROM marks`);
    return Number(rows[0].c) === 4;
  });

  const firstBuild = await reqJson(`${SCORING_URL}/merit/rebuild`, { method: "POST" });
  assert.equal(firstBuild.data.count, 4);
  // Check tie-breaker order: M18-2 (#1), M18-3 (#2, earlier DOB 1995), M18-4 (#3, 1999), M18-1 (#4)
  assert.deepEqual(
    firstBuild.data.merit.map((m: any) => m.applicantId),
    [`M18-${seed}-2`, `M18-${seed}-3`, `M18-${seed}-4`, `M18-${seed}-1`]
  );

  // Delete merit list and verify empty
  await reqJson(`${SCORING_URL}/merit`, { method: "DELETE" });
  const emptyMerit = await reqJson(`${SCORING_URL}/merit`);
  assert.equal(emptyMerit.data.merit.length, 0);

  // Rebuild from history and assert exact match
  const rebuilt = await reqJson(`${SCORING_URL}/merit/rebuild`, { method: "POST" });
  assert.deepEqual(rebuilt.data.merit, firstBuild.data.merit);

  console.log(`Scenario 18 PASSED (seed=${seed}): merit list deleted, rebuilt from history identically with exact tie-breakers.`);
}

async function main() {
  const arg = process.argv[2] ?? "all";
  const seedArg = Number(process.argv[3] ?? "42");
  const seed = Number.isFinite(seedArg) ? seedArg : 42;

  await checkHealth();

  const pool = new pg.Pool({ connectionString: DATABASE_URL });
  const redis = new Redis(REDIS_URL);

  const handlers: Record<number, (p: pg.Pool, s: number) => Promise<void>> = {
    1: runScenario1,
    2: runScenario2,
    3: runScenario3,
    4: runScenario4,
    5: runScenario5,
    6: runScenario6,
    7: runScenario7,
    8: runScenario8,
    9: runScenario9,
    10: runScenario10,
    11: runScenario11,
    12: runScenario12,
    13: runScenario13,
    14: runScenario14,
    15: runScenario15,
    16: runScenario16,
    17: runScenario17,
    18: runScenario18,
  };

  try {
    const scenarios =
      arg === "all"
        ? [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18]
        : [Number(arg)];
    for (const s of scenarios) {
      const fn = handlers[s];
      if (!fn) {
        throw new Error(`Scenario ${s} is not implemented. Implemented: ${Object.keys(handlers).join(", ")}`);
      }
      await resetDb(pool, redis);
      await fn(pool, seed);
    }
  } finally {
    await pool.end();
    await redis.quit();
  }
}

main().catch(err => {
  console.error("SCENARIO FAILED:", err);
  process.exit(1);
});
