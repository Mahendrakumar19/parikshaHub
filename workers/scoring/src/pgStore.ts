import { createHmac } from "node:crypto";
import type pg from "pg";
import type { Redis } from "ioredis";
import { enqueueOutbox, getCurrentTimeMs, getPool, setSimulatedTime, STREAMS, withTransaction } from "@parikshahub/shared";
import { computeNormalisedMap, scoreDetails } from "./rescore.js";

export class PgScoringStore {
  constructor(private pool: pg.Pool = getPool(), private redis?: Redis) {}

  setRedis(redis: Redis) {
    this.redis = redis;
  }

  async upsertAnswerKey(keyVersion: number, keyData: Record<string, string[]>): Promise<void> {
    await this.pool.query(
      `INSERT INTO answer_keys (key_version, key_data)
       VALUES ($1, $2::jsonb)
       ON CONFLICT (key_version) DO UPDATE SET key_data = EXCLUDED.key_data`,
      [keyVersion, JSON.stringify(keyData)]
    );
  }

  async syncReadModel(client: pg.PoolClient): Promise<void> {
    const { rows } = await client.query<{
      applicant_id: string;
      sheet_id: string;
      shift_id: string;
      raw: number;
      normalised: number | null;
      wrong_count: number;
      key_version: number;
      normalisation_version: number;
      revision: number;
      reason: string;
    }>(
      `SELECT DISTINCT ON (s.applicant_id)
         s.applicant_id, m.sheet_id, s.shift_id, m.raw, m.normalised, m.wrong_count,
         m.key_version, m.normalisation_version, m.revision, m.reason
       FROM sheets s
       JOIN marks m ON m.sheet_id = s.sheet_id
       WHERE s.flagged_reason IS NULL
       ORDER BY s.applicant_id, m.revision DESC`
    );

    for (const r of rows) {
      const histRes = await client.query<{
        revision: number;
        raw: number;
        normalised: number | null;
        key_version: number;
        normalisation_version: number;
        reason: string;
      }>(
        `SELECT revision, raw, normalised, key_version, normalisation_version, reason
         FROM marks WHERE sheet_id = $1 ORDER BY revision ASC`,
        [r.sheet_id]
      );

      const history = histRes.rows.map(h => ({
        revision: h.revision,
        raw: h.raw,
        normalised: h.normalised ?? h.raw,
        keyVersion: h.key_version,
        normalisationVersion: h.normalisation_version,
        reason: h.reason,
      }));

      await client.query(
        `INSERT INTO published_results (
           applicant_id, sheet_id, shift_id, raw, normalised, wrong_count,
           key_version, normalisation_version, revision, reason, revisions_history, updated_at
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, now())
         ON CONFLICT (applicant_id) DO UPDATE SET
           sheet_id = EXCLUDED.sheet_id,
           shift_id = EXCLUDED.shift_id,
           raw = EXCLUDED.raw,
           normalised = EXCLUDED.normalised,
           wrong_count = EXCLUDED.wrong_count,
           key_version = EXCLUDED.key_version,
           normalisation_version = EXCLUDED.normalisation_version,
           revision = EXCLUDED.revision,
           reason = EXCLUDED.reason,
           revisions_history = EXCLUDED.revisions_history,
           updated_at = now()`,
        [
          r.applicant_id,
          r.sheet_id,
          r.shift_id,
          r.raw,
          r.normalised ?? r.raw,
          r.wrong_count,
          r.key_version,
          r.normalisation_version,
          r.revision,
          r.reason,
          JSON.stringify(history),
        ]
      );

      if (this.redis) {
        await this.redis.set(
          `result:${r.applicant_id}`,
          JSON.stringify({
            applicantId: r.applicant_id,
            sheetId: r.sheet_id,
            shiftId: r.shift_id,
            raw: r.raw,
            normalised: r.normalised ?? r.raw,
            wrongCount: r.wrong_count,
            keyVersion: r.key_version,
            normalisationVersion: r.normalisation_version,
            revision: r.revision,
            reason: r.reason,
            revisions: history,
          })
        );
      }
    }
  }

  async scoreSheetInitial(sheetId: string, traceId?: string): Promise<boolean> {
    return withTransaction(async client => {
      const sheetRes = await client.query<{
        sheet_id: string;
        applicant_id: string;
        shift_id: string;
        answers: Record<string, string>;
        flagged_reason: string | null;
      }>(
        `SELECT sheet_id, applicant_id, shift_id, answers, flagged_reason FROM sheets WHERE sheet_id = $1`,
        [sheetId]
      );
      if (sheetRes.rows.length === 0) return false;
      const sheet = sheetRes.rows[0];

      // Scenario 15: Check attendance before scoring
      const attRes = await client.query<{ status: string }>(
        `SELECT status FROM attendance WHERE applicant_id = $1`,
        [sheet.applicant_id]
      );
      if (attRes.rows[0]?.status === "ABSENT") {
        await client.query(
          `UPDATE sheets SET flagged_reason = 'ABSENT_CONFLICT' WHERE sheet_id = $1`,
          [sheetId]
        );
        return false;
      }

      const keyRes = await client.query<{ key_version: number; key_data: Record<string, string[]> }>(
        `SELECT key_version, key_data FROM answer_keys ORDER BY key_version DESC LIMIT 1`
      );
      if (keyRes.rows.length === 0) {
        throw new Error("no answer key configured yet");
      }
      const latestKey = keyRes.rows[0];
      const { raw, wrongCount } = scoreDetails(sheet.answers, latestKey.key_data);

      const ins = await client.query(
        `INSERT INTO marks (sheet_id, raw, normalised, wrong_count, key_version, normalisation_version, revision, reason, trace_id)
         VALUES ($1, $2, $2, $3, $4, 1, 1, 'Initial scoring', $5)
         ON CONFLICT (sheet_id, revision) DO NOTHING
         RETURNING id`,
        [sheetId, raw, wrongCount, latestKey.key_version, traceId ?? null]
      );

      if (ins.rows.length > 0) {
        await this.syncReadModel(client);
      }
      return ins.rows.length > 0;
    });
  }

  async enqueueRescore(
    keyVersion: number,
    opts: { keyData?: Record<string, string[]>; reason?: string; simulateCrashAfter?: number } = {},
    traceId?: string
  ) {
    return withTransaction(async client => {
      if (opts.keyData) {
        await client.query(
          `INSERT INTO answer_keys (key_version, key_data)
           VALUES ($1, $2::jsonb)
           ON CONFLICT (key_version) DO UPDATE SET key_data = EXCLUDED.key_data`,
          [keyVersion, JSON.stringify(opts.keyData)]
        );
      }
      await enqueueOutbox(
        client,
        STREAMS.SCORING,
        "KeyRevised",
        {
          keyVersion,
          reason: opts.reason ?? `Revised answer key v${keyVersion}`,
          ...(typeof opts.simulateCrashAfter === "number"
            ? { simulateCrashAfter: opts.simulateCrashAfter }
            : {}),
        },
        traceId
      );
      return { enqueued: true, keyVersion };
    });
  }

  async rescoreAllForKeyVersion(
    keyVersion: number,
    opts: { reason?: string; simulateCrashAfter?: number; attempt?: number; traceId?: string } = {}
  ): Promise<{ updated: number; normVersion: number }> {
    const keyRes = await this.pool.query<{ key_data: Record<string, string[]> }>(
      `SELECT key_data FROM answer_keys WHERE key_version = $1`,
      [keyVersion]
    );
    if (keyRes.rows.length === 0) throw new Error(`answer key v${keyVersion} not found`);
    const newKey = keyRes.rows[0].key_data;
    const reason = opts.reason ?? `Revised answer key v${keyVersion}`;

    const latestMarks = await this.pool.query<{
      sheet_id: string;
      shift_id: string;
      answers: Record<string, string>;
      raw: number;
      wrong_count: number;
      key_version: number;
      revision: number;
    }>(
      `SELECT DISTINCT ON (s.sheet_id)
         s.sheet_id, s.shift_id, s.answers, m.raw, m.wrong_count, m.key_version, m.revision
       FROM sheets s
       JOIN marks m ON m.sheet_id = s.sheet_id
       WHERE s.flagged_reason IS NULL
       ORDER BY s.sheet_id, m.revision DESC`
    );

    const unscored = await this.pool.query<{
      sheet_id: string;
      shift_id: string;
      answers: Record<string, string>;
    }>(
      `SELECT s.sheet_id, s.shift_id, s.answers
       FROM sheets s
       LEFT JOIN marks m ON m.sheet_id = s.sheet_id
       WHERE m.id IS NULL AND s.flagged_reason IS NULL
       ORDER BY s.sheet_id`
    );

    const candidates: { sheetId: string; shiftId: string; raw: number; wrongCount: number; revision: number }[] = [];
    const allForNorm: { sheetId: string; shiftId: string; raw: number }[] = [];

    for (const u of unscored.rows) {
      const det = scoreDetails(u.answers, newKey);
      candidates.push({ sheetId: u.sheet_id, shiftId: u.shift_id, raw: det.raw, wrongCount: det.wrongCount, revision: 1 });
      allForNorm.push({ sheetId: u.sheet_id, shiftId: u.shift_id, raw: det.raw });
    }
    for (const row of latestMarks.rows) {
      const det = scoreDetails(row.answers, newKey);
      if (row.key_version !== keyVersion && det.raw !== Number(row.raw)) {
        candidates.push({
          sheetId: row.sheet_id,
          shiftId: row.shift_id,
          raw: det.raw,
          wrongCount: det.wrongCount,
          revision: row.revision + 1,
        });
        allForNorm.push({ sheetId: row.sheet_id, shiftId: row.shift_id, raw: det.raw });
      } else {
        allForNorm.push({ sheetId: row.sheet_id, shiftId: row.shift_id, raw: Number(row.raw) });
      }
    }

    const normMap = computeNormalisedMap(allForNorm);
    let updated = 0;

    for (let i = 0; i < candidates.length; i++) {
      if (
        opts.simulateCrashAfter !== undefined &&
        (opts.attempt ?? 0) === 0 &&
        i >= opts.simulateCrashAfter
      ) {
        throw new Error(`simulated scoring worker crash after ${i} sheets`);
      }

      const ns = candidates[i];
      const res = await this.pool.query(
        `INSERT INTO marks (sheet_id, raw, normalised, wrong_count, key_version, normalisation_version, revision, reason, trace_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         ON CONFLICT (sheet_id, revision) DO NOTHING
         RETURNING id`,
        [
          ns.sheetId,
          ns.raw,
          normMap.get(ns.sheetId) ?? ns.raw,
          ns.wrongCount,
          keyVersion,
          keyVersion,
          ns.revision,
          reason,
          opts.traceId ?? null,
        ]
      );
      if (res.rows.length > 0) updated++;
    }

    await withTransaction(async client => {
      await this.syncReadModel(client);
      await enqueueOutbox(
        client,
        STREAMS.SCORING,
        "RescoreCompleted",
        { keyVersion, normVersion: keyVersion, updated, reason },
        opts.traceId
      );
    });

    return { updated, normVersion: keyVersion };
  }

  // Scenario 8: Manual review queue
  async getReviewQueue() {
    const { rows } = await this.pool.query(
      `SELECT sheet_id, applicant_id, shift_id, batch_upload_id, raw_image_key, reason, status, created_at
       FROM manual_review_sheets ORDER BY created_at ASC`
    );
    return rows;
  }

  async resolveReviewSheet(sheetId: string, answers: Record<string, string>, traceId?: string) {
    return withTransaction(async client => {
      const res = await client.query<{
        sheet_id: string;
        applicant_id: string;
        shift_id: string;
        batch_upload_id: string | null;
      }>(
        `UPDATE manual_review_sheets
         SET status = 'RESOLVED', resolved_answers = $2::jsonb, resolved_at = now()
         WHERE sheet_id = $1
         RETURNING sheet_id, applicant_id, shift_id, batch_upload_id`,
        [sheetId, JSON.stringify(answers)]
      );
      if (res.rows.length === 0) throw new Error(`review sheet ${sheetId} not found`);
      const r = res.rows[0];
      await client.query(
        `INSERT INTO sheets (sheet_id, applicant_id, batch_upload_id, shift_id, answers)
         VALUES ($1, $2, $3, $4, $5::jsonb)
         ON CONFLICT (sheet_id) DO UPDATE SET answers = EXCLUDED.answers`,
        [r.sheet_id, r.applicant_id, r.batch_upload_id, r.shift_id, JSON.stringify(answers)]
      );
      await enqueueOutbox(
        client,
        STREAMS.SCORING,
        "SheetScoreRequested",
        { sheetId: r.sheet_id, applicantId: r.applicant_id, uploadId: r.batch_upload_id },
        traceId
      );
      return { resolved: true, sheetId };
    });
  }

  async getReadiness() {
    const revRes = await this.pool.query<{ c: string }>(
      `SELECT COUNT(*) AS c FROM manual_review_sheets WHERE status = 'PENDING'`
    );
    const unRes = await this.pool.query<{ c: string }>(
      `SELECT COUNT(*) AS c
       FROM sheets s LEFT JOIN marks m ON m.sheet_id = s.sheet_id
       WHERE m.id IS NULL AND s.flagged_reason IS NULL`
    );
    const pendingManualReview = Number(revRes.rows[0].c);
    const unscoredSheets = Number(unRes.rows[0].c);
    return {
      pendingManualReview,
      unscoredSheets,
      readyToPublish: pendingManualReview === 0 && unscoredSheets === 0,
    };
  }

  // Scenario 15: Offline centre attendance (may arrive late / out of order)
  async ingestAttendance(
    records: { applicantId: string; centreId: string; shiftId?: string; status: "PRESENT" | "ABSENT" }[]
  ) {
    return withTransaction(async client => {
      let flaggedSheets = 0;
      for (const rec of records) {
        await client.query(
          `INSERT INTO attendance (applicant_id, centre_id, shift_id, status)
           VALUES ($1, $2, $3, $4)
           ON CONFLICT (applicant_id) DO UPDATE SET
             centre_id = EXCLUDED.centre_id,
             shift_id = EXCLUDED.shift_id,
             status = EXCLUDED.status,
             recorded_at = now()`,
          [rec.applicantId, rec.centreId, rec.shiftId ?? "SHIFT-1", rec.status]
        );
        if (rec.status === "ABSENT") {
          const fl = await client.query(
            `UPDATE sheets SET flagged_reason = 'ABSENT_CONFLICT'
             WHERE applicant_id = $1 AND flagged_reason IS NULL
             RETURNING sheet_id`,
            [rec.applicantId]
          );
          flaggedSheets += fl.rows.length;
          await client.query(`DELETE FROM published_results WHERE applicant_id = $1`, [rec.applicantId]);
          if (this.redis) await this.redis.del(`result:${rec.applicantId}`);
        }
      }
      return { recorded: records.length, flaggedSheets };
    });
  }

  // Scenario 18: Rebuildable merit list (normalised DESC, wrong_count ASC, dob ASC, applicant_id ASC)
  async rebuildMeritList() {
    return withTransaction(async client => {
      const { rows } = await client.query<{
        applicant_id: string;
        shift_id: string;
        normalised: number;
        wrong_count: number;
        dob: string;
        revision: number;
      }>(
        `SELECT DISTINCT ON (s.applicant_id)
           s.applicant_id, s.shift_id, COALESCE(m.normalised, m.raw) AS normalised,
           m.wrong_count, COALESCE(ap.dob, '1998-01-01') AS dob, m.revision
         FROM sheets s
         JOIN marks m ON m.sheet_id = s.sheet_id
         LEFT JOIN applicants ap ON ap.id = s.applicant_id
         WHERE s.flagged_reason IS NULL
         ORDER BY s.applicant_id, m.revision DESC`
      );

      const sorted = [...rows].sort((a, b) => {
        if (b.normalised !== a.normalised) return b.normalised - a.normalised;
        if (a.wrong_count !== b.wrong_count) return a.wrong_count - b.wrong_count;
        const dobCmp = a.dob.localeCompare(b.dob);
        if (dobCmp !== 0) return dobCmp;
        return a.applicant_id.localeCompare(b.applicant_id);
      });

      await client.query(`DELETE FROM merit_list`);
      for (let i = 0; i < sorted.length; i++) {
        const r = sorted[i];
        await client.query(
          `INSERT INTO merit_list (rank, applicant_id, shift_id, normalised, wrong_count, dob, revision)
           VALUES ($1, $2, $3, $4, $5, $6, $7)`,
          [i + 1, r.applicant_id, r.shift_id, r.normalised, r.wrong_count, r.dob, r.revision]
        );
      }
      return this.getMeritList(client);
    });
  }

  async deleteMeritList() {
    await this.pool.query(`DELETE FROM merit_list`);
    return { deleted: true };
  }

  async getMeritList(client?: pg.PoolClient) {
    const q = client ?? this.pool;
    const { rows } = await q.query(
      `SELECT rank, applicant_id AS "applicantId", shift_id AS "shiftId",
              normalised, wrong_count AS "wrongCount", dob, revision
       FROM merit_list ORDER BY rank ASC`
    );
    return rows;
  }

  // Scenario 14: Register department, fix shift normalisation, sign & deliver webhooks
  async registerDepartment(deptId: string, name: string, webhookUrl: string, secret: string) {
    await this.pool.query(
      `INSERT INTO departments (dept_id, name, webhook_url, secret)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (dept_id) DO UPDATE SET name = EXCLUDED.name, webhook_url = EXCLUDED.webhook_url, secret = EXCLUDED.secret`,
      [deptId, name, webhookUrl, secret]
    );
  }

  async fixShiftNormalisation(shiftId: string, adjustment: number, reason: string, traceId?: string) {
    const revData = await withTransaction(async client => {
      const latestMarks = await client.query<{
        sheet_id: string;
        shift_id: string;
        raw: number;
        normalised: number | null;
        wrong_count: number;
        key_version: number;
        normalisation_version: number;
        revision: number;
      }>(
        `SELECT DISTINCT ON (s.sheet_id)
           s.sheet_id, s.shift_id, m.raw, m.normalised, m.wrong_count,
           m.key_version, m.normalisation_version, m.revision
         FROM sheets s
         JOIN marks m ON m.sheet_id = s.sheet_id
         WHERE s.flagged_reason IS NULL
         ORDER BY s.sheet_id, m.revision DESC`
      );

      let newRev = 2;
      for (const m of latestMarks.rows) {
        if (m.shift_id !== shiftId) continue;
        const nextNorm = Number(((m.normalised ?? m.raw) + adjustment).toFixed(2));
        newRev = m.revision + 1;
        await client.query(
          `INSERT INTO marks (sheet_id, raw, normalised, wrong_count, key_version, normalisation_version, revision, reason, trace_id)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
           ON CONFLICT (sheet_id, revision) DO NOTHING`,
          [
            m.sheet_id,
            m.raw,
            nextNorm,
            m.wrong_count,
            m.key_version,
            m.normalisation_version + 1,
            newRev,
            reason,
            traceId ?? null,
          ]
        );
      }

      await this.syncReadModel(client);
      return { newRev };
    });

    const merit = await this.rebuildMeritList();
    const depts = await this.pool.query<{ dept_id: string; webhook_url: string; secret: string }>(
      `SELECT dept_id, webhook_url, secret FROM departments ORDER BY dept_id`
    );

    for (const d of depts.rows) {
      const bodyObj = { deptId: d.dept_id, revision: revData.newRev, reason, merit };
      const rawJson = JSON.stringify(bodyObj);
      await this.pool.query(
        `INSERT INTO department_deliveries (dept_id, revision, payload, signature, status)
         VALUES ($1, $2, $3::jsonb, 'pending-sign', 'PENDING')
         ON CONFLICT (dept_id, revision) DO NOTHING`,
        [d.dept_id, revData.newRev, rawJson]
      );
      await this.pool.query(
        `INSERT INTO outbox (stream, event_type, payload, trace_id)
         VALUES ($1, 'DepartmentNotify', $2::jsonb, $3)`,
        [STREAMS.DEPARTMENT_WEBHOOKS, JSON.stringify({ deptId: d.dept_id, revision: revData.newRev }), traceId ?? null]
      );
    }

    return { revision: revData.newRev, meritCount: merit.length, departmentsQueued: depts.rows.length };
  }

  async deliverPendingWebhooks(): Promise<{ delivered: number; failed: number }> {
    const { rows } = await this.pool.query<{
      id: string;
      dept_id: string;
      revision: number;
      payload: unknown;
      webhook_url: string;
      secret: string;
    }>(
      `SELECT dd.id, dd.dept_id, dd.revision, dd.payload, d.webhook_url, d.secret
       FROM department_deliveries dd
       JOIN departments d ON d.dept_id = dd.dept_id
       WHERE dd.status != 'DELIVERED'
       ORDER BY dd.id ASC`
    );

    let delivered = 0;
    let failed = 0;
    for (const row of rows) {
      const rawBody = JSON.stringify(row.payload);
      const signature = createHmac("sha256", row.secret).update(rawBody).digest("hex");
      try {
        const res = await fetch(row.webhook_url, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-parikshahub-signature": signature,
          },
          body: rawBody,
        });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        await this.pool.query(
          `UPDATE department_deliveries
           SET status = 'DELIVERED', signature = $2, attempts = attempts + 1, delivered_at = now(), last_error = NULL
           WHERE id = $1`,
          [row.id, signature]
        );
        delivered++;
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        await this.pool.query(
          `UPDATE department_deliveries
           SET status = 'FAILED', signature = $2, attempts = attempts + 1, last_error = $3
           WHERE id = $1`,
          [row.id, signature, msg]
        );
        failed++;
      }
    }
    return { delivered, failed };
  }

  async recordDlqAlert(stream: string, eventType: string, payload: unknown, error: string, traceId?: string) {
    await this.pool.query(
      `INSERT INTO dlq_alerts (stream, event_type, payload, error, trace_id)
       VALUES ($1, $2, $3::jsonb, $4, $5)`,
      [stream, eventType, JSON.stringify(payload), error, traceId ?? null]
    );
  }

  async getAlerts() {
    const { rows } = await this.pool.query(
      `SELECT id, stream, event_type, payload, error, trace_id, created_at
       FROM dlq_alerts ORDER BY id DESC LIMIT 100`
    );
    return rows;
  }

  async setPublishAt(publishAtIso: string): Promise<void> {
    await this.pool.query(
      `INSERT INTO exam_settings (key, value, updated_at)
       VALUES ('publish_at', $1::jsonb, now())
       ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
      [JSON.stringify({ publishAt: publishAtIso })]
    );
    if (this.redis) {
      await this.redis.set("exam:publish_at", publishAtIso);
    }
  }

  async setClock(nowIso: string | null): Promise<void> {
    await setSimulatedTime(nowIso, this.pool);
    if (this.redis) {
      if (nowIso) await this.redis.set("exam:simulated_now", nowIso);
      else await this.redis.del("exam:simulated_now");
    }
  }

  async getResultForApplicant(applicantId: string) {
    const pubRes = await this.pool.query<{ value: { publishAt?: string } }>(
      `SELECT value FROM exam_settings WHERE key = 'publish_at'`
    );
    const publishAt = pubRes.rows[0]?.value?.publishAt;
    const nowMs = await getCurrentTimeMs(this.pool);
    if (!publishAt || new Date(publishAt).getTime() > nowMs) {
      return { published: false as const, publishAt: publishAt ?? null };
    }

    const { rows } = await this.pool.query<{
      applicant_id: string;
      sheet_id: string;
      shift_id: string;
      raw: number;
      normalised: number;
      wrong_count: number;
      key_version: number;
      normalisation_version: number;
      revision: number;
      reason: string;
      revisions_history: unknown[];
      updated_at: string;
    }>(
      `SELECT applicant_id, sheet_id, shift_id, raw, normalised, wrong_count, key_version,
              normalisation_version, revision, reason, revisions_history, updated_at
       FROM published_results
       WHERE applicant_id = $1`,
      [applicantId]
    );

    if (rows.length === 0) return { published: true as const, result: null };
    const r = rows[0];
    return {
      published: true as const,
      result: {
        applicantId: r.applicant_id,
        sheetId: r.sheet_id,
        shiftId: r.shift_id,
        raw: r.raw,
        normalised: r.normalised,
        wrongCount: r.wrong_count,
        keyVersion: r.key_version,
        normalisationVersion: r.normalisation_version,
        revision: r.revision,
        reason: r.reason,
        revisions: r.revisions_history,
        updatedAt: r.updated_at,
      },
    };
  }
}
