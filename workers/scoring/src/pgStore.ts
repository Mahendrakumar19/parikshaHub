import type pg from "pg";
import type { Redis } from "ioredis";
import { enqueueOutbox, getCurrentTimeMs, getPool, setSimulatedTime, STREAMS, withTransaction } from "@parikshahub/shared";
import { computeNormalisedMap, score } from "./rescore.js";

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
      key_version: number;
      normalisation_version: number;
      revision: number;
      reason: string;
    }>(
      `SELECT DISTINCT ON (s.applicant_id)
         s.applicant_id, m.sheet_id, s.shift_id, m.raw, m.normalised,
         m.key_version, m.normalisation_version, m.revision, m.reason
       FROM sheets s
       JOIN marks m ON m.sheet_id = s.sheet_id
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
           applicant_id, sheet_id, shift_id, raw, normalised,
           key_version, normalisation_version, revision, reason, revisions_history, updated_at
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, now())
         ON CONFLICT (applicant_id) DO UPDATE SET
           sheet_id = EXCLUDED.sheet_id,
           shift_id = EXCLUDED.shift_id,
           raw = EXCLUDED.raw,
           normalised = EXCLUDED.normalised,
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
      }>(
        `SELECT sheet_id, applicant_id, shift_id, answers FROM sheets WHERE sheet_id = $1`,
        [sheetId]
      );
      if (sheetRes.rows.length === 0) return false;

      const keyRes = await client.query<{ key_version: number; key_data: Record<string, string[]> }>(
        `SELECT key_version, key_data FROM answer_keys ORDER BY key_version DESC LIMIT 1`
      );
      if (keyRes.rows.length === 0) {
        throw new Error("no answer key configured yet");
      }
      const latestKey = keyRes.rows[0];
      const raw = score(sheetRes.rows[0].answers, latestKey.key_data);

      const ins = await client.query(
        `INSERT INTO marks (sheet_id, raw, normalised, key_version, normalisation_version, revision, reason, trace_id)
         VALUES ($1, $2, $2, $3, 1, 1, 'Initial scoring', $4)
         ON CONFLICT (sheet_id, revision) DO NOTHING
         RETURNING id`,
        [sheetId, raw, latestKey.key_version, traceId ?? null]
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
      key_version: number;
      revision: number;
    }>(
      `SELECT DISTINCT ON (s.sheet_id)
         s.sheet_id, s.shift_id, s.answers, m.raw, m.key_version, m.revision
       FROM sheets s
       JOIN marks m ON m.sheet_id = s.sheet_id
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
       WHERE m.id IS NULL
       ORDER BY s.sheet_id`
    );

    const candidates: { sheetId: string; shiftId: string; raw: number; revision: number }[] = [];
    const allForNorm: { sheetId: string; shiftId: string; raw: number }[] = [];

    for (const u of unscored.rows) {
      const r = score(u.answers, newKey);
      candidates.push({ sheetId: u.sheet_id, shiftId: u.shift_id, raw: r, revision: 1 });
      allForNorm.push({ sheetId: u.sheet_id, shiftId: u.shift_id, raw: r });
    }
    for (const row of latestMarks.rows) {
      const nextRaw = score(row.answers, newKey);
      // Skip if this keyVersion already produced this exact revision (resume-safe!)
      if (row.key_version !== keyVersion && nextRaw !== Number(row.raw)) {
        candidates.push({
          sheetId: row.sheet_id,
          shiftId: row.shift_id,
          raw: nextRaw,
          revision: row.revision + 1,
        });
        allForNorm.push({ sheetId: row.sheet_id, shiftId: row.shift_id, raw: nextRaw });
      } else {
        allForNorm.push({ sheetId: row.sheet_id, shiftId: row.shift_id, raw: Number(row.raw) });
      }
    }

    const normMap = computeNormalisedMap(allForNorm);
    let updated = 0;

    // Insert per-sheet so a mid-batch crash preserves already-completed rows and resumes cleanly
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
        `INSERT INTO marks (sheet_id, raw, normalised, key_version, normalisation_version, revision, reason, trace_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (sheet_id, revision) DO NOTHING
         RETURNING id`,
        [
          ns.sheetId,
          ns.raw,
          normMap.get(ns.sheetId) ?? ns.raw,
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
      key_version: number;
      normalisation_version: number;
      revision: number;
      reason: string;
      revisions_history: unknown[];
      updated_at: string;
    }>(
      `SELECT applicant_id, sheet_id, shift_id, raw, normalised, key_version,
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
