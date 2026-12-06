import type pg from "pg";
import { enqueueOutbox, getPool, STREAMS, withTransaction } from "@parikshahub/shared";
import { score } from "./rescore.js";

export class PgScoringStore {
  constructor(private pool: pg.Pool = getPool()) {}

  async upsertAnswerKey(keyVersion: number, keyData: Record<string, string[]>): Promise<void> {
    await this.pool.query(
      `INSERT INTO answer_keys (key_version, key_data)
       VALUES ($1, $2::jsonb)
       ON CONFLICT (key_version) DO UPDATE SET key_data = EXCLUDED.key_data`,
      [keyVersion, JSON.stringify(keyData)]
    );
  }

  async scoreSheetInitial(sheetId: string, traceId?: string): Promise<boolean> {
    return withTransaction(async client => {
      const sheetRes = await client.query<{ sheet_id: string; applicant_id: string; answers: Record<string, string> }>(
        `SELECT sheet_id, applicant_id, answers FROM sheets WHERE sheet_id = $1`,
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

      // Unique (sheet_id, revision) ensures no sheet is scored twice at revision 1
      const ins = await client.query(
        `INSERT INTO marks (sheet_id, raw, normalised, key_version, normalisation_version, revision, trace_id)
         VALUES ($1, $2, $2, $3, 1, 1, $4)
         ON CONFLICT (sheet_id, revision) DO NOTHING
         RETURNING id`,
        [sheetId, raw, latestKey.key_version, traceId ?? null]
      );
      return ins.rows.length > 0;
    });
  }

  async enqueueRescore(keyVersion: number, keyData?: Record<string, string[]>, traceId?: string) {
    return withTransaction(async client => {
      if (keyData) {
        await client.query(
          `INSERT INTO answer_keys (key_version, key_data)
           VALUES ($1, $2::jsonb)
           ON CONFLICT (key_version) DO UPDATE SET key_data = EXCLUDED.key_data`,
          [keyVersion, JSON.stringify(keyData)]
        );
      }
      await enqueueOutbox(client, STREAMS.SCORING, "KeyRevised", { keyVersion }, traceId);
      return { enqueued: true, keyVersion };
    });
  }

  async rescoreAllForKeyVersion(keyVersion: number, traceId?: string): Promise<{ updated: number; normVersion: number }> {
    return withTransaction(async client => {
      const keyRes = await client.query<{ key_data: Record<string, string[]> }>(
        `SELECT key_data FROM answer_keys WHERE key_version = $1`,
        [keyVersion]
      );
      if (keyRes.rows.length === 0) throw new Error(`answer key v${keyVersion} not found`);
      const newKey = keyRes.rows[0].key_data;

      // Latest mark per sheet
      const latestMarks = await client.query<{
        sheet_id: string;
        answers: Record<string, string>;
        raw: number;
        revision: number;
      }>(
        `SELECT DISTINCT ON (s.sheet_id)
           s.sheet_id, s.answers, m.raw, m.revision
         FROM sheets s
         JOIN marks m ON m.sheet_id = s.sheet_id
         ORDER BY s.sheet_id, m.revision DESC`
      );

      // Score any unscored sheets too at revision 1, and rescore affected sheets at revision + 1
      const unscored = await client.query<{ sheet_id: string; answers: Record<string, string> }>(
        `SELECT s.sheet_id, s.answers
         FROM sheets s
         LEFT JOIN marks m ON m.sheet_id = s.sheet_id
         WHERE m.id IS NULL`
      );

      const newScores: { sheetId: string; raw: number; revision: number }[] = [];
      for (const u of unscored.rows) {
        newScores.push({ sheetId: u.sheet_id, raw: score(u.answers, newKey), revision: 1 });
      }
      for (const row of latestMarks.rows) {
        const nextRaw = score(row.answers, newKey);
        if (nextRaw !== Number(row.raw)) {
          newScores.push({ sheetId: row.sheet_id, raw: nextRaw, revision: row.revision + 1 });
        }
      }

      // Recompute simple cohort normalisation (min-max to [0, 100])
      const allLatestRaws = new Map<string, number>();
      for (const row of latestMarks.rows) allLatestRaws.set(row.sheet_id, Number(row.raw));
      for (const ns of newScores) allLatestRaws.set(ns.sheetId, ns.raw);

      const values = [...allLatestRaws.values()];
      const min = values.length ? Math.min(...values) : 0;
      const max = values.length ? Math.max(...values) : 0;
      const norm = (r: number) => (max === min ? 100 : Number((((r - min) / (max - min)) * 100).toFixed(4)));

      let updated = 0;
      for (const ns of newScores) {
        const res = await client.query(
          `INSERT INTO marks (sheet_id, raw, normalised, key_version, normalisation_version, revision, trace_id)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           ON CONFLICT (sheet_id, revision) DO NOTHING
           RETURNING id`,
          [ns.sheetId, ns.raw, norm(ns.raw), keyVersion, keyVersion, ns.revision, traceId ?? null]
        );
        if (res.rows.length > 0) updated++;
      }

      await enqueueOutbox(
        client,
        STREAMS.SCORING,
        "RescoreCompleted",
        { keyVersion, normVersion: keyVersion, updated },
        traceId
      );

      return { updated, normVersion: keyVersion };
    });
  }

  async setPublishAt(publishAtIso: string): Promise<void> {
    await this.pool.query(
      `INSERT INTO exam_settings (key, value, updated_at)
       VALUES ('publish_at', $1::jsonb, now())
       ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
      [JSON.stringify({ publishAt: publishAtIso })]
    );
  }

  async getResultForApplicant(applicantId: string) {
    const pubRes = await this.pool.query<{ value: { publishAt?: string } }>(
      `SELECT value FROM exam_settings WHERE key = 'publish_at'`
    );
    const publishAt = pubRes.rows[0]?.value?.publishAt;
    if (!publishAt || new Date(publishAt).getTime() > Date.now()) {
      return { published: false as const, publishAt: publishAt ?? null };
    }

    const { rows } = await this.pool.query<{
      applicant_id: string;
      sheet_id: string;
      raw: number;
      normalised: number | null;
      key_version: number;
      normalisation_version: number;
      revision: number;
      created_at: string;
    }>(
      `SELECT s.applicant_id, m.sheet_id, m.raw, m.normalised, m.key_version, m.normalisation_version, m.revision, m.created_at
       FROM sheets s
       JOIN marks m ON m.sheet_id = s.sheet_id
       WHERE s.applicant_id = $1
       ORDER BY m.revision DESC
       LIMIT 1`,
      [applicantId]
    );

    if (rows.length === 0) return { published: true as const, result: null };
    const r = rows[0];
    return {
      published: true as const,
      result: {
        applicantId: r.applicant_id,
        sheetId: r.sheet_id,
        raw: r.raw,
        normalised: r.normalised,
        keyVersion: r.key_version,
        normalisationVersion: r.normalisation_version,
        revision: r.revision,
        createdAt: r.created_at,
      },
    };
  }
}
