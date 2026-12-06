import type pg from "pg";
import { getPool } from "./db.js";

/**
 * Returns the system clock time in epoch ms, respecting an optional
 * `exam_settings` override (`key = 'simulated_now'`) so deadlines and
 * result publication times can be tested deterministically without waiting.
 */
export async function getCurrentTimeMs(pool: pg.Pool = getPool()): Promise<number> {
  const { rows } = await pool.query<{ value: { now?: string } }>(
    `SELECT value FROM exam_settings WHERE key = 'simulated_now'`
  );
  const override = rows[0]?.value?.now;
  if (override) {
    const parsed = new Date(override).getTime();
    if (Number.isFinite(parsed)) return parsed;
  }
  return Date.now();
}

export async function setSimulatedTime(nowIso: string | null, pool: pg.Pool = getPool()): Promise<void> {
  if (!nowIso) {
    await pool.query(`DELETE FROM exam_settings WHERE key = 'simulated_now'`);
    return;
  }
  await pool.query(
    `INSERT INTO exam_settings (key, value, updated_at)
     VALUES ('simulated_now', $1::jsonb, now())
     ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
    [JSON.stringify({ now: nowIso })]
  );
}
