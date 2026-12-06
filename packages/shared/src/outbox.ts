import type pg from "pg";
import type { Redis } from "ioredis";
import { getPool } from "./db.js";
import { publishStreamMessage } from "./streams.js";

export async function enqueueOutbox(
  client: pg.PoolClient,
  stream: string,
  eventType: string,
  payload: Record<string, unknown>,
  traceId?: string
): Promise<number> {
  const { rows } = await client.query<{ id: string }>(
    `INSERT INTO outbox (stream, event_type, payload, trace_id)
     VALUES ($1, $2, $3::jsonb, $4)
     RETURNING id`,
    [stream, eventType, JSON.stringify(payload), traceId ?? null]
  );
  return Number(rows[0].id);
}

export async function flushOutboxOnce(redis: Redis, pool: pg.Pool = getPool(), batchSize = 50): Promise<number> {
  const client = await pool.connect();
  let published = 0;
  try {
    await client.query("BEGIN");
    const { rows } = await client.query<{
      id: string;
      stream: string;
      event_type: string;
      payload: Record<string, unknown>;
      trace_id: string | null;
    }>(
      `SELECT id, stream, event_type, payload, trace_id
       FROM outbox
       WHERE published_at IS NULL
       ORDER BY id ASC
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [batchSize]
    );

    for (const row of rows) {
      await publishStreamMessage(redis, row.stream, row.event_type, row.payload, row.trace_id ?? undefined);
      await client.query("UPDATE outbox SET published_at = now() WHERE id = $1", [row.id]);
      published++;
    }
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
  return published;
}

export function startOutboxRelay(redis: Redis, intervalMs = 200): () => void {
  let stopped = false;
  let running = false;
  const timer = setInterval(async () => {
    if (stopped || running) return;
    running = true;
    try {
      await flushOutboxOnce(redis);
    } catch (err) {
      console.error("[outbox-relay] error:", err);
    } finally {
      running = false;
    }
  }, intervalMs);

  return () => {
    stopped = true;
    clearInterval(timer);
  };
}
