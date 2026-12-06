import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";

export const STREAMS = {
  PAYMENT_EVENTS: "stream:payment-events",
  ALLOCATION_EVENTS: "stream:allocation-events",
  ADMIT_CARD_PRIORITY: "stream:admit-card:priority",
  ADMIT_CARD_BULK: "stream:admit-card:bulk",
  SCAN_INGEST: "stream:scan-ingest",
  SCORING: "stream:scoring",
  NOTIFICATIONS: "stream:notifications",
  DEPARTMENT_WEBHOOKS: "stream:department-webhooks",
} as const;

export function dlqStream(stream: string): string {
  return `dlq:${stream}`;
}

export function createRedisClient(): Redis {
  const url = process.env.REDIS_URL ?? "redis://localhost:6379";
  return new Redis(url, { maxRetriesPerRequest: null });
}

const streamsSupportCache = new WeakMap<object, boolean>();

export async function supportsRedisStreams(redis: Redis): Promise<boolean> {
  const cached = streamsSupportCache.get(redis);
  if (cached !== undefined) return cached;

  // MockRedis in unit tests defines xgroup/xreadgroup directly without info()
  if (typeof (redis as unknown as { info?: unknown }).info !== "function") {
    streamsSupportCache.set(redis, true);
    return true;
  }

  try {
    const info = await redis.info("server");
    const match = info.match(/redis_version:(\d+)\./);
    const major = match ? Number(match[1]) : 0;
    const supported = major >= 5;
    streamsSupportCache.set(redis, supported);
    return supported;
  } catch {
    streamsSupportCache.set(redis, true);
    return true;
  }
}

export async function ensureConsumerGroup(redis: Redis, stream: string, group: string): Promise<void> {
  if (!(await supportsRedisStreams(redis))) return;
  try {
    await redis.xgroup("CREATE", stream, group, "0", "MKSTREAM");
  } catch (err: unknown) {
    const msg = err instanceof Error ? err.message : String(err);
    if (!msg.includes("BUSYGROUP")) throw err;
  }
}

export interface StreamEnvelope {
  id: string;
  stream: string;
  eventType: string;
  version: number;
  payload: Record<string, unknown>;
  traceId: string;
  attempt: number;
}

export async function publishStreamMessage(
  redis: Redis,
  stream: string,
  eventType: string,
  payload: Record<string, unknown>,
  traceId = "no-trace",
  attempt = 0,
  version = 1
): Promise<string> {
  if (await supportsRedisStreams(redis)) {
    const id = await redis.xadd(
      stream,
      "*",
      "eventType",
      eventType,
      "version",
      String(version),
      "payload",
      JSON.stringify(payload),
      "traceId",
      traceId,
      "attempt",
      String(attempt)
    );
    return id ?? "";
  }

  const id = randomUUID();
  await redis.lpush(
    `list:${stream}`,
    JSON.stringify({ id, eventType, version, payload, traceId, attempt })
  );
  return id;
}

function parseFields(fields: string[]): Omit<StreamEnvelope, "id" | "stream"> {
  const map: Record<string, string> = {};
  for (let i = 0; i < fields.length; i += 2) {
    map[fields[i]] = fields[i + 1];
  }
  return {
    eventType: map.eventType ?? "unknown",
    version: Number(map.version ?? "1"),
    payload: map.payload ? JSON.parse(map.payload) : {},
    traceId: map.traceId ?? "no-trace",
    attempt: Number(map.attempt ?? "0"),
  };
}

export interface ConsumerOptions {
  redis: Redis;
  streams: string[]; // ordered from highest priority to lowest
  group: string;
  consumer: string;
  maxRetries?: number;
  baseBackoffMs?: number;
  handler: (msg: StreamEnvelope) => Promise<void>;
  onDlq?: (msg: StreamEnvelope, error: string) => Promise<void>;
  signal?: AbortSignal;
}

async function handleFailure(
  redis: Redis,
  streamName: string,
  env: StreamEnvelope,
  err: unknown,
  maxRetries: number,
  baseBackoffMs: number,
  onDlq?: (msg: StreamEnvelope, error: string) => Promise<void>
) {
  const nextAttempt = env.attempt + 1;
  const errMsg = err instanceof Error ? err.message : String(err);
  if (nextAttempt <= maxRetries) {
    const backoff = baseBackoffMs * Math.pow(2, env.attempt);
    await new Promise(r => setTimeout(r, backoff));
    await publishStreamMessage(redis, streamName, env.eventType, env.payload, env.traceId, nextAttempt, env.version);
  } else {
    await publishStreamMessage(
      redis,
      dlqStream(streamName),
      env.eventType,
      { ...env.payload, error: errMsg, originalStream: streamName, originalId: env.id },
      env.traceId,
      nextAttempt,
      env.version
    );
    if (onDlq) {
      await onDlq(env, errMsg);
    }
  }
}

/**
 * Consumes from one or more Redis Streams in priority order (with automatic
 * Redis 3.0 list-queue fallback when Redis < 5.0 is detected).
 * Retries with exponential backoff and moves permanently failing messages to dlq:<stream>.
 */
export async function runStreamConsumer(opts: ConsumerOptions): Promise<void> {
  const {
    redis,
    streams,
    group,
    consumer,
    maxRetries = 3,
    baseBackoffMs = 250,
    handler,
    onDlq,
    signal,
  } = opts;

  const useStreams = await supportsRedisStreams(redis);
  if (useStreams) {
    for (const s of streams) {
      await ensureConsumerGroup(redis, s, group);
    }
  }

  while (!signal?.aborted) {
    let processedAny = false;

    if (useStreams) {
      for (let i = 0; i < streams.length; i++) {
        const stream = streams[i];
        const isLast = i === streams.length - 1;
        const res = await (redis as unknown as {
          xreadgroup: (...args: unknown[]) => Promise<[string, [string, string[]][]][] | null>;
        }).xreadgroup(
          "GROUP",
          group,
          consumer,
          "COUNT",
          10,
          ...(isLast && !processedAny ? ["BLOCK", 1000] : []),
          "STREAMS",
          stream,
          ">"
        );

        if (!res) continue;

        for (const [streamName, entries] of res) {
          for (const [entryId, fields] of entries) {
            processedAny = true;
            const parsed = parseFields(fields);
            const env: StreamEnvelope = { id: entryId, stream: streamName, ...parsed };
            try {
              await handler(env);
              await redis.xack(streamName, group, entryId);
            } catch (err) {
              await handleFailure(redis, streamName, env, err, maxRetries, baseBackoffMs, onDlq);
              await redis.xack(streamName, group, entryId);
            }
          }
        }

        if (processedAny && !isLast) break;
      }
    } else {
      // Redis 3.x fallback using atomic RPOPLPUSH
      for (let i = 0; i < streams.length; i++) {
        const stream = streams[i];
        const raw = await redis.rpoplpush(`list:${stream}`, `inflight:${stream}:${group}`);
        if (!raw) continue;
        processedAny = true;
        const parsed = JSON.parse(raw) as Partial<StreamEnvelope> & Omit<StreamEnvelope, "stream" | "version">;
        const env: StreamEnvelope = { ...parsed, version: parsed.version ?? 1, stream };
        try {
          await handler(env);
        } catch (err) {
          await handleFailure(redis, stream, env, err, maxRetries, baseBackoffMs, onDlq);
        } finally {
          await redis.lrem(`inflight:${stream}:${group}`, 1, raw);
        }
        // Always restart loop so higher-priority streams are checked first
        break;
      }
      if (!processedAny) {
        await new Promise(r => setTimeout(r, 80));
      }
    }
  }
}
