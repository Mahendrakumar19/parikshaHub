import { Redis } from "ioredis";

export const STREAMS = {
  PAYMENT_EVENTS: "stream:payment-events",
  ALLOCATION_EVENTS: "stream:allocation-events",
  ADMIT_CARD_PRIORITY: "stream:admit-card:priority",
  ADMIT_CARD_BULK: "stream:admit-card:bulk",
  SCAN_INGEST: "stream:scan-ingest",
  SCORING: "stream:scoring",
} as const;

export function dlqStream(stream: string): string {
  return `dlq:${stream}`;
}

export function createRedisClient(): Redis {
  const url = process.env.REDIS_URL ?? "redis://localhost:6379";
  return new Redis(url, { maxRetriesPerRequest: null });
}

export async function ensureConsumerGroup(redis: Redis, stream: string, group: string): Promise<void> {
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
  attempt = 0
): Promise<string> {
  const id = await redis.xadd(
    stream,
    "*",
    "eventType",
    eventType,
    "payload",
    JSON.stringify(payload),
    "traceId",
    traceId,
    "attempt",
    String(attempt)
  );
  return id ?? "";
}

function parseFields(fields: string[]): Omit<StreamEnvelope, "id" | "stream"> {
  const map: Record<string, string> = {};
  for (let i = 0; i < fields.length; i += 2) {
    map[fields[i]] = fields[i + 1];
  }
  return {
    eventType: map.eventType ?? "unknown",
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
  signal?: AbortSignal;
}

/**
 * Consumes from one or more Redis Streams in priority order.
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
    signal,
  } = opts;

  for (const s of streams) {
    await ensureConsumerGroup(redis, s, group);
  }

  while (!signal?.aborted) {
    let processedAny = false;

    // Poll streams in priority order (non-blocking check on high-priority first)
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
            const nextAttempt = env.attempt + 1;
            const errMsg = err instanceof Error ? err.message : String(err);
            if (nextAttempt <= maxRetries) {
              const backoff = baseBackoffMs * Math.pow(2, env.attempt);
              await new Promise(r => setTimeout(r, backoff));
              await publishStreamMessage(redis, streamName, env.eventType, env.payload, env.traceId, nextAttempt);
              await redis.xack(streamName, group, entryId);
            } else {
              await publishStreamMessage(
                redis,
                dlqStream(streamName),
                env.eventType,
                { ...env.payload, error: errMsg, originalStream: streamName, originalId: entryId },
                env.traceId,
                nextAttempt
              );
              await redis.xack(streamName, group, entryId);
            }
          }
        }
      }

      // If we processed a higher-priority stream, restart loop to check priority again
      if (processedAny && !isLast) break;
    }
  }
}
