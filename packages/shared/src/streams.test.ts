import { test } from "node:test";
import assert from "node:assert/strict";
import { dlqStream, runStreamConsumer, STREAMS } from "./streams.js";

class MockRedis {
  streams = new Map<string, { id: string; fields: string[] }[]>();
  cursors = new Map<string, number>();
  acked: string[] = [];
  seq = 1;

  async xgroup() {
    return "OK";
  }

  async xadd(stream: string, _id: string, ...fields: string[]) {
    const list = this.streams.get(stream) ?? [];
    const id = `${this.seq++}-0`;
    list.push({ id, fields });
    this.streams.set(stream, list);
    return id;
  }

  async xreadgroup(...args: unknown[]) {
    const streamsIdx = args.indexOf("STREAMS");
    const stream = args[streamsIdx + 1] as string;
    const list = this.streams.get(stream) ?? [];
    const cursor = this.cursors.get(stream) ?? 0;
    if (cursor >= list.length) return null;
    const slice = list.slice(cursor, cursor + 10);
    this.cursors.set(stream, cursor + slice.length);
    return [[stream, slice.map(e => [e.id, e.fields])]];
  }

  async xack(stream: string, _group: string, id: string) {
    this.acked.push(`${stream}:${id}`);
    return 1;
  }
}

test("priority stream is consumed before bulk stream", async () => {
  const redis = new MockRedis();
  await redis.xadd(STREAMS.ADMIT_CARD_BULK, "*", "eventType", "bulk", "payload", JSON.stringify({ id: "B1" }), "traceId", "t1", "attempt", "0");
  await redis.xadd(STREAMS.ADMIT_CARD_PRIORITY, "*", "eventType", "reissue", "payload", JSON.stringify({ id: "P1" }), "traceId", "t2", "attempt", "0");

  const order: string[] = [];
  const ac = new AbortController();
  await runStreamConsumer({
    redis: redis as never,
    streams: [STREAMS.ADMIT_CARD_PRIORITY, STREAMS.ADMIT_CARD_BULK],
    group: "g1",
    consumer: "c1",
    baseBackoffMs: 1,
    signal: ac.signal,
    handler: async msg => {
      order.push(String(msg.payload.id));
      if (order.length === 2) ac.abort();
    },
  });

  assert.deepEqual(order, ["P1", "B1"]);
});

test("failing messages retry with backoff and land in DLQ after maxRetries", async () => {
  const redis = new MockRedis();
  await redis.xadd(STREAMS.SCORING, "*", "eventType", "score", "payload", JSON.stringify({ sheetId: "S1" }), "traceId", "t-dlq", "attempt", "0");

  const ac = new AbortController();
  let calls = 0;
  await runStreamConsumer({
    redis: redis as never,
    streams: [STREAMS.SCORING],
    group: "g1",
    consumer: "c1",
    maxRetries: 2,
    baseBackoffMs: 1,
    signal: ac.signal,
    handler: async () => {
      calls++;
      if (calls >= 3) ac.abort();
      throw new Error("boom");
    },
  });

  assert.equal(calls, 3); // initial attempt 0 + retry 1 + retry 2
  const dlq = redis.streams.get(dlqStream(STREAMS.SCORING)) ?? [];
  assert.equal(dlq.length, 1);
  assert.ok(dlq[0].fields.includes("t-dlq"));
});
