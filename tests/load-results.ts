import http from "node:http";

const RESULTS_URL = process.env.RESULTS_URL ?? "http://localhost:3007";
const SCORING_URL = process.env.SCORING_URL ?? "http://localhost:3006";
const SCAN_HUB_SIM_URL = process.env.SCAN_HUB_SIM_URL ?? "http://localhost:3004";
const CONCURRENCY = Number(process.env.LOAD_CONCURRENCY ?? 25);
const DURATION_MS = Number(process.env.LOAD_DURATION_MS ?? 5000);

async function seedPublishedResult(applicantId: string) {
  await fetch(`${SCORING_URL}/answer-keys`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ keyVersion: 1, keyData: { Q1: ["A"], Q2: ["B"], Q3: ["C"] } }),
  });

  await fetch(`${SCAN_HUB_SIM_URL}/control`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ reset: true }),
  });

  await fetch(`${SCAN_HUB_SIM_URL}/hub/upload`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      uploadId: `LOAD-${Date.now()}`,
      sheets: [{ sheetId: `SH-LOAD-${Date.now()}`, applicantId, answers: { Q1: "A", Q2: "B", Q3: "C" } }],
      chunkSize: 256,
    }),
  });

  await fetch(`${SCORING_URL}/exam/publish`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ publishAt: new Date(Date.now() - 1000).toISOString() }),
  });

  // Wait until result is ready on read model
  for (let i = 0; i < 40; i++) {
    const res = await fetch(`${RESULTS_URL}/results/${applicantId}`);
    if (res.status === 200) return;
    await new Promise(r => setTimeout(r, 150));
  }
  throw new Error("Timed out waiting for seeded result to be scored");
}

function hitOnce(agent: http.Agent, targetUrl: URL): Promise<{ status: number; latencyMs: number }> {
  return new Promise((resolve, reject) => {
    const start = process.hrtime.bigint();
    const req = http.request(
      targetUrl,
      { method: "GET", agent },
      res => {
        res.resume();
        res.on("end", () => {
          const elapsedMs = Number(process.hrtime.bigint() - start) / 1e6;
          resolve({ status: res.statusCode ?? 0, latencyMs: elapsedMs });
        });
      }
    );
    req.on("error", reject);
    req.end();
  });
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Number(sorted[idx].toFixed(2));
}

async function main() {
  const applicantId = `LOAD-CAND-${Date.now()}`;
  await seedPublishedResult(applicantId);

  const targetUrl = new URL(`${RESULTS_URL}/results/${applicantId}`);
  const agent = new http.Agent({ keepAlive: true, maxSockets: CONCURRENCY });

  // Warmup
  for (let i = 0; i < 20; i++) await hitOnce(agent, targetUrl);

  const latencies: number[] = [];
  const statusCounts: Record<number, number> = {};
  let errors = 0;

  const endAt = Date.now() + DURATION_MS;
  const startedAt = Date.now();

  await Promise.all(
    Array.from({ length: CONCURRENCY }, async () => {
      while (Date.now() < endAt) {
        try {
          const r = await hitOnce(agent, targetUrl);
          latencies.push(r.latencyMs);
          statusCounts[r.status] = (statusCounts[r.status] ?? 0) + 1;
        } catch {
          errors++;
        }
      }
    })
  );

  const elapsedSec = (Date.now() - startedAt) / 1000;
  agent.destroy();

  latencies.sort((a, b) => a - b);
  const summary = {
    endpoint: targetUrl.toString(),
    concurrency: CONCURRENCY,
    durationSec: Number(elapsedSec.toFixed(2)),
    totalRequests: latencies.length + errors,
    rps: Number((latencies.length / elapsedSec).toFixed(1)),
    errors,
    statusCounts,
    latencyMs: {
      min: Number((latencies[0] ?? 0).toFixed(2)),
      p50: percentile(latencies, 50),
      p95: percentile(latencies, 95),
      p99: percentile(latencies, 99),
      max: Number((latencies[latencies.length - 1] ?? 0).toFixed(2)),
    },
  };

  console.log(JSON.stringify(summary, null, 2));
}

main().catch(err => {
  console.error("Load test failed:", err);
  process.exit(1);
});
