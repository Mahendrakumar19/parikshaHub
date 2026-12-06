import express from "express";
import { log, traceMiddleware } from "@parikshahub/shared";

interface HubSwitches {
  breakHalfway: boolean;
  uploadTwice: boolean;
}

const defaultSwitches = (): HubSwitches => ({
  breakHalfway: false,
  uploadTwice: false,
});

function splitBuffer(buf: Buffer, chunkSize: number): Buffer[] {
  const chunks: Buffer[] = [];
  for (let i = 0; i < buf.length; i += chunkSize) {
    chunks.push(buf.subarray(i, i + chunkSize));
  }
  return chunks.length ? chunks : [Buffer.alloc(0)];
}

export function buildApp() {
  const app = express();
  app.use(express.json({ limit: "10mb" }));
  app.use(traceMiddleware("scanning-hub-sim"));

  let switches = defaultSwitches();
  const ingestTarget = process.env.SCAN_INGEST_URL ?? "http://localhost:3005";
  const lastChunksByUpload = new Map<string, { chunks: Buffer[]; expectedChunks: number }>();

  async function postChunk(uploadId: string, expectedChunks: number, chunkIndex: number, data: Buffer, traceId?: string) {
    const res = await fetch(`${ingestTarget}/ingest/chunks`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(traceId ? { "x-request-id": traceId } : {}),
      },
      body: JSON.stringify({
        uploadId,
        expectedChunks,
        chunkIndex,
        dataBase64: data.toString("base64"),
      }),
    });
    return res.json();
  }

  async function finaliseUpload(uploadId: string, expectedChunks: number, traceId?: string) {
    const res = await fetch(`${ingestTarget}/ingest/finalise`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(traceId ? { "x-request-id": traceId } : {}),
      },
      body: JSON.stringify({ uploadId, expectedChunks }),
    });
    return res.json();
  }

  app.get("/health", (_req, res) => {
    res.json({ ok: true, service: "scanning-hub-sim", switches });
  });

  app.get("/control", (_req, res) => {
    res.json({ switches });
  });

  app.post("/control", (req, res) => {
    const body = req.body ?? {};
    if (body.reset) {
      switches = defaultSwitches();
    } else {
      switches = {
        breakHalfway: body.breakHalfway ?? switches.breakHalfway,
        uploadTwice: body.uploadTwice ?? switches.uploadTwice,
      };
    }
    log("scanning-hub-sim", "switches_updated", { traceId: req.traceId, switches });
    res.json({ ok: true, switches });
  });

  app.post("/hub/upload", async (req, res, next) => {
    try {
      const {
        uploadId = `HUB-${Date.now()}`,
        sheets,
        chunkSize = 128,
      } = req.body ?? {};

      const payloadObj = Array.isArray(sheets)
        ? sheets
        : [
            { sheetId: `S-${uploadId}-1`, applicantId: "A1", answers: { Q1: "A", Q2: "B", Q3: "C" } },
            { sheetId: `S-${uploadId}-2`, applicantId: "A2", answers: { Q1: "A", Q2: "X", Q3: "" } },
          ];
      const raw = Buffer.from(JSON.stringify(payloadObj), "utf8");
      const chunks = splitBuffer(raw, Number(chunkSize));
      const expectedChunks = chunks.length;
      lastChunksByUpload.set(String(uploadId), { chunks, expectedChunks });

      const limit = switches.breakHalfway ? Math.max(1, Math.floor(expectedChunks / 2)) : expectedChunks;
      for (let i = 0; i < limit; i++) {
        await postChunk(String(uploadId), expectedChunks, i, chunks[i], req.traceId);
      }

      if (switches.breakHalfway && limit < expectedChunks) {
        log("scanning-hub-sim", "upload_interrupted", { traceId: req.traceId, uploadId, sent: limit, expectedChunks });
        return res.status(206).json({
          status: "INTERRUPTED",
          uploadId,
          sentChunks: limit,
          expectedChunks,
        });
      }

      const firstFinalise = await finaliseUpload(String(uploadId), expectedChunks, req.traceId);

      let duplicateFinalise: unknown = null;
      if (switches.uploadTwice) {
        const dupId = `${uploadId}-dup`;
        for (let i = 0; i < expectedChunks; i++) {
          await postChunk(dupId, expectedChunks, i, chunks[i], req.traceId);
        }
        duplicateFinalise = await finaliseUpload(dupId, expectedChunks, req.traceId);
      }

      res.json({
        uploadId,
        expectedChunks,
        firstFinalise,
        duplicateFinalise,
      });
    } catch (err) {
      next(err);
    }
  });

  app.post("/hub/resume", async (req, res, next) => {
    try {
      const uploadId = String(req.body?.uploadId ?? "");
      if (!uploadId) return res.status(400).json({ error: "uploadId required" });

      const cached = lastChunksByUpload.get(uploadId);
      if (!cached) return res.status(404).json({ error: "upload not found in hub buffer" });

      const statusRes = await fetch(`${ingestTarget}/ingest/${encodeURIComponent(uploadId)}`, {
        headers: req.traceId ? { "x-request-id": req.traceId } : {},
      });
      const statusData = (await statusRes.json()) as { receivedIndices?: number[] };
      const received = new Set<number>(statusData.receivedIndices ?? []);

      for (let i = 0; i < cached.expectedChunks; i++) {
        if (!received.has(i)) {
          await postChunk(uploadId, cached.expectedChunks, i, cached.chunks[i], req.traceId);
        }
      }

      const finaliseRes = await finaliseUpload(uploadId, cached.expectedChunks, req.traceId);
      res.json({ uploadId, resumedMissing: cached.expectedChunks - received.size, finaliseRes });
    } catch (err) {
      next(err);
    }
  });

  app.use((err: unknown, req: express.Request, res: express.Response, _next: express.NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    log("scanning-hub-sim", "error", { traceId: req.traceId, message });
    res.status(500).json({ error: "internal error", traceId: req.traceId });
  });

  return app;
}

if (process.env.NODE_ENV !== "test") {
  const port = Number(process.env.SCAN_HUB_SIM_PORT ?? 3004);
  buildApp().listen(port, () => log("scanning-hub-sim", "listening", { port }));
}
