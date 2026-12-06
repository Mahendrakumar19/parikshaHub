// Scenario 7: resumable uploads, duplicate batches are accepted once.
// Each batch is identified by a content hash, so a repeated upload of the
// same batch is recognised and ignored. Partial uploads are kept by chunk
// index, so a resumed upload continues from the last good chunk.
import { createHash } from "node:crypto";

export function batchHash(chunks: Buffer[]): string {
  const h = createHash("sha256");
  for (const c of chunks) h.update(c);
  return h.digest("hex");
}

export class IngestStore {
  private batches = new Map<string, { chunks: Map<number, Buffer>; complete: boolean }>();
  private accepted = new Set<string>();

  receiveChunk(uploadId: string, index: number, data: Buffer) {
    const b = this.batches.get(uploadId) ?? { chunks: new Map(), complete: false };
    b.chunks.set(index, data);
    this.batches.set(uploadId, b);
  }

  // Returns "ACCEPTED", "DUPLICATE" or "INCOMPLETE".
  finalise(uploadId: string, expectedChunks: number): "ACCEPTED" | "DUPLICATE" | "INCOMPLETE" {
    const b = this.batches.get(uploadId);
    if (!b || b.chunks.size < expectedChunks) return "INCOMPLETE";
    const ordered = [...b.chunks.entries()].sort((x, y) => x[0] - y[0]).map(([, d]) => d);
    const hash = batchHash(ordered);
    if (this.accepted.has(hash)) return "DUPLICATE";
    this.accepted.add(hash);
    b.complete = true;
    return "ACCEPTED";
  }
}
