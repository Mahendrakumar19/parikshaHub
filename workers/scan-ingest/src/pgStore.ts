import { createHash } from "node:crypto";
import type pg from "pg";
import { enqueueOutbox, getPool, putObject, STREAMS, withTransaction } from "@parikshahub/shared";

export interface SheetRecord {
  sheetId: string;
  applicantId: string;
  shiftId?: string;
  answers: Record<string, string>;
  corrupt?: boolean;
  unreadable?: boolean;
}

export function batchHash(chunks: Buffer[]): string {
  const h = createHash("sha256");
  for (const c of chunks) h.update(c);
  return h.digest("hex");
}

export class PgIngestStore {
  constructor(private pool: pg.Pool = getPool()) {}

  async receiveChunk(
    uploadId: string,
    expectedChunks: number,
    chunkIndex: number,
    data: Buffer,
    traceId?: string
  ): Promise<{ uploadId: string; chunkIndex: number; received: number }> {
    return withTransaction(async client => {
      await client.query(
        `INSERT INTO ingest_batches (upload_id, expected_chunks, status, trace_id)
         VALUES ($1, $2, 'IN_PROGRESS', $3)
         ON CONFLICT (upload_id) DO NOTHING`,
        [uploadId, expectedChunks, traceId ?? null]
      );
      await client.query(
        `INSERT INTO ingest_chunks (upload_id, chunk_index, data)
         VALUES ($1, $2, $3)
         ON CONFLICT (upload_id, chunk_index) DO NOTHING`,
        [uploadId, chunkIndex, data]
      );
      const { rows } = await client.query<{ count: string }>(
        `SELECT COUNT(*) AS count FROM ingest_chunks WHERE upload_id = $1`,
        [uploadId]
      );
      return { uploadId, chunkIndex, received: Number(rows[0].count) };
    });
  }

  async getStatus(uploadId: string) {
    const batchRes = await this.pool.query<{
      upload_id: string;
      expected_chunks: number;
      batch_hash: string | null;
      status: string;
    }>(
      `SELECT upload_id, expected_chunks, batch_hash, status
       FROM ingest_batches WHERE upload_id = $1`,
      [uploadId]
    );
    if (batchRes.rows.length === 0) return null;
    const chunksRes = await this.pool.query<{ chunk_index: number }>(
      `SELECT chunk_index FROM ingest_chunks WHERE upload_id = $1 ORDER BY chunk_index ASC`,
      [uploadId]
    );
    const b = batchRes.rows[0];
    return {
      uploadId: b.upload_id,
      expectedChunks: b.expected_chunks,
      batchHash: b.batch_hash,
      status: b.status,
      receivedIndices: chunksRes.rows.map(r => r.chunk_index),
    };
  }

  async finalise(
    uploadId: string,
    expectedChunks: number,
    traceId?: string
  ): Promise<{ status: "ACCEPTED" | "DUPLICATE" | "INCOMPLETE"; batchHash?: string; sheetsCount?: number }> {
    return withTransaction(async client => {
      await client.query(
        `INSERT INTO ingest_batches (upload_id, expected_chunks, status, trace_id)
         VALUES ($1, $2, 'IN_PROGRESS', $3)
         ON CONFLICT (upload_id) DO NOTHING`,
        [uploadId, expectedChunks, traceId ?? null]
      );

      const batchRow = await client.query<{ status: string; batch_hash: string | null }>(
        `SELECT status, batch_hash FROM ingest_batches WHERE upload_id = $1 FOR UPDATE`,
        [uploadId]
      );

      if (batchRow.rows[0].status === "ACCEPTED") {
        return { status: "DUPLICATE", batchHash: batchRow.rows[0].batch_hash ?? undefined };
      }

      const chunksRes = await client.query<{ chunk_index: number; data: Buffer }>(
        `SELECT chunk_index, data FROM ingest_chunks WHERE upload_id = $1 ORDER BY chunk_index ASC`,
        [uploadId]
      );

      if (chunksRes.rows.length < expectedChunks) {
        return { status: "INCOMPLETE" };
      }

      const ordered = chunksRes.rows.map(r => r.data);
      const hash = batchHash(ordered);

      // Check if another upload already accepted this exact content hash
      const dupCheck = await client.query<{ upload_id: string }>(
        `SELECT upload_id FROM ingest_batches WHERE batch_hash = $1 AND status = 'ACCEPTED'`,
        [hash]
      );
      if (dupCheck.rows.length > 0) {
        await client.query(
          `UPDATE ingest_batches SET status = 'DUPLICATE', finalised_at = now() WHERE upload_id = $1`,
          [uploadId]
        );
        return { status: "DUPLICATE", batchHash: hash };
      }

      // Unique constraint on batch_hash also protects against concurrent races
      await client.query(
        `UPDATE ingest_batches SET batch_hash = $2, status = 'ACCEPTED', finalised_at = now() WHERE upload_id = $1`,
        [uploadId, hash]
      );

      // Parse sheet records if payload is JSON
      let sheets: SheetRecord[] = [];
      try {
        const combined = Buffer.concat(ordered).toString("utf8");
        const parsed = JSON.parse(combined);
        if (Array.isArray(parsed)) {
          sheets = parsed;
        } else if (parsed && Array.isArray(parsed.sheets)) {
          sheets = parsed.sheets;
        }
      } catch {
        // Raw binary chunks (e.g. non-JSON test payload) are still tracked as accepted batch
      }

      const batchObjectRef = await putObject(`scan-batches/${uploadId}.json`, Buffer.concat(ordered));

      let readableCount = 0;
      let manualReviewCount = 0;
      for (const s of sheets) {
        if (s.unreadable) {
          await client.query(
            `INSERT INTO manual_review_sheets (sheet_id, applicant_id, shift_id, batch_upload_id, raw_image_key, reason, status)
             VALUES ($1, $2, $3, $4, $5, 'UNREADABLE_OMR', 'PENDING')
             ON CONFLICT (sheet_id) DO NOTHING`,
            [s.sheetId, s.applicantId, s.shiftId ?? "SHIFT-1", uploadId, batchObjectRef]
          );
          manualReviewCount++;
          continue;
        }
        if (!s.corrupt) {
          await client.query(
            `INSERT INTO sheets (sheet_id, applicant_id, batch_upload_id, shift_id, answers)
             VALUES ($1, $2, $3, $4, $5::jsonb)
             ON CONFLICT (sheet_id) DO NOTHING`,
            [s.sheetId, s.applicantId, uploadId, s.shiftId ?? "SHIFT-1", JSON.stringify(s.answers ?? {})]
          );
          readableCount++;
        }
        await enqueueOutbox(
          client,
          STREAMS.SCORING,
          "SheetScoreRequested",
          { sheetId: s.sheetId, applicantId: s.applicantId, uploadId, corrupt: Boolean(s.corrupt) },
          traceId
        );
      }

      await enqueueOutbox(
        client,
        STREAMS.SCAN_INGEST,
        "BatchIngested",
        { uploadId, batchHash: hash, sheetsCount: sheets.length, readableCount, manualReviewCount, objectRef: batchObjectRef },
        traceId
      );

      return { status: "ACCEPTED", batchHash: hash, sheetsCount: sheets.length };
    });
  }
}
