import { randomUUID } from "node:crypto";
import type pg from "pg";
import { enqueueOutbox, getPool, STREAMS, withTransaction } from "@parikshahub/shared";
import { allocate, type Allocation, type Applicant, type Centre } from "./allocate.js";

export class PgAllocationStore {
  constructor(private pool: pg.Pool = getPool()) {}

  async upsertCentres(centres: Centre[]): Promise<void> {
    await withTransaction(async client => {
      for (const c of centres) {
        await client.query(
          `INSERT INTO centres (id, district, seats, ground_floor)
           VALUES ($1, $2, $3, $4)
           ON CONFLICT (id) DO UPDATE SET
             district = EXCLUDED.district,
             seats = EXCLUDED.seats,
             ground_floor = EXCLUDED.ground_floor`,
          [c.id, c.district, c.seats, c.groundFloor]
        );
      }
    });
  }

  async upsertApplicants(applicants: Applicant[]): Promise<void> {
    await withTransaction(async client => {
      for (const a of applicants) {
        await client.query(
          `INSERT INTO applicants (id, application_time, district_prefs, needs_ground_floor, dob)
           VALUES ($1, $2, $3::jsonb, $4, $5)
           ON CONFLICT (id) DO UPDATE SET
             application_time = EXCLUDED.application_time,
             district_prefs = EXCLUDED.district_prefs,
             needs_ground_floor = EXCLUDED.needs_ground_floor,
             dob = EXCLUDED.dob`,
          [a.id, a.applicationTime, JSON.stringify(a.districtPrefs), a.needsGroundFloor, a.dob ?? "1998-01-01"]
        );
      }
    });
  }

  async runAllocation(opts: {
    centres?: Centre[];
    applicants?: Applicant[];
    enqueueAdmitCards?: boolean;
    traceId?: string;
  }): Promise<{ runId: string; count: number; allocations: Allocation[] }> {
    const runId = randomUUID();
    return withTransaction(async client => {
      if (opts.centres) {
        for (const c of opts.centres) {
          await client.query(
            `INSERT INTO centres (id, district, seats, ground_floor)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (id) DO UPDATE SET
               district = EXCLUDED.district,
               seats = EXCLUDED.seats,
               ground_floor = EXCLUDED.ground_floor`,
            [c.id, c.district, c.seats, c.groundFloor]
          );
        }
      }

      if (opts.applicants) {
        for (const a of opts.applicants) {
          await client.query(
            `INSERT INTO applicants (id, application_time, district_prefs, needs_ground_floor, dob)
             VALUES ($1, $2, $3::jsonb, $4, $5)
             ON CONFLICT (id) DO UPDATE SET
               application_time = EXCLUDED.application_time,
               district_prefs = EXCLUDED.district_prefs,
               needs_ground_floor = EXCLUDED.needs_ground_floor,
               dob = EXCLUDED.dob`,
            [a.id, a.applicationTime, JSON.stringify(a.districtPrefs), a.needsGroundFloor, a.dob ?? "1998-01-01"]
          );
        }
      }

      const cRows = await client.query<{
        id: string;
        district: string;
        seats: number;
        ground_floor: boolean;
      }>(`SELECT id, district, seats, ground_floor FROM centres ORDER BY id`);

      const aRows = await client.query<{
        id: string;
        application_time: string;
        district_prefs: string[];
        needs_ground_floor: boolean;
      }>(`SELECT id, application_time, district_prefs, needs_ground_floor FROM applicants`);

      const centres: Centre[] = cRows.rows.map(r => ({
        id: r.id,
        district: r.district,
        seats: r.seats,
        groundFloor: r.ground_floor,
      }));
      const applicants: Applicant[] = aRows.rows.map(r => ({
        id: r.id,
        applicationTime: Number(r.application_time),
        districtPrefs: r.district_prefs,
        needsGroundFloor: r.needs_ground_floor,
      }));

      const result = allocate(centres, applicants);

      await client.query(`DELETE FROM allocations`);
      for (const item of result) {
        await client.query(
          `INSERT INTO allocations (applicant_id, centre_id, run_id)
           VALUES ($1, $2, $3)
           ON CONFLICT (applicant_id) DO UPDATE SET
             centre_id = EXCLUDED.centre_id,
             run_id = EXCLUDED.run_id,
             allocated_at = now()`,
          [item.applicantId, item.centreId, runId]
        );
      }

      // DB-level verification: no centre overfilled
      const overfillCheck = await client.query<{ id: string; seats: number; assigned: string }>(
        `SELECT c.id, c.seats, COUNT(al.applicant_id) AS assigned
         FROM centres c
         LEFT JOIN allocations al ON al.centre_id = c.id
         GROUP BY c.id, c.seats
         HAVING COUNT(al.applicant_id) > c.seats`
      );
      if (overfillCheck.rows.length > 0) {
        throw new Error(`Centre overfilled: ${overfillCheck.rows[0].id}`);
      }

      await enqueueOutbox(
        client,
        STREAMS.ALLOCATION_EVENTS,
        "AllocationCompleted",
        { runId, count: result.length },
        opts.traceId
      );

      if (opts.enqueueAdmitCards) {
        for (const item of result) {
          if (!item.centreId) continue;
          const jobId = `bulk-${runId}-${item.applicantId}`;
          await client.query(
            `INSERT INTO admit_card_jobs (job_id, applicant_id, priority, status, trace_id)
             VALUES ($1, $2, false, 'PENDING', $3)
             ON CONFLICT (job_id) DO NOTHING`,
            [jobId, item.applicantId, opts.traceId ?? null]
          );
          await enqueueOutbox(
            client,
            STREAMS.ADMIT_CARD_BULK,
            "AdmitCardGenerate",
            { jobId, applicantId: item.applicantId, centreId: item.centreId, priority: false },
            opts.traceId
          );
        }
      }

      return { runId, count: result.length, allocations: result };
    });
  }

  async getAllocation(applicantId: string) {
    const { rows } = await this.pool.query<{
      applicant_id: string;
      centre_id: string | null;
      run_id: string;
      allocated_at: string;
    }>(
      `SELECT applicant_id, centre_id, run_id, allocated_at
       FROM allocations WHERE applicant_id = $1`,
      [applicantId]
    );
    if (rows.length === 0) return null;
    const r = rows[0];
    return {
      applicantId: r.applicant_id,
      centreId: r.centre_id,
      runId: r.run_id,
      allocatedAt: r.allocated_at,
    };
  }

  async enqueueBulkAdmitCards(opts: {
    applicantIds?: string[];
    crashAfter?: number;
    traceId?: string;
  }): Promise<{ enqueued: number; jobIds: string[] }> {
    return withTransaction(async client => {
      const { rows } = opts.applicantIds?.length
        ? await client.query<{ applicant_id: string; centre_id: string | null }>(
            `SELECT applicant_id, centre_id FROM allocations WHERE applicant_id = ANY($1::text[]) AND centre_id IS NOT NULL ORDER BY applicant_id`,
            [opts.applicantIds]
          )
        : await client.query<{ applicant_id: string; centre_id: string | null }>(
            `SELECT applicant_id, centre_id FROM allocations WHERE centre_id IS NOT NULL ORDER BY applicant_id`
          );

      const batchId = randomUUID().slice(0, 8);
      const jobIds: string[] = [];
      for (let i = 0; i < rows.length; i++) {
        const row = rows[i];
        const jobId = `bulk-${batchId}-${row.applicant_id}`;
        jobIds.push(jobId);
        await client.query(
          `INSERT INTO admit_card_jobs (job_id, applicant_id, priority, status, trace_id)
           VALUES ($1, $2, false, 'PENDING', $3)`,
          [jobId, row.applicant_id, opts.traceId ?? null]
        );
        await enqueueOutbox(
          client,
          STREAMS.ADMIT_CARD_BULK,
          "AdmitCardGenerate",
          {
            jobId,
            applicantId: row.applicant_id,
            centreId: row.centre_id,
            priority: false,
            ...(opts.crashAfter !== undefined && i === opts.crashAfter ? { simulateCrash: true } : {}),
          },
          opts.traceId
        );
      }
      return { enqueued: jobIds.length, jobIds };
    });
  }

  async enqueueReissueAdmitCard(applicantId: string, traceId?: string): Promise<{ jobId: string }> {
    return withTransaction(async client => {
      const alloc = await client.query<{ centre_id: string | null }>(
        `SELECT centre_id FROM allocations WHERE applicant_id = $1`,
        [applicantId]
      );
      const centreId = alloc.rows[0]?.centre_id ?? null;
      const jobId = `reissue-${randomUUID().slice(0, 8)}-${applicantId}`;
      await client.query(
        `INSERT INTO admit_card_jobs (job_id, applicant_id, priority, status, trace_id)
         VALUES ($1, $2, true, 'PENDING', $3)`,
        [jobId, applicantId, traceId ?? null]
      );
      await enqueueOutbox(
        client,
        STREAMS.ADMIT_CARD_PRIORITY,
        "AdmitCardReissue",
        { jobId, applicantId, centreId, priority: true },
        traceId
      );
      return { jobId };
    });
  }

  async getAdmitCardStatus(applicantId: string) {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
      const cardRes = await client.query<{
        applicant_id: string;
        centre_id: string | null;
        card_version: number;
        qr_token: string;
        payload: string;
        updated_at: string;
      }>(
        `SELECT applicant_id, centre_id, card_version, qr_token, payload, updated_at
         FROM admit_cards WHERE applicant_id = $1`,
        [applicantId]
      );
      const jobRes = await client.query<{
        job_id: string;
        status: string;
        priority: boolean;
        updated_at: string;
      }>(
        `SELECT job_id, status, priority, updated_at
         FROM admit_card_jobs WHERE applicant_id = $1
         ORDER BY updated_at DESC LIMIT 1`,
        [applicantId]
      );

      const statsRes = await client.query<{ total: string; done: string; pending: string }>(
        `SELECT COUNT(*) AS total,
                COUNT(*) FILTER (WHERE status = 'DONE') AS done,
                COUNT(*) FILTER (WHERE status = 'PENDING') AS pending
         FROM admit_card_jobs`
      );
      await client.query("COMMIT");

      if (cardRes.rows.length === 0 && jobRes.rows.length === 0) return null;
      const card = cardRes.rows[0];
      const job = jobRes.rows[0];
      const stats = statsRes.rows[0];
      return {
        applicantId,
        status: card ? "READY" : job?.status ?? "PENDING",
        batchProgress: {
          totalJobs: Number(stats.total),
          doneJobs: Number(stats.done),
          pendingJobs: Number(stats.pending),
        },
        card: card
          ? {
              centreId: card.centre_id,
              cardVersion: card.card_version,
              qrToken: card.qr_token,
              payload: card.payload,
              updatedAt: card.updated_at,
            }
          : null,
        latestJob: job
          ? {
              jobId: job.job_id,
              status: job.status,
              priority: job.priority,
              updatedAt: job.updated_at,
            }
          : null,
      };
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  async getAdmitCardProgress() {
    const { rows } = await this.pool.query<{ total: string; done: string; pending: string }>(
      `SELECT COUNT(*) AS total,
              COUNT(*) FILTER (WHERE status = 'DONE') AS done,
              COUNT(*) FILTER (WHERE status = 'PENDING') AS pending
       FROM admit_card_jobs`
    );
    return {
      totalJobs: Number(rows[0].total),
      doneJobs: Number(rows[0].done),
      pendingJobs: Number(rows[0].pending),
    };
  }

  async verifyQr(token: string) {
    const revoked = await this.pool.query(
      `SELECT applicant_id FROM revoked_qr_tokens WHERE qr_token = $1`,
      [token]
    );
    if (revoked.rows.length > 0) {
      return { valid: false, revoked: true, applicantId: revoked.rows[0].applicant_id };
    }
    const { rows } = await this.pool.query<{
      applicant_id: string;
      centre_id: string | null;
      card_version: number;
      qr_token: string;
      valid: boolean;
    }>(
      `SELECT applicant_id, centre_id, card_version, qr_token, valid
       FROM admit_cards WHERE qr_token = $1`,
      [token]
    );
    if (rows.length === 0) return null;
    const r = rows[0];
    if (!r.valid) {
      return { valid: false, revoked: true, applicantId: r.applicant_id };
    }
    return {
      valid: true,
      applicantId: r.applicant_id,
      centreId: r.centre_id,
      cardVersion: r.card_version,
      qrToken: r.qr_token,
    };
  }

  /**
   * Scenario 3: Cancel a centre and reallocate ONLY its displaced applicants
   * without disturbing anyone else, invalidating old QR tokens, enqueuing
   * priority admit card reissues, and notifying each displaced candidate once.
   */
  async cancelCentre(centreId: string, traceId?: string) {
    const runId = `cancel-${centreId}-${randomUUID().slice(0, 6)}`;
    return withTransaction(async client => {
      const cCheck = await client.query<{ id: string; cancelled: boolean }>(
        `SELECT id, cancelled FROM centres WHERE id = $1 FOR UPDATE`,
        [centreId]
      );
      if (cCheck.rows.length === 0) {
        throw new Error(`centre ${centreId} not found`);
      }

      await client.query(`UPDATE centres SET cancelled = true WHERE id = $1`, [centreId]);

      const displacedRes = await client.query<{
        id: string;
        application_time: string;
        district_prefs: string[];
        needs_ground_floor: boolean;
      }>(
        `SELECT ap.id, ap.application_time, ap.district_prefs, ap.needs_ground_floor
         FROM allocations al
         JOIN applicants ap ON ap.id = al.applicant_id
         WHERE al.centre_id = $1
         ORDER BY ap.application_time ASC, ap.id ASC`,
        [centreId]
      );

      // Compute remaining seats across active (non-cancelled) centres
      const activeCentresRes = await client.query<{
        id: string;
        district: string;
        seats: number;
        ground_floor: boolean;
        used: string;
      }>(
        `SELECT c.id, c.district, c.seats, c.ground_floor, COUNT(al.applicant_id) AS used
         FROM centres c
         LEFT JOIN allocations al ON al.centre_id = c.id
         WHERE c.cancelled = false AND c.id != $1
         GROUP BY c.id, c.district, c.seats, c.ground_floor
         ORDER BY c.id ASC`,
        [centreId]
      );

      const remainingCentres = activeCentresRes.rows.map(c => ({
        id: c.id,
        district: c.district,
        remaining: Math.max(0, c.seats - Number(c.used)),
        groundFloor: c.ground_floor,
      }));

      const reassigned: { applicantId: string; newCentreId: string | null }[] = [];

      for (const ap of displacedRes.rows) {
        const prefs = ap.district_prefs.slice(0, 3);
        let picked = remainingCentres.find(
          c => prefs.includes(c.district) && c.remaining > 0 && (!ap.needs_ground_floor || c.groundFloor)
        );
        // Fallback: any active centre with capacity honoring ground floor
        if (!picked) {
          picked = remainingCentres.find(
            c => c.remaining > 0 && (!ap.needs_ground_floor || c.groundFloor)
          );
        }
        const newCentreId = picked ? picked.id : null;
        if (picked) picked.remaining -= 1;

        await client.query(
          `UPDATE allocations SET centre_id = $2, run_id = $3, allocated_at = now() WHERE applicant_id = $1`,
          [ap.id, newCentreId, runId]
        );

        // Invalidate existing card and record its QR token as revoked
        const oldCard = await client.query<{ qr_token: string }>(
          `UPDATE admit_cards SET valid = false, updated_at = now()
           WHERE applicant_id = $1
           RETURNING qr_token`,
          [ap.id]
        );
        if (oldCard.rows.length > 0) {
          await client.query(
            `INSERT INTO revoked_qr_tokens (qr_token, applicant_id)
             VALUES ($1, $2)
             ON CONFLICT (qr_token) DO NOTHING`,
            [oldCard.rows[0].qr_token, ap.id]
          );
        }

        // Enqueue priority reissue
        const jobId = `reissue-cancel-${centreId}-${ap.id}`;
        await client.query(
          `INSERT INTO admit_card_jobs (job_id, applicant_id, priority, status, trace_id)
           VALUES ($1, $2, true, 'PENDING', $3)
           ON CONFLICT (job_id) DO NOTHING`,
          [jobId, ap.id, traceId ?? null]
        );
        await enqueueOutbox(
          client,
          STREAMS.ADMIT_CARD_PRIORITY,
          "AdmitCardReissue",
          { jobId, applicantId: ap.id, centreId: newCentreId, priority: true, reason: `centre_cancelled:${centreId}` },
          traceId
        );

        // Notify once per channel
        await client.query(
          `INSERT INTO notifications (applicant_id, channel, event_key, payload)
           VALUES ($1, 'sms', $2, $3::jsonb)
           ON CONFLICT (applicant_id, channel, event_key) DO NOTHING`,
          [ap.id, `centre-cancelled-${centreId}`, JSON.stringify({ oldCentreId: centreId, newCentreId })]
        );

        reassigned.push({ applicantId: ap.id, newCentreId });
      }

      await enqueueOutbox(
        client,
        STREAMS.ALLOCATION_EVENTS,
        "CentreCancelled",
        { centreId, movedCount: reassigned.length, runId },
        traceId
      );

      return { centreId, movedCount: reassigned.length, reassigned };
    });
  }
}
