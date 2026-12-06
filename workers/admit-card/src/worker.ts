// Resumable, idempotent bulk admit card generation (scenario 4).
// Progress is a checkpoint: a killed worker resumes from the last done
// candidate, and a candidate already generated is skipped, so no gaps and
// no duplicates. Production would store the checkpoint in Postgres.
export interface Checkpoint {
  lastCandidateId: string | null;
  generated: Map<string, string>; // candidateId -> card version
}

export function newCheckpoint(): Checkpoint {
  return { lastCandidateId: null, generated: new Map() };
}

export function runBatch(
  candidateIds: string[],
  cp: Checkpoint,
  render: (id: string) => string,
  opts: { crashAfter?: number } = {}
): Checkpoint {
  const sorted = [...candidateIds].sort();
  let processed = 0;
  for (const id of sorted) {
    if (cp.generated.has(id)) continue; // idempotent skip
    if (opts.crashAfter !== undefined && processed >= opts.crashAfter) {
      throw new Error("simulated worker crash");
    }
    cp.generated.set(id, render(id));
    cp.lastCandidateId = id;
    processed++;
  }
  return cp;
}

// Priority: a reissued card jumps ahead of the bulk run.
export function regenerateOne(cp: Checkpoint, id: string, render: (id: string) => string) {
  cp.generated.set(id, render(id));
  return cp;
}
