# ParikshaHub: solution document (draft)

## Status of scenarios
| Scenario | Status | Where |
|---|---|---|
| 1 duplicate/late payment callbacks | Built, unit-tested (in-memory) | services/payments |
| 2 allocation, no overfill, deterministic | Built, unit-tested | services/allocation |
| 4 resumable admit card generation | Built, unit-tested (checkpoint in memory) | workers/admit-card |
| 5 single card regeneration | Built, unit-tested | workers/admit-card |
| 7 resumable and duplicate uploads | Built, unit-tested (in-memory) | workers/scan-ingest |
| 10 revised key re-scoring | Built, unit-tested | workers/scoring |
| Others (3, 6, 8, 9, 11-18) | Not built | - |

## Known limitations
- Stores are in-memory. Invariants hold within one process only; restart loses state.
- Postgres, Redis and the broker are declared in docker-compose but not wired in.
- Workers are plain functions, not separate processes fed by a queue.
- Scoring does not yet recompute normalisation.
- No HTTP layer for allocation, admit cards, scan or scoring.
- Install must be run outside the outputs mount (symlinks fail there). Verified in a writable copy: 14 of 14 unit tests pass.

## Decisions
- Allocation processes applicants in (applicationTime, id) order so output is deterministic.
- Payments use one record per applicant and a callback id for idempotency. Late success never overrides a terminal state.
- Refunds are keyed by objection id, so they happen once.
- Admit card generation keeps a checkpoint and skips already generated candidates.
- Upload batches are identified by content hash, so duplicate batches are accepted once.

## AI usage
Code was drafted with AI assistance. Unit tests were run and all 14 pass; the scenario runner and live system have not been run end to end.
