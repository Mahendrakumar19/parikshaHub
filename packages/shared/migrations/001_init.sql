-- 001_init.sql: ParikshaHub relational schema with DB-enforced invariants

CREATE TABLE IF NOT EXISTS schema_migrations (
  version TEXT PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Payments & Refunds (Invariants: no double fee charge, refund once per objection)
CREATE TABLE IF NOT EXISTS payments (
  id BIGSERIAL PRIMARY KEY,
  applicant_id TEXT NOT NULL UNIQUE,
  amount INTEGER NOT NULL CHECK (amount > 0),
  status TEXT NOT NULL CHECK (status IN ('PENDING', 'PAID', 'FAILED')),
  gateway_txn_id TEXT NOT NULL UNIQUE,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS payment_callbacks (
  callback_id TEXT PRIMARY KEY,
  gateway_txn_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED')),
  applied BOOLEAN NOT NULL,
  trace_id TEXT,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS refunds (
  id BIGSERIAL PRIMARY KEY,
  objection_id TEXT NOT NULL UNIQUE,
  applicant_id TEXT NOT NULL,
  amount INTEGER NOT NULL CHECK (amount > 0),
  status TEXT NOT NULL DEFAULT 'REFUNDED',
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional Outbox
CREATE TABLE IF NOT EXISTS outbox (
  id BIGSERIAL PRIMARY KEY,
  stream TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  trace_id TEXT,
  published_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Centres & Applicants & Allocations (Invariants: no centre overfilled, deterministic, max 1 seat)
CREATE TABLE IF NOT EXISTS centres (
  id TEXT PRIMARY KEY,
  district TEXT NOT NULL,
  seats INTEGER NOT NULL CHECK (seats >= 0),
  ground_floor BOOLEAN NOT NULL DEFAULT false
);

CREATE TABLE IF NOT EXISTS applicants (
  id TEXT PRIMARY KEY,
  application_time BIGINT NOT NULL,
  district_prefs JSONB NOT NULL,
  needs_ground_floor BOOLEAN NOT NULL DEFAULT false
);

CREATE TABLE IF NOT EXISTS allocations (
  applicant_id TEXT PRIMARY KEY REFERENCES applicants(id),
  centre_id TEXT REFERENCES centres(id),
  run_id TEXT NOT NULL,
  allocated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Admit Cards & Jobs (Invariants: resumable checkpoint, idempotent per applicant, priority reissue)
CREATE TABLE IF NOT EXISTS admit_cards (
  applicant_id TEXT PRIMARY KEY,
  centre_id TEXT,
  card_version INTEGER NOT NULL DEFAULT 1,
  qr_token TEXT NOT NULL UNIQUE,
  payload TEXT NOT NULL,
  trace_id TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS admit_card_jobs (
  job_id TEXT PRIMARY KEY,
  applicant_id TEXT NOT NULL,
  priority BOOLEAN NOT NULL DEFAULT false,
  status TEXT NOT NULL CHECK (status IN ('PENDING', 'DONE', 'FAILED')),
  attempts INTEGER NOT NULL DEFAULT 0,
  trace_id TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Scan Ingest (Invariant: unique batch_hash so duplicate batches accepted once)
CREATE TABLE IF NOT EXISTS ingest_batches (
  upload_id TEXT PRIMARY KEY,
  expected_chunks INTEGER NOT NULL CHECK (expected_chunks > 0),
  batch_hash TEXT UNIQUE,
  status TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'ACCEPTED', 'DUPLICATE')),
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  finalised_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS ingest_chunks (
  upload_id TEXT NOT NULL REFERENCES ingest_batches(upload_id) ON DELETE CASCADE,
  chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0),
  data BYTEA NOT NULL,
  PRIMARY KEY (upload_id, chunk_index)
);

-- Scoring & Revisions (Invariants: no sheet scored twice for same revision, trace to sheet/key/norm)
CREATE TABLE IF NOT EXISTS sheets (
  sheet_id TEXT PRIMARY KEY,
  applicant_id TEXT NOT NULL,
  batch_upload_id TEXT,
  answers JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS answer_keys (
  key_version INTEGER PRIMARY KEY,
  key_data JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS marks (
  id BIGSERIAL PRIMARY KEY,
  sheet_id TEXT NOT NULL REFERENCES sheets(sheet_id),
  raw DOUBLE PRECISION NOT NULL,
  normalised DOUBLE PRECISION,
  key_version INTEGER NOT NULL REFERENCES answer_keys(key_version),
  normalisation_version INTEGER NOT NULL DEFAULT 1,
  revision INTEGER NOT NULL CHECK (revision >= 1),
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (sheet_id, revision)
);

-- Exam Settings (e.g. publish_at for result visibility gate)
CREATE TABLE IF NOT EXISTS exam_settings (
  key TEXT PRIMARY KEY,
  value JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Notifications (Invariant: no duplicate notifications per channel)
CREATE TABLE IF NOT EXISTS notifications (
  id BIGSERIAL PRIMARY KEY,
  applicant_id TEXT NOT NULL,
  channel TEXT NOT NULL,
  event_key TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (applicant_id, channel, event_key)
);
