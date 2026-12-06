-- 002_strong.sql: Extensions for Strong tier scenarios (3, 9, 11, 12, 13, 16)

ALTER TABLE centres ADD COLUMN IF NOT EXISTS cancelled BOOLEAN NOT NULL DEFAULT false;

ALTER TABLE admit_cards ADD COLUMN IF NOT EXISTS valid BOOLEAN NOT NULL DEFAULT true;
CREATE TABLE IF NOT EXISTS revoked_qr_tokens (
  qr_token TEXT PRIMARY KEY,
  applicant_id TEXT NOT NULL,
  revoked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS objections (
  objection_id TEXT PRIMARY KEY,
  applicant_id TEXT NOT NULL,
  question_id TEXT NOT NULL,
  fee_amount INTEGER NOT NULL DEFAULT 100,
  status TEXT NOT NULL CHECK (status IN ('PENDING', 'UPHELD', 'REJECTED')) DEFAULT 'PENDING',
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at TIMESTAMPTZ
);

ALTER TABLE sheets ADD COLUMN IF NOT EXISTS shift_id TEXT NOT NULL DEFAULT 'SHIFT-1';
ALTER TABLE marks ADD COLUMN IF NOT EXISTS reason TEXT NOT NULL DEFAULT 'Initial scoring';

-- Separate read model for result lookups (survives scoring service downtime)
CREATE TABLE IF NOT EXISTS published_results (
  applicant_id TEXT PRIMARY KEY,
  sheet_id TEXT NOT NULL,
  shift_id TEXT NOT NULL,
  raw DOUBLE PRECISION NOT NULL,
  normalised DOUBLE PRECISION NOT NULL,
  key_version INTEGER NOT NULL,
  normalisation_version INTEGER NOT NULL,
  revision INTEGER NOT NULL,
  reason TEXT NOT NULL,
  revisions_history JSONB NOT NULL DEFAULT '[]'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Notification delivery tracking & DLQ operator alerts
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS vendor_msg_id TEXT;
ALTER TABLE notifications ADD COLUMN IF NOT EXISTS delivery_status TEXT NOT NULL DEFAULT 'SENT';

CREATE TABLE IF NOT EXISTS dlq_alerts (
  id BIGSERIAL PRIMARY KEY,
  stream TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  error TEXT NOT NULL,
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
