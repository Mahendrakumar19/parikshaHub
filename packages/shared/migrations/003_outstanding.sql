-- 003_outstanding.sql: Schema for Scenarios 6, 8, 14, 15, 17, 18

ALTER TABLE applicants ADD COLUMN IF NOT EXISTS dob TEXT NOT NULL DEFAULT '1998-01-01';
ALTER TABLE marks ADD COLUMN IF NOT EXISTS wrong_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE published_results ADD COLUMN IF NOT EXISTS wrong_count INTEGER NOT NULL DEFAULT 0;

-- Scenario 8: Manual review queue for machine-unreadable OMR sheets
CREATE TABLE IF NOT EXISTS manual_review_sheets (
  sheet_id TEXT PRIMARY KEY,
  applicant_id TEXT NOT NULL,
  shift_id TEXT NOT NULL DEFAULT 'SHIFT-1',
  batch_upload_id TEXT,
  raw_image_key TEXT,
  reason TEXT NOT NULL DEFAULT 'UNREADABLE_OMR',
  status TEXT NOT NULL CHECK (status IN ('PENDING', 'RESOLVED')) DEFAULT 'PENDING',
  resolved_answers JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at TIMESTAMPTZ
);

-- Scenario 15: Offline centre attendance (may arrive late / out of order)
CREATE TABLE IF NOT EXISTS attendance (
  applicant_id TEXT PRIMARY KEY,
  centre_id TEXT NOT NULL,
  shift_id TEXT NOT NULL DEFAULT 'SHIFT-1',
  status TEXT NOT NULL CHECK (status IN ('PRESENT', 'ABSENT')),
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE sheets ADD COLUMN IF NOT EXISTS flagged_reason TEXT;

-- Scenario 14: Recruiting departments & signed webhook deliveries
CREATE TABLE IF NOT EXISTS departments (
  dept_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  webhook_url TEXT NOT NULL,
  secret TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS department_deliveries (
  id BIGSERIAL PRIMARY KEY,
  dept_id TEXT NOT NULL REFERENCES departments(dept_id),
  revision INTEGER NOT NULL,
  payload JSONB NOT NULL,
  signature TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('PENDING', 'DELIVERED', 'FAILED')) DEFAULT 'PENDING',
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  delivered_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (dept_id, revision)
);

-- Scenario 18: Rebuildable merit list
CREATE TABLE IF NOT EXISTS merit_list (
  rank INTEGER PRIMARY KEY,
  applicant_id TEXT NOT NULL UNIQUE,
  shift_id TEXT NOT NULL,
  normalised DOUBLE PRECISION NOT NULL,
  wrong_count INTEGER NOT NULL,
  dob TEXT NOT NULL,
  revision INTEGER NOT NULL,
  dept_id TEXT,
  rebuilt_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
