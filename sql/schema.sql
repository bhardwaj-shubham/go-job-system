CREATE TABLE jobs (
  id TEXT PRIMARY KEY,
  payload TEXT NOT NULL,

  status TEXT NOT NULL DEFAULT 'PENDING'
    CHECK ( status IN ('PENDING', 'PROCESSING', 'COMPLETED') ),

  owner TEXT,

  fencing_token BIGINT NOT NULL DEFAULT 0
    CHECK (fencing_token >= 0),

  lease_expires_at TIMESTAMPTZ,

  result TEXT,

  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_jobs_recovery
ON jobs (lease_expires_at)
WHERE status = 'PROCESSING';

CREATE INDEX idx_jobs_pending
ON jobs (created_at, id)
WHERE status = 'PENDING';

CREATE INDEX idx_jobs_id_pattern
ON jobs (id text_pattern_ops);
