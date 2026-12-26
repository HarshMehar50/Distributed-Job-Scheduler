CREATE TABLE job_executions (
    id          uuid        PRIMARY KEY,
    job_id      uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    node_id     text        NOT NULL,
    status      text        NOT NULL DEFAULT 'RUNNING',
    error       text,
    started_at  timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    CONSTRAINT job_executions_status_check CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED'))
);

CREATE INDEX job_executions_job_id_idx ON job_executions (job_id, started_at);

-- Used by workers to find due jobs.
CREATE INDEX jobs_due_idx ON jobs (run_at) WHERE status = 'PENDING';
