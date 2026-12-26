-- run_at stays what the client asked for; next_attempt_at is when the job is due next.
ALTER TABLE jobs
    ADD COLUMN next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN attempts         integer     NOT NULL DEFAULT 0,
    ADD COLUMN max_attempts     integer     NOT NULL DEFAULT 5,
    ADD COLUMN timeout_seconds  integer     NOT NULL DEFAULT 3600,
    ADD COLUMN cancel_requested boolean     NOT NULL DEFAULT false;

ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;

UPDATE jobs SET next_attempt_at = run_at,
                attempts = CASE WHEN status = 'PENDING' THEN 0 ELSE 1 END,
                status = CASE WHEN status = 'FAILED' THEN 'DEAD' ELSE status END;

ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'DEAD', 'CANCELLED'));

ALTER TABLE job_executions DROP CONSTRAINT job_executions_status_check;
ALTER TABLE job_executions ADD CONSTRAINT job_executions_status_check
    CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'LOST', 'INTERRUPTED'));

DROP INDEX jobs_due_idx;
CREATE INDEX jobs_due_idx ON jobs (next_attempt_at) WHERE status = 'PENDING';
