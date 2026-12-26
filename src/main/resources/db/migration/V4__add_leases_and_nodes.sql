-- fencing_token goes up by one each time the job is claimed, so an older claim can be recognised.
ALTER TABLE jobs
    ADD COLUMN fencing_token    bigint NOT NULL DEFAULT 0,
    ADD COLUMN lease_expires_at timestamptz;

-- Jobs left running by the previous version have no owner any more: let them be recovered.
UPDATE jobs SET lease_expires_at = now() WHERE status = 'RUNNING';

ALTER TABLE jobs ADD CONSTRAINT jobs_lease_check
    CHECK ((status = 'RUNNING') = (lease_expires_at IS NOT NULL));

CREATE INDEX jobs_lease_idx ON jobs (lease_expires_at) WHERE status = 'RUNNING';

ALTER TABLE job_executions DROP CONSTRAINT job_executions_status_check;
ALTER TABLE job_executions ADD CONSTRAINT job_executions_status_check
    CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'LOST', 'INTERRUPTED'));

CREATE TABLE nodes (
    id                text        PRIMARY KEY,
    started_at        timestamptz NOT NULL DEFAULT now(),
    last_heartbeat_at timestamptz NOT NULL DEFAULT now(),
    stopped_at        timestamptz
);
