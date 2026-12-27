ALTER TABLE jobs
    ADD COLUMN queue    text    NOT NULL DEFAULT 'default',
    ADD COLUMN priority integer NOT NULL DEFAULT 5,
    ADD CONSTRAINT jobs_priority_check CHECK (priority BETWEEN 0 AND 9);

ALTER TABLE schedules
    ADD COLUMN queue    text    NOT NULL DEFAULT 'default',
    ADD COLUMN priority integer NOT NULL DEFAULT 5,
    ADD CONSTRAINT schedules_priority_check CHECK (priority BETWEEN 0 AND 9);

-- Due jobs run in this order, earliest first. Each priority level is worth five minutes of waiting, so
-- a job with a low priority moves ahead of newer ones in the end and cannot starve.
-- Subtracting minutes does not depend on the session's time zone, which is why IMMUTABLE is correct
-- here even though Postgres cannot tell. The index below needs it.
CREATE FUNCTION job_rank(due_at timestamptz, priority integer) RETURNS timestamptz
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    RETURN due_at - priority * interval '5 minutes';

DROP INDEX jobs_due_idx;
CREATE INDEX jobs_rank_idx ON jobs (job_rank(next_attempt_at, priority)) WHERE status = 'PENDING';

-- How many jobs of a queue or type may run at the same time on all nodes together.
CREATE TABLE concurrency_limits (
    scope       text    NOT NULL,
    name        text    NOT NULL,
    max_running integer NOT NULL,
    PRIMARY KEY (scope, name),
    CONSTRAINT concurrency_limits_scope_check CHECK (scope IN ('QUEUE', 'TYPE')),
    CONSTRAINT concurrency_limits_max_running_check CHECK (max_running >= 0)
);
