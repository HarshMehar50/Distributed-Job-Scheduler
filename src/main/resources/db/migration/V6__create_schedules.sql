CREATE TABLE schedules (
    id                uuid        PRIMARY KEY,
    name              text        NOT NULL UNIQUE,
    cron              text        NOT NULL,
    time_zone         text        NOT NULL,
    type              text        NOT NULL,
    payload           jsonb       NOT NULL,
    max_attempts      integer     NOT NULL,
    timeout_seconds   integer     NOT NULL,
    missed_run_policy text        NOT NULL,
    overlap_policy    text        NOT NULL,
    paused            boolean     NOT NULL DEFAULT false,
    -- The next cron tick that still needs a job.
    next_run_at       timestamptz NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT schedules_missed_run_policy_check CHECK (missed_run_policy IN ('RUN_ONCE', 'SKIP')),
    CONSTRAINT schedules_overlap_policy_check CHECK (overlap_policy IN ('ALLOW', 'SKIP'))
);

CREATE INDEX schedules_due_idx ON schedules (next_run_at) WHERE NOT paused;

ALTER TABLE jobs ADD COLUMN schedule_id uuid REFERENCES schedules (id) ON DELETE SET NULL;

-- Makes a second job for the same tick impossible, whatever the application does.
CREATE UNIQUE INDEX jobs_schedule_tick_idx ON jobs (schedule_id, run_at) WHERE schedule_id IS NOT NULL;

-- Used to check whether a schedule still has an unfinished job.
CREATE INDEX jobs_schedule_unfinished_idx ON jobs (schedule_id)
    WHERE schedule_id IS NOT NULL AND status IN ('PENDING', 'RUNNING');
