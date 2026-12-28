-- Used to count dead jobs for the metrics and the dashboard.
CREATE INDEX jobs_dead_idx ON jobs (created_at DESC, id DESC) WHERE status = 'DEAD';
