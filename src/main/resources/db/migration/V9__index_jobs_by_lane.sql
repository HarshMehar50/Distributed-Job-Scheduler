-- Jobs with the same queue, type and priority form a lane, in which the order is simply that of
-- next_attempt_at. Workers find the lanes with this index and read only the first due jobs of each, so
-- they pass over full queues and jobs that are not due yet without looking at their jobs.
CREATE INDEX jobs_lane_idx ON jobs (queue, type, priority, next_attempt_at) WHERE status = 'PENDING';
DROP INDEX jobs_rank_idx;
