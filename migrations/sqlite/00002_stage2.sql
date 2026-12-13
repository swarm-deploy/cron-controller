-- +goose Up
ALTER TABLE jobs ADD COLUMN observed_version INTEGER;
ALTER TABLE run_tasks ADD COLUMN tty BOOLEAN;
ALTER TABLE runs ADD COLUMN ever_unknown INTEGER NOT NULL DEFAULT 0;
UPDATE runs SET ever_unknown = 1 WHERE status = 'unknown';

UPDATE run_tasks
SET collection_status = 'unavailable', collection_reason = 'terminal_task_observation_missing'
WHERE collection_status = 'pending' AND finished_at_utc IS NULL
  AND run_id IN (SELECT run_id FROM runs WHERE holds_slot = 0 AND finished_at_utc IS NOT NULL);

UPDATE runs
SET collection_status = 'unavailable', collection_reason = 'terminal_task_observation_missing'
WHERE collection_status = 'pending' AND holds_slot = 0 AND finished_at_utc IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM run_tasks WHERE run_tasks.run_id = runs.run_id AND finished_at_utc IS NOT NULL);
CREATE INDEX run_tasks_collection ON run_tasks(next_attempt_at_utc, finished_at_utc, task_id) WHERE collection_status = 'pending';
CREATE INDEX runs_page ON runs(created_at_utc DESC, run_id DESC);
CREATE INDEX runs_job_page ON runs(job_id, created_at_utc DESC, run_id DESC);
CREATE INDEX audit_schedule_gaps ON audit_events(job_id, gap_from_utc, gap_to_utc) WHERE gap_from_utc IS NOT NULL;

-- +goose Down
DROP INDEX audit_schedule_gaps;
DROP INDEX runs_job_page;
DROP INDEX runs_page;
DROP INDEX run_tasks_collection;
ALTER TABLE runs DROP COLUMN ever_unknown;
ALTER TABLE run_tasks DROP COLUMN tty;
ALTER TABLE jobs DROP COLUMN observed_version;
