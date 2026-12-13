-- +goose Up
CREATE INDEX runs_event_page ON runs(COALESCE(scheduled_at_utc, created_at_utc) DESC, run_id DESC);
CREATE INDEX runs_job_event_page ON runs(job_id, COALESCE(scheduled_at_utc, created_at_utc) DESC, run_id DESC);

-- +goose Down
DROP INDEX runs_job_event_page;
DROP INDEX runs_event_page;
