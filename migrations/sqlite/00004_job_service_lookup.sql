-- +goose Up
CREATE INDEX jobs_current_service_id ON jobs(current_service_id);

-- +goose Down
DROP INDEX jobs_current_service_id;
