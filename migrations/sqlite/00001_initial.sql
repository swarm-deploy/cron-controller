-- +goose Up
CREATE TABLE controller_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    cluster_id TEXT NOT NULL,
    bound_at_utc TEXT NOT NULL
);
CREATE TABLE jobs (
    job_id TEXT PRIMARY KEY,
    cluster_id TEXT NOT NULL,
    service_name TEXT NOT NULL,
    stack_name TEXT NOT NULL DEFAULT '',
    current_service_id TEXT,
    service_exists INTEGER NOT NULL DEFAULT 1,
    schedule_expr TEXT NOT NULL DEFAULT '',
    effective_tz TEXT NOT NULL DEFAULT 'UTC',
    next_due_at_utc TEXT,
    spec_error TEXT,
    mapping_error TEXT,
    last_seen_at_utc TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    UNIQUE (cluster_id, service_name)
);
CREATE TABLE runs (
    run_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
    service_id TEXT NOT NULL,
    spec_summary_json TEXT,
    schedule_expr TEXT NOT NULL DEFAULT '',
    effective_tz TEXT NOT NULL DEFAULT 'UTC',
    trigger_source TEXT NOT NULL,
    actor TEXT,
    rerun_of TEXT REFERENCES runs(run_id),
    idempotency_key TEXT,
    request_fingerprint TEXT,
    service_version_before INTEGER,
    expected_force_update INTEGER,
    previous_task_id TEXT,
    stage TEXT NOT NULL,
    scheduled_at_utc TEXT,
    started_at_utc TEXT,
    finished_at_utc TEXT,
    status TEXT NOT NULL,
    holds_slot INTEGER NOT NULL DEFAULT 0 CHECK (holds_slot IN (0, 1)),
    reason TEXT,
    blocking_run_id TEXT,
    collection_status TEXT NOT NULL DEFAULT 'pending',
    collection_reason TEXT,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
);
CREATE TABLE run_tasks (
    task_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    slot INTEGER NOT NULL,
    desired_state TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT '',
    node_id TEXT NOT NULL DEFAULT '',
    node_os TEXT NOT NULL DEFAULT '',
    node_arch TEXT NOT NULL DEFAULT '',
    image TEXT NOT NULL DEFAULT '',
    image_digest TEXT NOT NULL DEFAULT '',
    exit_code INTEGER,
    error_message TEXT,
    created_at_utc TEXT NOT NULL,
    started_at_utc TEXT,
    finished_at_utc TEXT,
    rules_source TEXT NOT NULL DEFAULT 'none',
    rules_json TEXT,
    collection_status TEXT NOT NULL DEFAULT 'pending',
    collection_reason TEXT,
    collection_attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at_utc TEXT,
    collection_deadline_utc TEXT
);
CREATE TABLE run_artifacts (
    artifact_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    task_id TEXT NOT NULL REFERENCES run_tasks(task_id) ON DELETE CASCADE,
    observed_at_utc TEXT NOT NULL,
    stream TEXT NOT NULL,
    dedup_key TEXT NOT NULL,
    fields_json TEXT NOT NULL,
    sanitized_source TEXT NOT NULL,
    UNIQUE (artifact_id, run_id),
    UNIQUE (task_id, dedup_key)
);
CREATE TABLE run_artifact_fields (
    artifact_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    field_name TEXT NOT NULL,
    field_type TEXT NOT NULL,
    field_value_text TEXT NOT NULL,
    PRIMARY KEY (artifact_id, field_name),
    FOREIGN KEY (artifact_id, run_id) REFERENCES run_artifacts(artifact_id, run_id) ON DELETE CASCADE
);
CREATE TABLE audit_events (
    event_id TEXT PRIMARY KEY,
    job_id TEXT REFERENCES jobs(job_id) ON DELETE CASCADE,
    run_id TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
    event_type TEXT NOT NULL,
    actor TEXT,
    source TEXT NOT NULL,
    reason TEXT,
    idempotency_key TEXT,
    request_fingerprint TEXT,
    result_id TEXT,
    payload_json TEXT,
    gap_from_utc TEXT,
    gap_to_utc TEXT,
    gap_count INTEGER,
    created_at_utc TEXT NOT NULL
);
CREATE UNIQUE INDEX one_due ON runs(job_id, scheduled_at_utc) WHERE scheduled_at_utc IS NOT NULL;
CREATE UNIQUE INDEX one_holder ON runs(job_id) WHERE holds_slot = 1;
CREATE UNIQUE INDEX run_artifacts_artifact_run ON run_artifacts(artifact_id, run_id);
CREATE INDEX artifact_filter ON run_artifact_fields(field_name, field_type, field_value_text, run_id);
CREATE INDEX run_artifacts_page ON run_artifacts(run_id, observed_at_utc, artifact_id);
CREATE UNIQUE INDEX audit_idempotency ON audit_events(idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE UNIQUE INDEX runs_idempotency ON runs(idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX runs_rerun ON runs(rerun_of);
CREATE INDEX run_tasks_run ON run_tasks(run_id);
CREATE INDEX audit_run_type ON audit_events(run_id, event_type);

-- +goose Down
DROP TABLE audit_events;
DROP TABLE run_artifact_fields;
DROP TABLE run_artifacts;
DROP TABLE run_tasks;
DROP TABLE runs;
DROP TABLE jobs;
DROP TABLE controller_meta;
