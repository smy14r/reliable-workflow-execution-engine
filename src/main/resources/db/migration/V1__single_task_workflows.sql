CREATE TABLE workflows (
    id UUID PRIMARY KEY,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    request_hash CHAR(64) NOT NULL,
    state VARCHAR(16) NOT NULL CHECK (state IN ('ready', 'running', 'succeeded', 'failed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE tasks (
    id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL UNIQUE REFERENCES workflows(id),
    task_key VARCHAR(64) NOT NULL,
    type VARCHAR(32) NOT NULL CHECK (type = 'sum'),
    parameters JSONB NOT NULL,
    state VARCHAR(16) NOT NULL CHECK (state IN ('ready', 'running', 'succeeded', 'failed')),
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX tasks_ready_idx ON tasks (created_at, id) WHERE state = 'ready';

CREATE TABLE attempts (
    id UUID PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES tasks(id),
    attempt_number INTEGER NOT NULL CHECK (attempt_number = 1),
    owner VARCHAR(128) NOT NULL,
    claim_token UUID NOT NULL UNIQUE,
    state VARCHAR(16) NOT NULL CHECK (state IN ('running', 'succeeded', 'failed')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    error_category VARCHAR(32),
    error_message VARCHAR(512),
    UNIQUE (task_id, attempt_number),
    CHECK ((state = 'running' AND finished_at IS NULL)
        OR (state IN ('succeeded', 'failed') AND finished_at IS NOT NULL)),
    CHECK ((state = 'failed' AND error_category IS NOT NULL AND error_message IS NOT NULL)
        OR (state <> 'failed' AND error_category IS NULL AND error_message IS NULL))
);
