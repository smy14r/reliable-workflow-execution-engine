ALTER TABLE workflows DROP CONSTRAINT workflows_state_check;
ALTER TABLE workflows ADD CONSTRAINT workflows_state_check
    CHECK (state IN ('ready', 'running', 'succeeded', 'failed', 'cancelled'));

ALTER TABLE tasks DROP CONSTRAINT tasks_state_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_state_check
    CHECK (state IN ('pending', 'ready', 'running', 'retry_wait', 'succeeded', 'failed', 'skipped', 'cancelled'));
ALTER TABLE tasks DROP CONSTRAINT tasks_type_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_type_check
    CHECK (type IN ('sum', 'delay', 'flaky', 'db_write'));
ALTER TABLE tasks ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 1 CHECK (max_attempts BETWEEN 1 AND 5);
ALTER TABLE tasks ADD COLUMN timeout_millis INTEGER NOT NULL DEFAULT 30000 CHECK (timeout_millis BETWEEN 100 AND 60000);
ALTER TABLE tasks ADD COLUMN retry_delay_millis INTEGER NOT NULL DEFAULT 100 CHECK (retry_delay_millis BETWEEN 50 AND 5000);
ALTER TABLE tasks ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count BETWEEN 0 AND 5);
ALTER TABLE tasks ADD COLUMN next_eligible_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP;
UPDATE tasks SET attempt_count = (
    SELECT COALESCE(MAX(a.attempt_number), 0) FROM attempts a WHERE a.task_id = tasks.id
);

ALTER TABLE attempts DROP CONSTRAINT attempts_attempt_number_check;
ALTER TABLE attempts ADD CONSTRAINT attempts_attempt_number_check CHECK (attempt_number BETWEEN 1 AND 5);
ALTER TABLE attempts DROP CONSTRAINT attempts_state_check;
ALTER TABLE attempts ADD CONSTRAINT attempts_state_check CHECK (state IN ('running', 'succeeded', 'failed', 'cancelled'));
ALTER TABLE attempts DROP CONSTRAINT attempts_check;
ALTER TABLE attempts ADD CONSTRAINT attempts_finished_check
    CHECK ((state = 'running' AND finished_at IS NULL)
        OR (state IN ('succeeded', 'failed', 'cancelled') AND finished_at IS NOT NULL));
ALTER TABLE attempts ADD COLUMN lease_expires_at TIMESTAMPTZ NOT NULL DEFAULT (CURRENT_TIMESTAMP + INTERVAL '5 seconds');
CREATE UNIQUE INDEX attempts_running_task_idx ON attempts (task_id) WHERE state = 'running';
CREATE INDEX attempts_expiry_idx ON attempts (lease_expires_at) WHERE state = 'running';
CREATE INDEX tasks_eligible_idx ON tasks (next_eligible_at, workflow_id) WHERE state IN ('ready', 'retry_wait');

CREATE TABLE task_effects (
    task_id UUID PRIMARY KEY REFERENCES tasks(id),
    value BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
