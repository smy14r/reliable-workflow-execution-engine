ALTER TABLE tasks DROP CONSTRAINT tasks_workflow_id_key;
ALTER TABLE tasks DROP CONSTRAINT tasks_state_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_state_check
    CHECK (state IN ('pending', 'ready', 'running', 'succeeded', 'failed', 'skipped'));
ALTER TABLE tasks ADD CONSTRAINT tasks_workflow_task_key UNIQUE (workflow_id, task_key);
ALTER TABLE tasks ADD CONSTRAINT tasks_id_workflow_key UNIQUE (id, workflow_id);

CREATE INDEX tasks_workflow_state_idx ON tasks (workflow_id, state, task_key);

CREATE TABLE task_dependencies (
    workflow_id UUID NOT NULL,
    task_id UUID NOT NULL,
    depends_on_id UUID NOT NULL,
    PRIMARY KEY (task_id, depends_on_id),
    FOREIGN KEY (task_id, workflow_id) REFERENCES tasks(id, workflow_id),
    FOREIGN KEY (depends_on_id, workflow_id) REFERENCES tasks(id, workflow_id),
    CHECK (task_id <> depends_on_id)
);

CREATE INDEX task_dependencies_workflow_idx ON task_dependencies (workflow_id);
