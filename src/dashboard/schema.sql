CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    pipeline TEXT NOT NULL DEFAULT '',
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    repository_url TEXT NOT NULL DEFAULT '',
    commit_sha TEXT NOT NULL DEFAULT '',
    outcome TEXT NOT NULL DEFAULT 'running',
    publication TEXT NOT NULL DEFAULT 'unknown',
    stages_json TEXT NOT NULL DEFAULT '[]',
    log_bytes INTEGER NOT NULL DEFAULT 0,
    truncated INTEGER NOT NULL DEFAULT 0,
    capture_error TEXT NOT NULL DEFAULT ''
);

CREATE INDEX runs_started_at_id ON runs(started_at DESC, id DESC);
CREATE INDEX runs_pipeline_started_at_id ON runs(pipeline, started_at DESC, id DESC);

CREATE TABLE attempts (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    runner_index INTEGER NOT NULL,
    runner_type TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    outcome TEXT NOT NULL DEFAULT 'running',
    error TEXT NOT NULL DEFAULT '',
    UNIQUE(run_id, runner_index, attempt)
);

CREATE INDEX attempts_run_id ON attempts(run_id, runner_index, attempt);

CREATE TABLE log_events (
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    sequence INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    stream TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY(run_id, sequence)
);

CREATE INDEX log_events_created_at ON log_events(created_at);

CREATE TABLE component_log_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline TEXT NOT NULL DEFAULT '',
    component_id TEXT NOT NULL,
    component_type TEXT NOT NULL,
    event_id TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    data TEXT NOT NULL,
    bytes INTEGER NOT NULL
);

CREATE INDEX component_log_events_component_id_id ON component_log_events(component_id, id);
CREATE INDEX component_log_events_pipeline_component_id_id ON component_log_events(pipeline, component_id, id);
CREATE INDEX component_log_events_event_id ON component_log_events(component_id, event_id);
