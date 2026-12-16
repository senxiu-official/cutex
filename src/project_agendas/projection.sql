CREATE TABLE agenda_origins(
    project TEXT NOT NULL, host TEXT NOT NULL, ask_id TEXT NOT NULL,
    requester TEXT NOT NULL, request_digest TEXT NOT NULL,
    PRIMARY KEY(host,ask_id)
);
CREATE INDEX agenda_origins_by_project ON agenda_origins(project,host,ask_id);
CREATE TABLE agenda_work(
    project TEXT NOT NULL, host TEXT NOT NULL, ask_id TEXT NOT NULL,
    parent_kind TEXT NOT NULL CHECK(parent_kind IN ('root','verified','unknown')),
    parent_id TEXT, follow_up TEXT, title TEXT NOT NULL, state TEXT NOT NULL,
    source_revision INTEGER NOT NULL, activity_at TEXT NOT NULL,
    result_at TEXT, result_preview TEXT, answer_revision INTEGER,
    hydrated INTEGER NOT NULL DEFAULT 0, requester TEXT, target TEXT,
    PRIMARY KEY(project,host,ask_id)
);
CREATE INDEX agenda_work_by_parent ON agenda_work(project,host,parent_id);
CREATE INDEX agenda_work_by_follow_up ON agenda_work(project,host,follow_up);
CREATE TABLE agenda_history(
    project TEXT PRIMARY KEY, after_key TEXT NOT NULL DEFAULT '',
    complete INTEGER NOT NULL DEFAULT 0, partial INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE agenda_work_events(
    seq INTEGER PRIMARY KEY REFERENCES agenda_events(seq),
    project TEXT NOT NULL, host TEXT NOT NULL, ask_id TEXT NOT NULL
);
CREATE INDEX agenda_work_events_by_ask ON agenda_work_events(project,host,ask_id,seq);
ALTER TABLE agenda_bindings ADD COLUMN explicit INTEGER NOT NULL DEFAULT 1;
CREATE TABLE agenda_members(
    project TEXT NOT NULL, host TEXT NOT NULL, ask_id TEXT NOT NULL,
    agenda TEXT NOT NULL, selected_at TEXT NOT NULL,
    PRIMARY KEY(project,host,ask_id)
);
CREATE INDEX agenda_members_by_agenda ON agenda_members(project,agenda,host,ask_id);
INSERT INTO agenda_members SELECT project,host,ask_id,agenda,ask_id FROM agenda_bindings WHERE agenda IS NOT NULL;
CREATE TABLE agenda_source_cursor(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), stream TEXT NOT NULL, cursor TEXT NOT NULL,
    history_gap INTEGER NOT NULL
);
CREATE TABLE agenda_selections(
    project TEXT NOT NULL, actor TEXT NOT NULL, action_id TEXT NOT NULL, operation TEXT NOT NULL,
    selector TEXT NOT NULL, agenda TEXT, digest TEXT NOT NULL, applied_ask TEXT,
    approval_id TEXT, expected_binding INTEGER, host TEXT, ask_id TEXT, control_digest TEXT,
    PRIMARY KEY(actor,operation,action_id)
);
CREATE INDEX agenda_pending_approvals ON agenda_selections(project,approval_id)
    WHERE operation='approval' AND applied_ask IS NULL;
CREATE TABLE agenda_candidates(
    project TEXT NOT NULL, host TEXT NOT NULL, ask_id TEXT NOT NULL,
    actor TEXT NOT NULL, action_id TEXT NOT NULL, operation TEXT NOT NULL, request_digest TEXT NOT NULL,
    PRIMARY KEY(host,ask_id,operation)
);
