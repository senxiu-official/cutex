CREATE TABLE agenda_settings(
    project TEXT PRIMARY KEY,
    choice TEXT NOT NULL CHECK(choice IN ('inherit','on','off')),
    revision INTEGER NOT NULL CHECK(revision > 0)
);
CREATE TABLE agendas(
    project TEXT NOT NULL, id TEXT NOT NULL, title TEXT NOT NULL, goal TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('open','paused','closed')), status_line TEXT, status_as_of TEXT,
    status_by TEXT, notes TEXT, closed_at TEXT, closed_by TEXT, closed_role TEXT, pin_order INTEGER,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, revision INTEGER NOT NULL,
    PRIMARY KEY(project,id)
);
CREATE INDEX agendas_by_state ON agendas(project,state,pin_order,updated_at,id);
CREATE TABLE agenda_refs(
    project TEXT NOT NULL, agenda TEXT NOT NULL, id TEXT NOT NULL, position INTEGER NOT NULL,
    label TEXT NOT NULL, kind TEXT NOT NULL, target TEXT NOT NULL,
    PRIMARY KEY(project,agenda,id),
    FOREIGN KEY(project,agenda) REFERENCES agendas(project,id) ON DELETE CASCADE
);
CREATE INDEX agenda_refs_by_order ON agenda_refs(project,agenda,position,id);
CREATE TABLE agenda_events(
    seq INTEGER PRIMARY KEY AUTOINCREMENT, project TEXT NOT NULL, agenda TEXT,
    at TEXT NOT NULL, actor TEXT NOT NULL, kind TEXT NOT NULL, source_key TEXT,
    payload TEXT NOT NULL, UNIQUE(project,source_key)
);
CREATE INDEX agenda_events_by_agenda ON agenda_events(project,agenda,seq);
CREATE TABLE agenda_actions(
    project TEXT NOT NULL, actor TEXT NOT NULL, id TEXT NOT NULL,
    digest TEXT NOT NULL, response TEXT NOT NULL, PRIMARY KEY(project,actor,id)
);
CREATE TABLE agenda_bindings(
    project TEXT NOT NULL, host TEXT NOT NULL, ask_id TEXT NOT NULL, agenda TEXT,
    revision INTEGER NOT NULL, last_action TEXT NOT NULL,
    PRIMARY KEY(project,host,ask_id)
);
CREATE INDEX agenda_bindings_by_agenda ON agenda_bindings(project,agenda);
CREATE TABLE agenda_project_order(project TEXT PRIMARY KEY, revision INTEGER NOT NULL);
CREATE TABLE agenda_migrations(version INTEGER PRIMARY KEY, checksum TEXT NOT NULL);
