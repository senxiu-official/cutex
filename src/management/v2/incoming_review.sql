CREATE TABLE IF NOT EXISTS incoming_hold (
    session TEXT PRIMARY KEY,
    body TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS incoming_item (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    session TEXT NOT NULL,
    input_id TEXT NOT NULL,
    body TEXT NOT NULL,
    visible INTEGER NOT NULL CHECK (visible IN (0, 1)),
    UNIQUE (session, input_id)
);
CREATE INDEX IF NOT EXISTS incoming_item_visible ON incoming_item(session, seq) WHERE visible=1;
CREATE INDEX IF NOT EXISTS incoming_item_identity ON incoming_item(input_id);

CREATE TABLE IF NOT EXISTS incoming_action (
    session TEXT NOT NULL,
    action_id TEXT NOT NULL,
    method TEXT NOT NULL,
    request TEXT NOT NULL,
    response TEXT NOT NULL,
    PRIMARY KEY (session, action_id)
);

CREATE TABLE IF NOT EXISTS incoming_replay (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    session TEXT NOT NULL,
    input_id TEXT NOT NULL,
    body TEXT NOT NULL,
    accepted INTEGER NOT NULL DEFAULT 0 CHECK (accepted IN (0, 1)),
    UNIQUE (session, input_id)
);
CREATE INDEX IF NOT EXISTS incoming_replay_pending ON incoming_replay(session, seq) WHERE accepted=0;

CREATE TABLE IF NOT EXISTS revert_review (
    session TEXT NOT NULL,
    review_id TEXT NOT NULL,
    active INTEGER NOT NULL CHECK (active IN (0, 1)),
    body TEXT NOT NULL,
    PRIMARY KEY (session, review_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS revert_review_active ON revert_review(session) WHERE active=1;

CREATE TABLE IF NOT EXISTS incoming_bus_claim (
    session TEXT NOT NULL,
    input_id TEXT NOT NULL,
    PRIMARY KEY (session, input_id)
);

PRAGMA user_version=3;
