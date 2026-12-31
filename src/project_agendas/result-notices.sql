CREATE TABLE agenda_result_receipts(
    project TEXT NOT NULL, agenda TEXT NOT NULL, recipient TEXT NOT NULL,
    evidence TEXT NOT NULL, occurrence TEXT NOT NULL, scope TEXT, summary TEXT,
    PRIMARY KEY(project,agenda,recipient,evidence)
);
CREATE TABLE agenda_member_results(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    project TEXT NOT NULL, agenda TEXT NOT NULL, host TEXT NOT NULL, ask_id TEXT NOT NULL,
    evidence TEXT NOT NULL, switch_revision INTEGER NOT NULL, delivered INTEGER NOT NULL DEFAULT 0,
    UNIQUE(project,agenda,evidence)
);
CREATE INDEX agenda_member_results_pending ON agenda_member_results(project,switch_revision,seq)
    WHERE delivered=0;
CREATE TABLE agenda_result_batches(
    project TEXT PRIMARY KEY, scope TEXT NOT NULL, through_seq INTEGER NOT NULL,
    packet_id TEXT NOT NULL, blocks TEXT NOT NULL
);
