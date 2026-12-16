CREATE TABLE cutex_chat_bubble_packs (
    sha256 TEXT PRIMARY KEY,
    id TEXT NOT NULL,
    version TEXT NOT NULL,
    name TEXT NOT NULL,
    uploaded_by TEXT NOT NULL,
    added_at TEXT NOT NULL,
    animated INTEGER NOT NULL CHECK (animated IN (0, 1)),
    bytes INTEGER NOT NULL CHECK (bytes BETWEEN 1 AND 4194304),
    UNIQUE (uploaded_by, id, version)
);
CREATE TABLE cutex_chat_bubble_users (
    user_id TEXT PRIMARY KEY,
    sha256 TEXT REFERENCES cutex_chat_bubble_packs(sha256) ON DELETE SET NULL,
    enabled INTEGER NOT NULL CHECK (enabled IN (0, 1))
);
CREATE INDEX cutex_chat_bubble_users_by_pack ON cutex_chat_bubble_users(sha256);
CREATE TABLE cutex_chat_bubble_assistants (
    assistant_id TEXT PRIMARY KEY REFERENCES pa_assistants(id) ON DELETE CASCADE,
    sha256 TEXT NOT NULL REFERENCES cutex_chat_bubble_packs(sha256)
);
CREATE INDEX cutex_chat_bubble_assistants_by_pack ON cutex_chat_bubble_assistants(sha256);
CREATE TABLE cutex_chat_bubble_removals (
    sha256 TEXT PRIMARY KEY
);
CREATE TABLE cutex_chat_bubble_migration (
    version INTEGER PRIMARY KEY CHECK (version = 1),
    sha256 TEXT NOT NULL,
    stored_bytes INTEGER NOT NULL DEFAULT 0 CHECK (stored_bytes >= 0)
);
CREATE TRIGGER cutex_chat_bubble_pack_added AFTER INSERT ON cutex_chat_bubble_packs BEGIN
    UPDATE cutex_chat_bubble_migration SET stored_bytes=stored_bytes+new.bytes WHERE version=1;
END;
CREATE TRIGGER cutex_chat_bubble_pack_removed AFTER DELETE ON cutex_chat_bubble_packs BEGIN
    UPDATE cutex_chat_bubble_migration SET stored_bytes=stored_bytes-old.bytes WHERE version=1;
END;
