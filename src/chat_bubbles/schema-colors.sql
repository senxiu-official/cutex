CREATE TABLE cutex_chat_bubble_colors (
    viewer_id TEXT NOT NULL,
    publisher_id TEXT NOT NULL,
    pack_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    light_text TEXT,
    light_fill TEXT,
    dark_text TEXT,
    dark_fill TEXT,
    PRIMARY KEY (viewer_id, publisher_id, pack_id)
) WITHOUT ROWID;
CREATE INDEX cutex_chat_bubble_colors_series ON cutex_chat_bubble_colors(publisher_id, pack_id);
CREATE TABLE cutex_chat_bubble_colors_schema (
    version INTEGER PRIMARY KEY CHECK (version = 1),
    sha256 TEXT NOT NULL
);
CREATE TABLE cutex_chat_bubble_color_revisions (
    viewer_id TEXT PRIMARY KEY,
    last_revision INTEGER NOT NULL CHECK (last_revision > 0)
) WITHOUT ROWID;
CREATE TRIGGER cutex_chat_bubble_colors_prune AFTER DELETE ON cutex_chat_bubble_packs
WHEN NOT EXISTS (
    SELECT 1 FROM cutex_chat_bubble_packs WHERE uploaded_by=old.uploaded_by AND id=old.id
) BEGIN
    DELETE FROM cutex_chat_bubble_colors WHERE publisher_id=old.uploaded_by AND pack_id=old.id;
END;
