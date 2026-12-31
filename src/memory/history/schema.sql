BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS memory_versions(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, project TEXT NOT NULL, id TEXT UNIQUE NOT NULL,
 file TEXT NOT NULL, operation TEXT NOT NULL, source TEXT NOT NULL, created TEXT NOT NULL,
 prev TEXT, effective TEXT, body TEXT, hash TEXT, stamp TEXT NOT NULL, topic_date TEXT,
 author TEXT, session TEXT, thread TEXT, turn TEXT, instance TEXT,
 redacted INTEGER NOT NULL DEFAULT 0, retired INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS memory_file ON memory_versions(project,file,seq);
CREATE INDEX IF NOT EXISTS memory_turn ON memory_versions(project,session,thread,turn,retired);
CREATE INDEX IF NOT EXISTS memory_page ON memory_versions(project,seq);
CREATE TABLE IF NOT EXISTS memory_calls(
 id TEXT PRIMARY KEY, project TEXT NOT NULL, file TEXT NOT NULL, session TEXT NOT NULL,
 thread TEXT NOT NULL, turn TEXT NOT NULL, call_id TEXT NOT NULL, generation INTEGER NOT NULL,
 author TEXT NOT NULL, operation TEXT NOT NULL, head TEXT, started INTEGER NOT NULL,
 contested INTEGER NOT NULL, done INTEGER NOT NULL DEFAULT 0, verified INTEGER NOT NULL DEFAULT 0,
 instance TEXT NOT NULL, retired_by TEXT, subagent INTEGER NOT NULL DEFAULT 0,
 UNIQUE(project,instance,call_id,file));
CREATE INDEX IF NOT EXISTS memory_instance ON memory_calls(session,thread,turn,retired_by,project);
CREATE INDEX IF NOT EXISTS memory_retirement ON memory_calls(retired_by) WHERE retired_by IS NOT NULL;
CREATE INDEX IF NOT EXISTS memory_instance_versions ON memory_versions(instance) WHERE instance IS NOT NULL;
CREATE INDEX IF NOT EXISTS memory_pending ON memory_calls(project,done,file);
CREATE TABLE IF NOT EXISTS memory_actions(
 project TEXT NOT NULL, action TEXT NOT NULL, request TEXT NOT NULL, result TEXT, PRIMARY KEY(project,action));
CREATE TABLE IF NOT EXISTS memory_plans(
 project TEXT NOT NULL, review TEXT NOT NULL, action TEXT NOT NULL, plan TEXT NOT NULL,
 PRIMARY KEY(project,review,action));
CREATE TABLE IF NOT EXISTS memory_corrections(
 project TEXT NOT NULL, session TEXT NOT NULL, message TEXT NOT NULL, fresh INTEGER NOT NULL DEFAULT 1,
 delivered INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(project,session));
CREATE TABLE IF NOT EXISTS memory_rewinds(
 project TEXT NOT NULL, action TEXT PRIMARY KEY, session TEXT NOT NULL,
 started INTEGER NOT NULL, files TEXT NOT NULL, result TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS memory_rewind_active ON memory_rewinds(project) WHERE result IS NULL;
CREATE TABLE IF NOT EXISTS memory_executors(
 project TEXT NOT NULL, id TEXT PRIMARY KEY, pid INTEGER NOT NULL, launched TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS memory_executor_project ON memory_executors(project);
CREATE TRIGGER IF NOT EXISTS memory_call_finished AFTER UPDATE OF done ON memory_calls WHEN NEW.done=1
 BEGIN DELETE FROM memory_executors WHERE id=NEW.id; END;
CREATE TRIGGER IF NOT EXISTS memory_rewind_finished AFTER UPDATE OF result ON memory_rewinds WHEN NEW.result IS NOT NULL
 BEGIN DELETE FROM memory_executors WHERE id=NEW.action; END;
CREATE TRIGGER IF NOT EXISTS memory_rewind_cancelled AFTER DELETE ON memory_rewinds
 BEGIN DELETE FROM memory_executors WHERE id=OLD.action; END;
PRAGMA user_version=2;
COMMIT;
