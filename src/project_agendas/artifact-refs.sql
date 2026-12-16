-- Optional extension. Older agenda stores ignore these objects and retain
-- their original user_version and migration checksums.
CREATE TABLE IF NOT EXISTS agenda_artifact_refs(
    project TEXT NOT NULL, agenda TEXT NOT NULL, ref TEXT NOT NULL,
    audience TEXT NOT NULL CHECK(audience IN ('owner','team')),
    attached_by TEXT NOT NULL,
    PRIMARY KEY(project,agenda,ref),
    FOREIGN KEY(project,agenda,ref) REFERENCES agenda_refs(project,agenda,id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS agenda_detached_artifacts(
    project TEXT NOT NULL, agenda TEXT NOT NULL, artifact_id TEXT NOT NULL,
    owner_detached INTEGER NOT NULL CHECK(owner_detached IN (0,1)),
    PRIMARY KEY(project,agenda,artifact_id),
    FOREIGN KEY(project,agenda) REFERENCES agendas(project,id) ON DELETE CASCADE
);

-- r335 can still remove these rows. If it did not record the actor, hold the
-- removal until an owner or project manager explicitly restores the link.
CREATE TRIGGER IF NOT EXISTS agenda_artifact_refs_removed BEFORE DELETE ON agenda_refs
WHEN EXISTS (SELECT 1 FROM agenda_artifact_refs m WHERE m.project=OLD.project AND m.agenda=OLD.agenda AND m.ref=OLD.id)
 AND EXISTS (SELECT 1 FROM agendas a WHERE a.project=OLD.project AND a.id=OLD.agenda)
BEGIN
    INSERT OR IGNORE INTO agenda_detached_artifacts(project,agenda,artifact_id,owner_detached)
    VALUES (OLD.project,OLD.agenda,json_extract(OLD.target,'$.artifactId'),1);
END;
