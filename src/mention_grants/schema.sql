CREATE TABLE submissions (
    recipient_session TEXT NOT NULL,
    message_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending','accepted','failed')),
    PRIMARY KEY (recipient_session, message_id)
);

CREATE TABLE grants (
    id TEXT PRIMARY KEY NOT NULL,
    parent_id TEXT REFERENCES grants(id),
    issuer_host TEXT NOT NULL,
    issuer_session TEXT,
    issuer_project TEXT,
    recipient_host TEXT NOT NULL,
    recipient_session TEXT NOT NULL,
    resource_host TEXT NOT NULL,
    resource_kind TEXT NOT NULL CHECK (resource_kind IN ('agent','artifact')),
    resource_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    rights INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    expires_ms INTEGER,
    revoked_ms INTEGER,
    revision INTEGER NOT NULL DEFAULT 1,
    CHECK (expires_ms IS NULL OR expires_ms > created_ms),
    CHECK ((resource_kind = 'artifact' AND rights = 8 AND version > 0)
        OR (resource_kind = 'agent' AND rights IN (1,3,5,7) AND version = 0)),
    CHECK ((parent_id IS NULL AND issuer_session IS NULL AND issuer_project IS NULL)
        OR (parent_id IS NOT NULL AND issuer_session IS NOT NULL AND issuer_project IS NOT NULL))
);

CREATE INDEX grants_recipient_resource
    ON grants(recipient_host,recipient_session,resource_host,resource_kind,resource_id,version);
CREATE INDEX grants_parent ON grants(parent_id,id);
CREATE INDEX grants_message ON grants(recipient_session,message_id);

CREATE TRIGGER validate_child BEFORE INSERT ON grants
WHEN NEW.parent_id IS NOT NULL
BEGIN
    SELECT CASE WHEN NOT EXISTS (
        SELECT 1 FROM grants p WHERE p.id = NEW.parent_id AND p.parent_id IS NULL
          AND p.revoked_ms IS NULL AND (p.expires_ms IS NULL OR p.expires_ms > NEW.created_ms)
          AND p.recipient_host = NEW.issuer_host AND p.recipient_session = NEW.issuer_session
          AND (NEW.recipient_host <> NEW.issuer_host OR NEW.recipient_session <> NEW.issuer_session)
          AND p.resource_host = NEW.resource_host AND p.resource_kind = NEW.resource_kind
          AND p.resource_id = NEW.resource_id AND p.version = NEW.version
          AND NEW.rights IN (1,8) AND (p.rights & NEW.rights) = NEW.rights
          AND (p.expires_ms IS NULL OR NEW.expires_ms <= p.expires_ms)
    ) THEN RAISE(ABORT,'child outside parent grant') END;
END;

CREATE TRIGGER revoke_children AFTER UPDATE OF revoked_ms ON grants
WHEN NEW.revoked_ms IS NOT NULL AND OLD.revoked_ms IS NULL
BEGIN
    UPDATE grants SET revoked_ms = NEW.revoked_ms, revision = revision + 1
        WHERE parent_id = NEW.id AND revoked_ms IS NULL;
END;

-- Next private preview revision
CREATE TABLE revoke_receipts (
    action_id TEXT NOT NULL PRIMARY KEY,
    grant_id TEXT NOT NULL REFERENCES grants(id),
    expected_revision INTEGER NOT NULL,
    result_json TEXT NOT NULL
);
CREATE INDEX submissions_message ON submissions(message_id,recipient_session);

-- Next private preview revision
-- Owner input and its grant intents are kept until input delivery is known.
-- A pre-existing v1/v2 submission has no dispatch record and remains inert.
CREATE TABLE submission_delivery (
    recipient_session TEXT NOT NULL,
    message_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    outcome_json TEXT,
    PRIMARY KEY (recipient_session,message_id),
    FOREIGN KEY (recipient_session,message_id) REFERENCES submissions(recipient_session,message_id)
);

-- Next private preview revision
CREATE TABLE reshare_authority (
    project_id TEXT PRIMARY KEY NOT NULL,
    deputy_session TEXT,
    revision INTEGER NOT NULL CHECK (revision > 0)
);
CREATE TABLE managed_recipients (
    project_id TEXT NOT NULL REFERENCES reshare_authority(project_id),
    manager_session TEXT NOT NULL,
    recipient_host TEXT NOT NULL,
    recipient_session TEXT NOT NULL,
    PRIMARY KEY(project_id,manager_session,recipient_host,recipient_session)
);
CREATE TABLE child_issuance (
    grant_id TEXT PRIMARY KEY NOT NULL REFERENCES grants(id),
    issuer_session TEXT NOT NULL,
    action_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK(role IN ('director','deputy')),
    authority_epoch INTEGER NOT NULL,
    binding_revision INTEGER NOT NULL,
    UNIQUE(issuer_session,action_id)
);
CREATE TABLE authority_receipts (
    project_id TEXT NOT NULL,
    action_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    result_json TEXT NOT NULL,
    PRIMARY KEY(project_id,action_id)
);

-- Next private preview revision
CREATE TABLE peer_preparations (
    id TEXT PRIMARY KEY NOT NULL,
    peer_id TEXT NOT NULL,
    peer_created_at TEXT NOT NULL,
    peer_revision INTEGER NOT NULL,
    action_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    intent_json TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    expires_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('prepared','committed','revoked')),
    grant_id TEXT NOT NULL UNIQUE,
    UNIQUE(peer_id,action_id)
);
CREATE INDEX peer_preparations_expiry ON peer_preparations(state,expires_ms);
CREATE TABLE pending_peer_uses (
    use_id TEXT PRIMARY KEY NOT NULL,
    grant_id TEXT NOT NULL REFERENCES grants(id),
    peer_id TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    expires_ms INTEGER NOT NULL
);
CREATE INDEX pending_peer_uses_expiry ON pending_peer_uses(expires_ms);
CREATE TABLE peer_grants (
    grant_id TEXT PRIMARY KEY NOT NULL REFERENCES grants(id),
    peer_id TEXT NOT NULL,
    peer_created_at TEXT NOT NULL,
    peer_revision INTEGER NOT NULL,
    side TEXT NOT NULL CHECK(side IN ('recipient','resource')),
    digest TEXT NOT NULL,
    revision INTEGER NOT NULL
);
CREATE TABLE peer_revocations (
    grant_id TEXT NOT NULL REFERENCES peer_grants(grant_id),
    revision INTEGER NOT NULL,
    acknowledged_ms INTEGER,
    PRIMARY KEY(grant_id,revision)
);
CREATE TABLE peer_commit_receipts (
    recipient_session TEXT NOT NULL,
    message_id TEXT NOT NULL,
    chip_id TEXT NOT NULL,
    grant_id TEXT NOT NULL UNIQUE,
    peer_id TEXT NOT NULL,
    peer_created_at TEXT NOT NULL,
    peer_revision INTEGER NOT NULL,
    digest TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    expires_ms INTEGER,
    PRIMARY KEY(recipient_session,message_id,chip_id),
    FOREIGN KEY(recipient_session,message_id) REFERENCES submissions(recipient_session,message_id)
);

-- Next private preview revision
CREATE TRIGGER queue_peer_revocation AFTER UPDATE OF revoked_ms ON grants
WHEN OLD.revoked_ms IS NULL AND NEW.revoked_ms IS NOT NULL
BEGIN
    INSERT OR IGNORE INTO peer_revocations(grant_id,revision)
        SELECT grant_id,NEW.revision FROM peer_grants WHERE grant_id=NEW.id;
END;
INSERT OR IGNORE INTO peer_revocations(grant_id,revision)
    SELECT p.grant_id,g.revision FROM peer_grants p JOIN grants g ON g.id=p.grant_id
    WHERE g.revoked_ms IS NOT NULL;
ALTER TABLE peer_revocations ADD COLUMN retry_after_ms INTEGER NOT NULL DEFAULT 0;
CREATE TABLE peer_compensations (
    grant_id TEXT PRIMARY KEY NOT NULL REFERENCES peer_commit_receipts(grant_id),
    acknowledged_ms INTEGER,
    retry_after_ms INTEGER NOT NULL DEFAULT 0
);
CREATE TRIGGER compensate_failed_submission AFTER UPDATE OF state ON submissions
WHEN NEW.state='failed'
BEGIN
    INSERT OR IGNORE INTO peer_compensations(grant_id)
        SELECT grant_id FROM peer_commit_receipts WHERE recipient_session=NEW.recipient_session AND message_id=NEW.message_id;
END;
CREATE TRIGGER compensate_late_receipt AFTER INSERT ON peer_commit_receipts
WHEN EXISTS (SELECT 1 FROM submissions WHERE recipient_session=NEW.recipient_session AND message_id=NEW.message_id AND state='failed')
BEGIN
    INSERT OR IGNORE INTO peer_compensations(grant_id) VALUES (NEW.grant_id);
END;
INSERT INTO peer_compensations(grant_id)
    SELECT r.grant_id FROM peer_commit_receipts r JOIN submissions s USING(recipient_session,message_id) WHERE s.state='failed';
CREATE VIEW pending_peer_revocations AS
    SELECT q.grant_id,p.digest,q.revision,p.peer_created_at,p.peer_id,q.retry_after_ms,0 AS compensation
        FROM peer_revocations q JOIN peer_grants p USING(grant_id) WHERE q.acknowledged_ms IS NULL
    UNION ALL
    SELECT q.grant_id,p.digest,2,p.peer_created_at,p.peer_id,q.retry_after_ms,1
        FROM peer_compensations q JOIN peer_commit_receipts p USING(grant_id) WHERE q.acknowledged_ms IS NULL;

-- Next private preview revision
CREATE TABLE outgoing_peer_preparations (
    peer_id TEXT NOT NULL,
    peer_created_at TEXT NOT NULL,
    preparation_id TEXT NOT NULL,
    recipient_session TEXT NOT NULL,
    message_id TEXT NOT NULL,
    chip_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    retry_after_ms INTEGER NOT NULL DEFAULT 0,
    aborted_ms INTEGER,
    PRIMARY KEY(peer_id,peer_created_at,preparation_id),
    FOREIGN KEY(recipient_session,message_id) REFERENCES submissions(recipient_session,message_id)
);
CREATE INDEX outgoing_peer_preparations_retry ON outgoing_peer_preparations(peer_id,retry_after_ms)
    WHERE aborted_ms IS NULL;

-- Next private preview revision
CREATE TABLE peer_contact_operations (
    peer_id TEXT NOT NULL,
    peer_created_at TEXT NOT NULL,
    operation TEXT NOT NULL CHECK(operation IN ('message','delegate')),
    operation_id TEXT NOT NULL,
    side TEXT NOT NULL CHECK(side IN ('resource','recipient')),
    grant_id TEXT NOT NULL REFERENCES grants(id),
    digest TEXT NOT NULL,
    PRIMARY KEY(peer_id,peer_created_at,side,operation,operation_id)
);
CREATE TABLE peer_contact_checks (
    use_id TEXT PRIMARY KEY NOT NULL,
    expires_ms INTEGER NOT NULL
);
CREATE INDEX peer_contact_checks_expiry ON peer_contact_checks(expires_ms);

-- Next private preview revision
CREATE TABLE peer_managed_recipients (
    project_id TEXT NOT NULL REFERENCES reshare_authority(project_id),
    manager_host TEXT NOT NULL,
    manager_session TEXT NOT NULL,
    recipient_host TEXT NOT NULL,
    recipient_session TEXT NOT NULL,
    peer_id TEXT NOT NULL,
    peer_created_at TEXT NOT NULL,
    PRIMARY KEY(project_id,manager_host,manager_session,recipient_host,recipient_session)
);

-- Next private preview revision
-- A participant's durable receipt binds a child proposal to its original
-- pairing and policy generations. A prepared child conveys no authority.
CREATE TABLE peer_child_decisions (
    child_id TEXT PRIMARY KEY NOT NULL,
    source_host TEXT NOT NULL,
    source_session TEXT NOT NULL,
    action_id TEXT NOT NULL,
    parent_id TEXT NOT NULL,
    target_host TEXT NOT NULL,
    target_session TEXT NOT NULL,
    resource_host TEXT NOT NULL,
    ticket_json TEXT NOT NULL,
    ticket_digest TEXT NOT NULL,
    pairings_json TEXT NOT NULL,
    phase TEXT NOT NULL CHECK(phase IN ('prepared','active','revoked')),
    prepared_until_ms INTEGER NOT NULL,
    UNIQUE(source_host, source_session, action_id)
);
CREATE INDEX peer_children_parent ON peer_child_decisions(parent_id, phase);
CREATE INDEX peer_children_target ON peer_child_decisions(target_host, target_session, phase);
CREATE INDEX peer_children_pending ON peer_child_decisions(source_host, prepared_until_ms) WHERE phase='prepared';
CREATE TABLE peer_child_uses (
    use_id TEXT PRIMARY KEY NOT NULL,
    child_id TEXT REFERENCES peer_child_decisions(child_id) NOT NULL,
    digest TEXT NOT NULL,
    expires_ms INTEGER NOT NULL
);
CREATE INDEX peer_child_uses_expiry ON peer_child_uses(expires_ms);

-- Next private preview revision
ALTER TABLE peer_child_decisions ADD COLUMN endorsed_ms INTEGER;
ALTER TABLE peer_child_decisions ADD COLUMN completed_ms INTEGER;
ALTER TABLE peer_child_decisions ADD COLUMN revoked_ms INTEGER;
CREATE TABLE peer_child_revocations (
    child_id TEXT NOT NULL REFERENCES peer_child_decisions(child_id),
    peer_id TEXT NOT NULL,
    peer_created_at TEXT NOT NULL,
    acknowledged_ms INTEGER,
    retry_after_ms INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(child_id, peer_id)
);
CREATE INDEX peer_child_revoke_due ON peer_child_revocations(peer_id,retry_after_ms)
    WHERE acknowledged_ms IS NULL;
CREATE TRIGGER cascade_peer_child_tombstone AFTER UPDATE OF revoked_ms ON grants
WHEN OLD.revoked_ms IS NULL AND NEW.revoked_ms IS NOT NULL
BEGIN
    UPDATE peer_child_decisions SET phase='revoked',revoked_ms=NEW.revoked_ms
        WHERE (child_id=NEW.id OR parent_id=NEW.id) AND phase<>'revoked';
END;
CREATE TRIGGER queue_peer_child_tombstone AFTER UPDATE OF phase ON peer_child_decisions
WHEN NEW.phase='revoked' AND OLD.phase<>'revoked'
BEGIN
    UPDATE grants SET revoked_ms=NEW.revoked_ms,revision=revision+1
        WHERE id=NEW.child_id AND revoked_ms IS NULL;
    INSERT OR IGNORE INTO peer_child_revocations(child_id,peer_id,peer_created_at)
        SELECT NEW.child_id,json_extract(value,'$.peerId'),json_extract(value,'$.createdAt')
        FROM json_each(NEW.pairings_json);
END;
CREATE VIEW grant_owner_rows AS
    SELECT * FROM grants
    UNION ALL
    SELECT child_id,parent_id,source_host,source_session,json_extract(ticket_json,'$.projectId'),
        target_host,target_session,resource_host,json_extract(ticket_json,'$.resource.kind'),
        coalesce(json_extract(ticket_json,'$.resource.artifactId'),json_extract(ticket_json,'$.resource.agent.sessionId')),
        coalesce(json_extract(ticket_json,'$.resource.version'),0),
        CASE json_extract(ticket_json,'$.resource.kind') WHEN 'artifact' THEN 8 ELSE 1 END,
        json_extract(ticket_json,'$.originMessageId'),json_extract(ticket_json,'$.createdMs'),
        json_extract(ticket_json,'$.expiresMs'),revoked_ms,CASE WHEN revoked_ms IS NULL THEN 1 ELSE 2 END
    FROM peer_child_decisions d WHERE phase IN ('active','revoked')
        AND NOT EXISTS(SELECT 1 FROM grants g WHERE g.id=d.child_id);
-- Owner receipts can address either an ordinary grant or a destination-only
-- child. The transaction resolves the target through grant_owner_rows.
ALTER TABLE revoke_receipts RENAME TO old_revoke_receipts;
CREATE TABLE revoke_receipts (
    action_id TEXT NOT NULL PRIMARY KEY,
    grant_id TEXT NOT NULL,
    expected_revision INTEGER NOT NULL,
    result_json TEXT NOT NULL
);
INSERT INTO revoke_receipts SELECT * FROM old_revoke_receipts;
DROP TABLE old_revoke_receipts;

-- Next private preview revision
-- Root identities are committed before native dispatch. Only confirmed
-- submissions confer rights. Resource-host mirrors still require a live
-- recipient-side decision on every use.
CREATE VIEW provisional_grants AS
    SELECT g.id FROM grants g JOIN submissions s
    ON s.recipient_session=g.recipient_session AND s.message_id=g.message_id
    WHERE s.state='pending' AND g.parent_id IS NULL
    AND (g.recipient_host=g.resource_host OR EXISTS(SELECT 1 FROM peer_grants p WHERE p.grant_id=g.id AND p.side='recipient'));
CREATE VIEW effective_grants AS
    SELECT g.* FROM grants g WHERE NOT EXISTS(SELECT 1 FROM provisional_grants p WHERE p.id=g.id OR p.id=g.parent_id);
