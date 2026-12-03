use crate::asks::store::AskError;
use crate::asks::tools::ToolContext;
use rusqlite::params;
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) const LIST: &str = "mention_grant_list";
pub(crate) const RESHARE: &str = "mention_grant_reshare";

pub(crate) fn definitions() -> [Value; 2] {
    [
        json!({"name":LIST,"description":"List your owner-issued read grants, their resources and expiry. Use a grant id to share read access within a project you currently direct or deputize.",
        "inputSchema":{"type":"object","properties":{"cursor":{"type":"string","maxLength":128}},"additionalProperties":false}}),
        json!({"name":RESHARE,"description":"Give one current project member or managed agent read-only access derived from your owner-issued grant. The owner can revoke it. Child recipients cannot pass it on.",
        "inputSchema":{"type":"object","required":["parent_id","target","project_id"],"properties":{"parent_id":{"type":"string"},
        "target":{"type":"object","required":["host_id","session_id"],"properties":{"host_id":{"type":"string"},"session_id":{"type":"string"}},"additionalProperties":false},
        "project_id":{"type":"string"},"action_id":{"type":"string","maxLength":128}},"additionalProperties":false}}),
    ]
}

pub(crate) fn handle(
    ctx: &ToolContext<'_>,
    tool: &str,
    args: Value,
    action: &str,
) -> Result<Value, AskError> {
    let invalid = || AskError::new("invalidIntent", "Invalid mention grant arguments");
    let unavailable = || AskError::new("persistenceUnavailable", "The grant store is unavailable");
    let mut db = crate::config::paths::runtime_dir()
        .and_then(|p| super::open(&p.join("mention-grants")))
        .map_err(|_| unavailable())?;
    let host = crate::peers::pair::host();
    let now = chrono::Utc::now().timestamp_millis();
    if tool == LIST {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            cursor: Option<String>,
        }
        let args: Args = serde_json::from_value(args).map_err(|_| invalid())?;
        let cursor = args.cursor.unwrap_or_default();
        if cursor.len() > 128 {
            return Err(invalid());
        }
        let mut q=db.prepare("SELECT id FROM effective_grants WHERE parent_id IS NULL AND recipient_host=?1 AND recipient_session=?2
            AND revoked_ms IS NULL AND (expires_ms IS NULL OR expires_ms>?3) AND id>?4 ORDER BY id LIMIT 51").map_err(|_|unavailable())?;
        let ids = q
            .query_map(params![host, ctx.caller, now, cursor], |r| {
                r.get::<_, String>(0)
            })
            .map_err(|_| unavailable())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| unavailable())?;
        let mut items = Vec::new();
        for id in ids.iter().take(50) {
            let g = super::views::detail(&db, id, now)
                .map_err(|_| unavailable())?
                .ok_or_else(unavailable)?;
            let right = if g["resource"]["kind"] == "artifact" {
                "read"
            } else {
                "see"
            };
            items.push(json!({"grant_id":id,"resource":g["resource"],"right":right,"expires_at":g["expiresAt"]}));
        }
        return Ok(json!({"items":items,"next_cursor":if ids.len()>50{ids.get(49)}else{None}}));
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Target {
        host_id: String,
        session_id: String,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Args {
        parent_id: String,
        target: Target,
        project_id: String,
        action_id: Option<String>,
    }
    let args: Args = serde_json::from_value(args).map_err(|_| invalid())?;
    if args.action_id.as_deref().is_some_and(|id| id != action) {
        return Err(invalid());
    }
    let local_resource: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM grants WHERE id=?1 AND resource_host=?2
        AND recipient_host=?2 AND recipient_session=?3 AND parent_id IS NULL)",
            params![args.parent_id, host, ctx.caller],
            |row| row.get(0),
        )
        .map_err(|_| unavailable())?;
    if args.target.host_id != host || !local_resource {
        return super::peer_child::issue(
            &mut db,
            ctx.caller,
            super::wire::Agent {
                host_id: args.target.host_id,
                session_id: args.target.session_id,
            },
            &args.project_id,
            &args.parent_id,
            action,
        );
    }
    let project =
        crate::agent_management::ProjectId::new(&args.project_id).map_err(|_| invalid())?;
    let directory = ctx.world.directory()?;
    if !directory
        .get(&args.target.session_id)
        .is_some_and(|a| !a.archived && a.agent_enabled)
    {
        return Err(AskError::new("resourceNotFound", "Unknown target"));
    }
    crate::director_address::with_role_action(|snapshot, _| {
        if !crate::memory::project_is_known(snapshot, &project) {
            return Err(AskError::new("roleChanged", "Project unavailable"));
        }
        let authority = snapshot.projects.get(&project);
        let director =
            authority.is_some_and(|a| a.authorized_director_session.as_str() == ctx.caller);
        let member = crate::memory::project_for_session(snapshot, &args.target.session_id).as_ref()
            == Some(&project);
        super::reshare::issue_local(
            &mut db,
            &host,
            ctx.caller,
            &args.parent_id,
            &args.project_id,
            &args.target.session_id,
            action,
            director,
            authority.map_or(0, |a| a.authority_epoch),
            member,
            now,
        )
        .map_err(|e| {
            let code = match e.to_string().as_str() {
                "roleChanged" => "roleChanged",
                "grantNotFound" => "grantNotFound",
                "actionConflict" => "actionConflict",
                "targetOutsideManagement" => "targetOutsideManagement",
                "invalidIntent" => "invalidIntent",
                _ => "persistenceUnavailable",
            };
            AskError::new(code, code)
        })
    })
}
