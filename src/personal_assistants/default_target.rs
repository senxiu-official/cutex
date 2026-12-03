//! A qualified default preference resolves without granting remote management.
use super::{fault, owner_settings::AssistantRef, require, Store};
use anyhow::Result;
use serde_json::{json, Value};
pub const ROUTE: &str = "/peer/v1/personal-assistant-identity";
pub const FEATURE: &str = "personal-assistant-identity.v1";

pub(super) struct Resolved {
    target: Option<AssistantRef>,
}
impl Resolved {
    pub(super) fn recheck(
        &self,
        db: &rusqlite::Connection,
        reference: Option<&AssistantRef>,
    ) -> Result<()> {
        require(reference == self.target.as_ref(), "assistant_required")?;
        if let Some(reference) = reference {
            if reference.instance_id == crate::management::instance::instance_id() {
                local(db, reference)?;
            }
        }
        Ok(())
    }
}
fn local(db: &rusqlite::Connection, reference: &AssistantRef) -> Result<()> {
    let row = Store::read(db, &reference.assistant_id)?;
    require(
        row.config.home_instance_id == reference.instance_id,
        "assistant_not_found",
    )?;
    require(
        super::lifecycle::status_in(db, &row.id)? == super::lifecycle::State::Active,
        "assistant_lifecycle_conflict",
    )?;
    let session = row
        .session_id
        .as_deref()
        .ok_or_else(|| fault("creation_binding_incomplete"))?;
    let record = crate::session::store::shared_session_row(session)?
        .ok_or_else(|| fault("assistant_not_found"))?;
    require(
        record.is_active()
            && record.retired_at.is_none()
            && record.agent_enabled
            && record.creation_action.as_deref()
                == Some(format!("human-agent:personal-assistant-{}", row.id).as_str()),
        "assistant_lifecycle_conflict",
    )
}

pub(super) fn resolve(store: &Store, reference: Option<&AssistantRef>) -> Result<Resolved> {
    if let Some(reference) = reference {
        super::bounded(&reference.instance_id, 100)?;
        super::bounded(&reference.assistant_id, 180)?;
        if reference.instance_id == crate::management::instance::instance_id() {
            local(&store.connection()?, reference)?;
        } else {
            let peers = crate::peers::store::Store::open()?;
            let peer = peers.get(&reference.instance_id)?;
            require(
                peer.user_id == crate::peers::store::OWNER_USER_ID
                    && crate::peers::policy::own_host_verified(&peer.peer_id),
                "assistant_required",
            )?;
            let peer = crate::peers::routes::refresh_capabilities(&peers, &peer)?;
            let value =
                crate::peers::client::call(&peers, &peer, "POST", ROUTE, Some(&json!(reference)))?;
            require(
                value
                    == json!({"instanceId":reference.instance_id,"assistantId":reference.assistant_id,"available":true}),
                "assistant_not_found",
            )?;
        }
    }
    Ok(Resolved {
        target: reference.cloned(),
    })
}
pub(crate) fn receive(
    peer: &crate::peers::store::Peer,
    input: Value,
) -> crate::peers::Result<Value> {
    let reference: AssistantRef = serde_json::from_value(input)
        .map_err(|_| crate::peers::Error::new("invalid_request", 400))?;
    if peer.user_id != crate::peers::store::OWNER_USER_ID
        || !crate::peers::policy::own_host_verified(&peer.peer_id)
    {
        return Err(crate::peers::Error::new("peer_policy_denied", 403));
    }
    if reference.instance_id != crate::management::instance::instance_id() {
        return Err(crate::peers::Error::new("not_found", 404));
    }
    if !Store::present().map_err(|_| crate::peers::Error::new("persistence_unavailable", 503))? {
        return Err(crate::peers::Error::new("not_found", 404));
    }
    let store = Store::open_default()
        .map_err(|_| crate::peers::Error::new("persistence_unavailable", 503))?;
    local(
        &store
            .connection()
            .map_err(|_| crate::peers::Error::new("persistence_unavailable", 503))?,
        &reference,
    )
    .map_err(|_| crate::peers::Error::new("not_found", 404))?;
    Ok(
        json!({"instanceId":reference.instance_id,"assistantId":reference.assistant_id,"available":true}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preference_can_select_another_known_assistant_but_not_an_archived_or_missing_one() {
        use super::super::{
            owner_settings::{self, Patch},
            Config,
        };
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open(&home.root().join("preferences")).unwrap();
        let make = |name: &str| {
            let action = uuid::Uuid::new_v4().to_string();
            let row = store
                .begin(
                    "owner",
                    &action,
                    Config {
                        name: name.into(),
                        profile: "fixture".into(),
                        home_instance_id: crate::management::instance::instance_id(),
                        project_ids: Default::default(),
                    },
                    |_| Ok(()),
                )
                .unwrap();
            let session = format!("cutex.{}", uuid::Uuid::new_v4());
            let row = store.bind(&row.id, &session).unwrap();
            let mut record = crate::session::model::CutexSessionRecord::new(
                session.clone(),
                Some(uuid::Uuid::new_v4().to_string()),
                "fixture".into(),
                home.root().to_string_lossy().into(),
                None,
            )
            .unwrap();
            record.agent_enabled = true;
            record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
            crate::session::store::with_locked_session_rows(
                &crate::session::store::cutex_sessions_path().unwrap(),
                |rows| {
                    rows.insert_session(&session, record);
                    rows.commit().map(|_| ())
                },
            )
            .unwrap();
            row
        };
        let a = make("first");
        let b = make("second");
        let reference = |row: &super::super::Assistant| AssistantRef {
            instance_id: row.config.home_instance_id.clone(),
            assistant_id: row.id.clone(),
        };
        let owner = crate::management::control_plane::HumanManagementPrincipal::authenticated();
        let choose = Patch {
            action_id: "choose-second".into(),
            expected_revision: 0,
            default_assistant: Some(reference(&b)),
        };
        let selected = owner_settings::patch_as_owner(&store, &owner, &choose).unwrap();
        assert_eq!(selected.default_assistant, Some(reference(&b)));
        let missing = Patch {
            action_id: "missing".into(),
            expected_revision: 1,
            default_assistant: Some(AssistantRef {
                assistant_id: "pa-missing".into(),
                ..reference(&a)
            }),
        };
        assert!(owner_settings::patch_as_owner(&store, &owner, &missing).is_err());
        crate::session::store::update_session_row(
            &crate::session::store::cutex_sessions_path().unwrap(),
            b.session_id.as_deref().unwrap(),
            |record| {
                record.retired_at = Some(crate::management::instance::now_utc());
                Ok(())
            },
        )
        .unwrap();
        let archived = Patch {
            action_id: "archived".into(),
            expected_revision: 1,
            default_assistant: Some(reference(&b)),
        };
        assert!(owner_settings::patch_as_owner(&store, &owner, &archived).is_err());
        // A committed exact retry survives a later archive, without reselecting.
        assert_eq!(
            owner_settings::patch_as_owner(&store, &owner, &choose).unwrap(),
            selected
        );
        let clear = Patch {
            action_id: "clear".into(),
            expected_revision: 1,
            default_assistant: None,
        };
        assert_eq!(
            owner_settings::patch_as_owner(&store, &owner, &clear)
                .unwrap()
                .default_assistant,
            None
        );
    }
}
