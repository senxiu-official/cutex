use super::{fault, host, phase1, require, Assistant, ProjectRef, Store};
use anyhow::Result;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn local_views(ids: &BTreeSet<String>) -> Result<Vec<Value>> {
    host::read_directory(|dir| {
        let mut rows = Vec::new();
        for id in ids {
            // An archived project can remain in an older projection until reconciliation.
            let project = crate::agent_management::ProjectId::new(id)?;
            if crate::agent_management::project_entry(dir, &project).is_some_and(|(_, s)| {
                s.lifecycle == crate::agent_management::ProjectLifecycle::Active
            }) {
                rows.push(host::directory_project_view(dir, id)?);
            }
        }
        Ok(rows)
    })
}

fn remote(
    store: &Store,
    row: &Assistant,
    peers: &crate::peers::store::Store,
    peer: &crate::peers::store::Peer,
    only: Option<&str>,
) -> Result<Vec<Value>> {
    let Some(scope) = peer.pa_outgoing.get(&row.id) else {
        return Ok(vec![]);
    };
    if scope.desired.projects.is_empty() {
        return Ok(vec![]);
    }
    require(
        scope.acknowledged == scope.desired.revision,
        "project_directory_unavailable",
    )?;
    let ids: Vec<_> = scope
        .desired
        .projects
        .keys()
        .filter(|id| only.is_none_or(|p| p == id.as_str()))
        .cloned()
        .collect();
    let epoch = peer
        .owner_pair_epoch
        .as_deref()
        .ok_or_else(|| fault("project_directory_unavailable"))?;
    let mut rows = Vec::new();
    for chunk in ids.chunks(super::project_activity::MAX_ITEMS) {
        let (_, _, roles) =
            store.current_destination_roles(&row.id, &peer.peer_id, chunk.iter())?;
        let allowed: Vec<_> = chunk.iter().filter(|id| roles.contains_key(*id)).collect();
        if allowed.is_empty() {
            continue;
        }
        let body = json!({"destinationInstanceId":peer.peer_id,"assistantId":row.id,"epoch":epoch,
            "revision":scope.acknowledged,"projectIds":allowed});
        let reply = crate::peers::client::call(
            peers,
            peer,
            "POST",
            "/peer/v1/pa/project-lookup",
            Some(&body),
        )?;
        require(
            reply["destinationInstanceId"] == peer.peer_id
                && reply["assistantId"] == row.id
                && reply["epoch"] == epoch
                && reply["revision"] == scope.acknowledged,
            "project_directory_unavailable",
        )?;
        let mut state = peers.snapshot()?;
        let current = crate::peers::pa_scope::current_pair(&mut state, peer, epoch)?;
        require(
            current.pa_outgoing.get(&row.id).is_some_and(|s| {
                s.acknowledged == scope.acknowledged && s.desired.revision == s.acknowledged
            }),
            "project_directory_unavailable",
        )?;
        let (_, _, live) = store.current_destination_roles(&row.id, &peer.peer_id, chunk.iter())?;
        for item in reply["items"]
            .as_array()
            .ok_or_else(|| fault("project_directory_unavailable"))?
        {
            let id = item["projectId"]
                .as_str()
                .ok_or_else(|| fault("project_directory_unavailable"))?;
            require(
                allowed.iter().any(|p| p.as_str() == id),
                "project_directory_unavailable",
            )?;
            if let Some(role) = live.get(id) {
                let mut item = item.clone();
                item["role"] = json!(role);
                item["projectRef"] = json!({"instanceId":peer.peer_id,"projectId":id});
                rows.push(item);
            }
        }
    }
    Ok(rows)
}

fn directory(store: &Store, initial: &Assistant) -> Result<(Vec<Value>, Vec<Value>)> {
    let (row, _) = store.home_scope_for_read(initial.clone())?;
    let mut rows = local_views(&row.config.project_ids)?;
    for item in &mut rows {
        let id = item["projectId"].as_str().unwrap().to_owned();
        item["projectRef"] = json!(row.config.project_ref(&id));
        item["role"] = json!(phase1::role(&row, &id));
    }
    let mut unavailable = Vec::new();
    let peers = crate::peers::store::Store::open()?;
    let state = peers.snapshot()?;
    for peer in state
        .peers
        .values()
        .filter(|p| crate::peers::pa_scope::owner_pair_enabled(&state, p))
    {
        match remote(store, &row, &peers, peer, None) {
            Ok(more) => rows.extend(more),
            Err(e) => {
                let reason = match e.downcast_ref::<crate::peers::Error>() {
                    Some(p) if p.status == 404 || p.code == "peer_unsupported" => "peerUnsupported",
                    Some(p) if p.code == "peer_unreachable" => "peerUnreachable",
                    _ => "scopeOrDirectoryUnavailable",
                };
                unavailable.push(json!({"instanceId":peer.peer_id,"reason":reason}));
            }
        }
    }
    Ok((rows, unavailable))
}

pub(super) fn read_remote(store: &Store, row: &Assistant, reference: &ProjectRef) -> Result<Value> {
    let peers = crate::peers::store::Store::open()?;
    let state = peers.snapshot()?;
    let peer = state
        .peers
        .get(&reference.instance_id)
        .filter(|p| crate::peers::pa_scope::owner_pair_enabled(&state, p))
        .ok_or_else(|| fault("project_outside_scope"))?;
    remote(store, row, &peers, peer, Some(&reference.project_id))?
        .into_iter()
        .next()
        .ok_or_else(|| fault("project_outside_scope"))
}

fn select(rows: Vec<Value>, query: &str, complete: bool) -> Result<Value> {
    require(
        !query.trim().is_empty() && query.len() <= 256,
        "invalid_arguments",
    )?;
    // An unavailable authorized host might contain a second matching project.

    let mut matched: Vec<_> = rows
        .into_iter()
        .filter(|r| {
            [&r["displayName"], &r["director"]["name"]].iter().any(|v| {
                v.as_str()
                    .is_some_and(|s| s.eq_ignore_ascii_case(query.trim()))
            })
        })
        .collect();
    if !complete {
        return Ok(
            json!({"code":"project_directory_unavailable","complete":false,"candidates":matched}),
        );
    }
    match matched.len() {
        0 => Err(fault("project_unresolved")),
        1 => Ok(matched.remove(0)),
        _ => Ok(json!({"code":"project_ambiguous","candidates":matched})),
    }
}

pub(super) fn resolve(store: &Store, row: &Assistant, query: &str) -> Result<Value> {
    let (rows, unavailable) = directory(store, row)?;
    let mut result = select(rows, query, unavailable.is_empty())?;
    if !unavailable.is_empty() {
        result["unavailableHosts"] = json!(unavailable);
    }
    Ok(result)
}

pub(super) fn list(
    store: &Store,
    row: &Assistant,
    after: Option<&str>,
    limit: usize,
) -> Result<Value> {
    let (rows, unavailable) = directory(store, row)?;
    let cursor = after
        .map(serde_json::from_str::<(String, String)>)
        .transpose()
        .map_err(|_| fault("invalid_cursor"))?;
    let sorted: BTreeMap<_, _> = rows
        .into_iter()
        .map(|r| {
            let key = (
                r["projectRef"]["instanceId"].as_str().unwrap().to_owned(),
                r["projectId"].as_str().unwrap().to_owned(),
            );
            (key, r)
        })
        .collect();
    let mut page = sorted
        .into_iter()
        .filter(|(key, _)| cursor.as_ref().is_none_or(|c| key > c))
        .take(limit + 1)
        .collect::<Vec<_>>();
    let next = if page.len() > limit {
        page.pop();
        page.last().map(|(k, _)| json!(k).to_string())
    } else {
        None
    };
    Ok(
        json!({"items":page.into_iter().map(|(_,v)|v).collect::<Vec<_>>(),"nextCursor":next,"complete":unavailable.is_empty(),"unavailableHosts":unavailable}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn project(host: &str, id: &str, name: &str, chief: &str) -> Value {
        json!({"projectRef":{"instanceId":host,"projectId":id},"projectId":id,"displayName":name,
            "director":{"name":chief,"sessionId":"session","epoch":3},"cwd":"workspace"})
    }
    #[test]
    fn current_name_unique_ambiguous_and_unresolved() {
        let local = project("Local", "project123", "词条大师", "affix-chief");
        let remote = project("Remote", "project456", "词条大师", "remote-chief");
        assert_eq!(select(vec![local.clone()], "AFFIX-CHIEF", true).unwrap(), local);
        assert_eq!(
            select(vec![remote.clone()], "remote-chief", true).unwrap(),
            remote
        );
        assert_eq!(
            select(vec![local.clone(), remote], "词条大师", true).unwrap()["candidates"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            select(vec![local.clone()], "old-chief", true)
                .unwrap_err()
                .to_string(),
            "project_unresolved"
        );
        assert_eq!(
            select(vec![local], "词条大师", false).unwrap()["code"],
            "project_directory_unavailable"
        );
    }
}
