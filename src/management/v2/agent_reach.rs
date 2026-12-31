use crate::asks::directory::{AgentInfo, Directory};
use crate::config::agent_security::DomainKey;
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::peers::{self, policy::Visibility, store::Peer};
use anyhow::Result;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::TcpStream;

pub(super) fn session(path: &str) -> Option<&str> {
    let id = path.strip_prefix("/v2/agents/")?.strip_suffix("/reach")?;
    peers::names::full_session_id(id).then_some(id)
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest, id: &str) -> Result<()> {
    let raw = request.path.split_once('?').map_or("", |(_, query)| query);
    let arguments = super::artifact_store::query_params(raw)
        .ok()
        .and_then(|mut query| {
            let cursor = query.remove("cursor").unwrap_or_default();
            let limit = query
                .remove("limit")
                .map(|v| v.parse::<usize>())
                .transpose()
                .ok()?
                .unwrap_or(100);
            (query.is_empty() && (1..=500).contains(&limit) && cursor.len() <= 512)
                .then_some((cursor, limit))
        });
    let Some((cursor, limit)) = arguments else {
        return super::server::write_v2_error(
            stream,
            400,
            "Bad Request",
            "invalid_request",
            "Invalid reach cursor or limit",
            false,
            json!({}),
        );
    };
    match read(id, &cursor, limit) {
        Ok(Some(value)) => write_json_response(stream, 200, "OK", &value),
        Ok(None) => super::server::write_v2_error(
            stream,
            404,
            "Not Found",
            "agent_not_found",
            "Agent is unavailable",
            false,
            json!({}),
        ),
        Err(_) => super::server::write_v2_error(
            stream,
            503,
            "Service Unavailable",
            "persistence_unavailable",
            "Could not read agent reach",
            true,
            json!({}),
        ),
    }
}

fn agent_target(agent: &AgentInfo, host: &str) -> Value {
    json!({"kind":"agent","sessionId":agent.cutex_session_id,"hostId":host,
        "projectId":agent.project,"label":agent.label()})
}

fn row(source: &str, target: Value, conditional: bool, operations: &[&str]) -> Value {
    json!({"source":source,"target":target,"state":if conditional {"conditional"} else {"allowed"},
        "operations":operations})
}

fn peer_active(peer: &Peer) -> bool {
    peer.enabled
        && peer.pending_until.is_none()
        && !matches!(
            peer.status.as_str(),
            "identityChanged" | "removedByPeer" | "versionMismatch"
        )
}

fn read(id: &str, cursor: &str, limit: usize) -> Result<Option<Value>> {
    let directory = Directory::load().map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let Some(agent) = directory.get(id).filter(|agent| !agent.archived) else {
        return Ok(None);
    };
    let roster = Directory::director_snapshot_shared()
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let boundary = &directory.boundary;
    let host = peers::pair::host();
    let host_wide = boundary.host_wide();
    let domain = if host_wide {
        // Host-wide policy omits the roster from its hot path. The oversight
        // view still reports the underlying creator tree for an unassigned agent.
        let config = crate::config::store::load_codez_config();
        crate::agent_bus::boundary::AgentBoundary::from_snapshot(&config.agent_security, &roster)
            .domain(id)
    } else {
        boundary.domain(id)
    };
    let creator = match &domain {
        DomainKey::Agent(root) => Some(root),
        DomainKey::Project(_) => None,
    };
    let mut items = BTreeMap::<String, Value>::new();
    let assistants = crate::personal_assistants::project_contacts::bound_sessions()?;
    if agent.agent_enabled {
        if host_wide {
            items.insert(
                "hostWide".into(),
                row("hostWide", json!({"kind":"everyone"}), true, &["agentTell"]),
            );
        }
        for target in directory.agents.values().filter(|target| {
            target.cutex_session_id != id
                && target.agent_enabled
                && !target.archived
                && (agent.project.is_none() || target.project != agent.project)
        }) {
            let to = target.cutex_session_id.as_str();
            if assistants.contains(to) || !boundary.may_message(id, to) {
                continue;
            }
            let target_domain = boundary.domain(to);
            let source = if host_wide {
                "hostWide"
            } else if domain == target_domain {
                "creatorTree"
            } else if boundary.explicitly_linked(&domain, &target_domain) {
                "link"
            } else if boundary.external_grant(id, to) {
                "external"
            } else {
                "externalReply"
            };
            items.insert(
                format!("{source}:{to}"),
                row(
                    source,
                    agent_target(target, &host),
                    host_wide,
                    &["agentTell"],
                ),
            );
            if let Some(project) = &target.project {
                if matches!(source, "link" | "externalReply") {
                    items
                        .entry(format!("{source}:project:{project}"))
                        .or_insert_with(|| {
                            row(
                                source,
                                json!({"kind":"project","projectId":project}),
                                true,
                                &["agentTell"],
                            )
                        });
                }
            }
        }

        let peer_store = peers::store::Store::open()?;
        let peers = peer_store.snapshot()?;
        if peers.settings.enabled {
            for peer in peers.peers.values().filter(|p| {
                peer_active(p)
                    && p.policy.outbound.visibility == Visibility::All
                    && p.negotiated_features
                        .iter()
                        .any(|f| f == crate::peers::tells::FEATURE)
            }) {
                let target = json!({"kind":"host","peerId":peer.peer_id,"hostId":peer.host_id,"label":peer.label});
                items.insert(
                    format!("peer:{}", peer.peer_id),
                    row("peer", target, true, &["agentTell"]),
                );
            }
        }
        let now = chrono::Utc::now().timestamp_millis();
        for resolved in crate::mention_grants::views::contact_grants(id, &host, now, &peers)? {
            let grant = resolved.grant;
            let Some((to, target_host, grant_id)) = grant["resource"]["agent"]["sessionId"]
                .as_str()
                .zip(grant["resource"]["agent"]["hostId"].as_str())
                .zip(grant["grantId"].as_str())
                .map(|((s, h), g)| (s, h, g))
            else {
                continue;
            };
            if to == id && target_host == host {
                continue;
            }
            let remote = host != target_host;
            let remote_peer = peers
                .settings
                .enabled
                .then(|| {
                    peers.peers.values().find(|p| {
                        p.host_id == target_host
                            && peer_active(p)
                            && crate::mention_grants::peer::eligible_pair(p).is_ok()
                    })
                })
                .flatten();
            let target = if remote {
                if remote_peer.is_none() {
                    continue;
                }
                json!({"kind":"agent","sessionId":to,"hostId":target_host,"projectId":null,"label":null})
            } else {
                let Some(local) = directory.get(to).filter(|a| {
                    a.agent_enabled
                        && !a.archived
                        && (agent.project.is_none() || a.project != agent.project)
                }) else {
                    continue;
                };
                agent_target(local, &host)
            };
            let local_assistant = !remote && assistants.contains(to);
            let local_pa_message = local_assistant
                && grant["rights"]
                    .as_array()
                    .is_some_and(|rights| rights.iter().any(|right| right == "message"))
                && crate::personal_assistants::communications::granted_tell_target_available(to)?;
            let operations: Vec<_> = grant["rights"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|right| {
                    let right = right.as_str()?;
                    if remote
                        && remote_peer.is_some_and(|peer| match right {
                            "see" => crate::mention_grants::peer::require_rights(peer, 1).is_err(),
                            "message" => !resolved.remote_message,
                            "delegate" => !resolved.remote_delegate,
                            _ => true,
                        })
                    {
                        return None;
                    }
                    match right {
                        "message" if !local_assistant || local_pa_message => Some("agentTell"),
                        "delegate" if !local_assistant => Some("delegate"),
                        "see" => Some("see"),
                        _ => None,
                    }
                })
                .collect();
            if !operations.is_empty() {
                let key = format!("mention:{grant_id}");
                let mut item = row(
                    "mention",
                    target,
                    remote || (host_wide && !local_pa_message),
                    &operations,
                );
                item["grant"] = grant;
                items.insert(key, item);
            }
        }

        let director = crate::personal_assistants::project_contacts::for_director(
            &roster,
            id,
            None,
            &Default::default(),
        )?;
        for contact in &director {
            let mut item = row(
                "assistant",
                json!({"kind":"agent","sessionId":contact.session_id,"label":contact.display_name,
                "projectId":null,"hostId":contact.host_id}),
                director
                    .iter()
                    .filter(|other| other.session_id == contact.session_id)
                    .count()
                    > 1,
                &["agentTell", "paCommunication"],
            );
            item["viaProjectId"] = json!(contact.project_id);
            items.insert(
                format!(
                    "assistant:director:{}:{}",
                    contact.project_id, contact.session_id
                ),
                item,
            );
        }
    }
    if assistants.contains(id) {
        for contact in crate::personal_assistants::communications::reach_contacts(id)? {
            let mut item = row(
                "assistant",
                json!({"kind":"agent","sessionId":contact["sessionId"],"label":contact["label"],
                    "projectId":null,"hostId":contact["hostId"]}),
                contact["conditional"] == true,
                &["paCommunication"],
            );
            item["assistantId"] = contact["sourceAssistantId"].clone();
            item["targetAssistantId"] = contact["assistantId"].clone();
            item["actions"] = contact["actions"].clone();
            let key = format!("assistant:{}:{}", contact["hostId"], contact["assistantId"]);
            items.insert(key, item);
        }
    }

    let mut rows: Vec<_> = items
        .into_iter()
        .filter(|(key, _)| key.as_str() > cursor)
        .take(limit + 1)
        .map(|(key, mut value)| {
            value["key"] = json!(key);
            value
        })
        .collect();
    let next = if rows.len() > limit {
        rows.pop();
        rows.last().and_then(|row| row.get("key")).cloned()
    } else {
        None
    };
    Ok(Some(
        json!({"sessionId":id,"projectId":agent.project,"creatorRootSessionId":creator,
        "hostWide":host_wide,"items":rows,"nextCursor":next}),
    ))
}
