//! Bounded ephemeral query snapshots. These contain no business authority;
//! losing a snapshot invalidates its cursor and never executes an action.
use std::collections::BTreeSet;
use std::sync::{Mutex,OnceLock};
use std::time::{Duration,Instant};
use serde_json::{Value,json};
use crate::asks::{lineage::*,store::{AskError,AskState}};

struct Cached {
    project:String,root:Option<DelegationRef>,expires:Instant,
    snapshot:TreeSnapshot,cursors:BTreeSet<String>,
}
static CACHE:OnceLock<Mutex<Vec<Cached>>>=OnceLock::new();

pub fn page(state:&AskState,project:&str,authority:&crate::agent_management::AgentManagementSnapshot,directory:Option<&crate::asks::directory::Directory>,full_path:&str,timing:&mut super::control_timing::Trace)->Result<Value,AskError>{
    let authority_revision=authority.store_revision;
    let query=|key:&str|crate::http::query::query_value(full_path,key);
    let host=crate::asks::routing_policy::integration::local_host_id();
    let limit=query("limit").map(|s|s.parse::<usize>()).transpose().map_err(|_|error("invalid_limit"))?.unwrap_or(100);
    if !(1..=200).contains(&limit){return Err(error("invalid_limit"));}
    let root=match (query("rootId"),query("rootHostId")){
        (None,None)=>None,(Some(id),host_id)=>Some(DelegationRef::new(host_id.as_deref().unwrap_or(&host),id).map_err(|_|error("invalid_reference"))?),
        _=>return Err(error("invalid_reference")),
    };
    if let Some(cursor)=query("cursor"){
        let mut cache=timing.dispatch_step("cursorCacheWait",||CACHE.get_or_init(||Mutex::new(Vec::new())).lock()).map_err(|_|error("query_unavailable"))?;
        let snapshot=cache.iter_mut().find(|s|s.expires>Instant::now()&&s.project==project&&s.root==root&&s.cursors.contains(&cursor)).ok_or_else(||error("cursor_invalidated"))?;
        let result=snapshot.snapshot.page("owner",authority_revision,Some(&cursor),limit)?;
        if let Some(next)=result["nextCursor"].as_str(){snapshot.cursors.insert(next.into());}
        return Ok(result);
    }
    let mut snapshot=timing.dispatch_step("treeBuild",|| build_snapshot(state,project,authority,directory,&host,root.as_ref()))?;
    let result=timing.dispatch_step("firstPage",||snapshot.page("owner",authority_revision,None,limit))?;
    if let Some(next)=result["nextCursor"].as_str(){
        let mut cache=timing.dispatch_step("cursorCacheWait",||CACHE.get_or_init(||Mutex::new(Vec::new())).lock()).map_err(|_|error("query_unavailable"))?;
        let now=Instant::now();
        let expired:Vec<_>=cache.extract_if(..,|snapshot|snapshot.expires<=now).collect();
        let evicted=(cache.len()>=16).then(||cache.remove(0));
        cache.push(Cached{project:project.into(),root,expires:now+Duration::from_secs(120),snapshot,cursors:[next.into()].into()});
        drop(cache);
        drop((expired,evicted));
    }
    Ok(result)
}

fn build_snapshot(
    state: &AskState,
    project: &str,
    authority: &crate::agent_management::AgentManagementSnapshot,
    directory: Option<&crate::asks::directory::Directory>,
    host: &str,
    root: Option<&DelegationRef>,
) -> Result<TreeSnapshot, AskError> {
    let approval_context=crate::asks::continuation::approval::owner_context(authority,project,host);
    let resources=state.asks.values().map(|ask|{
        let reference=DelegationRef::new(host,&ask.ask_id).map_err(|_|error("invalid_reference"))?;
        let target=directory.and_then(|directory|directory.get(&ask.target_cutex_session_id));
        use ResumeContinuationBlocker::*;
        let presence=state.presence.get(&ask.target_cutex_session_id);
        let continuation_approval = crate::asks::continuation::approval::action_card(ask,Some(&approval_context));
        let resume_continuation_blocker = if !crate::asks::continuation::approval::has_authority(ask,Some(&approval_context)) {
            Some(NoApprovalAuthority)
        } else if continuation_approval.is_none() {
            Some(NotPending)
        } else if target.is_none_or(|target| target.archived || !target.agent_enabled) {
            Some(HandlerUnavailable)
        } else if !presence.is_some_and(|p| p.online) || state.owner_offline.contains(&ask.target_cutex_session_id) {
            Some(HandlerOffline)
        } else if target.is_some_and(|target| presence.and_then(|p| p.runtime_generation)
            .is_some_and(|generation| generation != target.runtime_generation)) {
            Some(GenerationMismatch)
        } else if presence.is_some_and(|p| p.busy) {
            Some(HandlerBusy)
        } else if state.leases.contains_key(&ask.target_cutex_session_id) {
            Some(LeaseHeld)
        } else if crate::asks::pause_admission::is_paused_in(state,authority,&ask.target_cutex_session_id) {
            Some(ProjectPaused)
        } else if crate::asks::lineage::check_admission(state,host,&ask.ask_id).is_err() {
            Some(AdmissionBlocked)
        } else {
            None
        };
        let resume_continuation = resume_continuation_blocker.is_none();
        Ok((reference,NodeAccess{visible:true,read_attempts:true,available:true,stop:ask.is_open(),stop_jobs:ask.is_open(),
            resume_continuation,resume_continuation_blocker,continuation_approval}))
    }).collect::<Result<_,AskError>>()?;
    let scope=ReadScope{caller:"owner".into(),project:Some(project.into()),permission_revision:authority.store_revision,resources};
    TreeSnapshot::capture(state,&state.lineage,host,&scope,root)
}

pub fn attempts(state:&AskState,id:&str,full_path:&str)->Result<Value,AskError>{
    let ask=state.asks.get(id).ok_or_else(||error("ask_not_found"))?;
    let cursor=crate::http::query::query_value(full_path,"cursor").map(|s|s.parse::<usize>()).transpose().map_err(|_|error("invalid_cursor"))?.unwrap_or(0);
    if cursor>ask.attempts.len(){return Err(error("invalid_cursor"));}
    let end=(cursor+100).min(ask.attempts.len());
    let items:Vec<_>=ask.attempts[cursor..end].iter().map(|a|{
        let mut value=json!({
        "attemptId":a.attempt_id(id),"attemptNumber":a.n,"startedAt":a.started_at,"endedAt":a.ended_at,
        "cause":a.continuation.as_ref().map(|c|&c.reason),"actionId":null,
        });
        if a.started_at.is_some() && a.started_at_inferred {value["startedAtInferred"]=json!(true);}
        value
    }).collect();
    Ok(json!({"items":items,"nextCursor":if end<ask.attempts.len(){Some(end.to_string())}else{None}}))
}

fn error(code:&'static str)->AskError{AskError::new(code,"delegation query precondition failed")}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_index_preserves_hot_cold_nodes_cross_project_edges_and_cursors() {
        use crate::asks::store::tests::{new_ask, temp_store};
        use crate::management::v2::{control_timing::{Path, Trace}, hot_store};
        let (store, dir) = temp_store("project-tree-index");
        let when = chrono::DateTime::from_timestamp(chrono::Utc::now().timestamp(), 0).unwrap();
        let host = crate::asks::routing_policy::integration::local_host_id();
        let ids = store.with_state(|state| {
            let mut add = |action: &str, project: &str| {
                let mut input = new_ask(action, action);
                input.project_id = Some(project.to_owned());
                state.create_ask(input, when).unwrap().0.ask_id
            };
            let parent = add("parent", "cross");
            let hot = add("hot", "target");
            let cold = add("cold", "target");
            let outside = add("outside", "cross");
            let unrelated = add("unrelated", "unrelated");
            let parent_ref = DelegationRef::new(&host, &parent).unwrap();
            let child_ref = DelegationRef::new(&host, &cold).unwrap();
            let outside_ref = DelegationRef::new(&host, &outside).unwrap();
            state.lineage.records.insert(reference_key(&child_ref), LineageRecord {
                reference: child_ref,
                parent: ParentFact::Verified(ParentOccurrence {
                    reference: parent_ref.clone(), attempt_id: "parent-attempt".into(),
                    owner_session_id: "cutex.fixture".into(), runtime_generation: 1,
                    turn_id: "turn".into(), source_event_id: "event".into(),
                }),
                root: Some(parent_ref), follow_up: Some(outside_ref),
            });
            let archived = state.asks.get_mut(&cold).unwrap();
            archived.closed = Some(crate::asks::model::CloseOutcome::Completed);
            archived.closed_at = Some(crate::asks::now_rfc3339(when));
            (parent, hot, cold, outside, unrelated)
        }).unwrap();
        let (parent, hot, cold, outside, unrelated) = ids;
        assert!(!store.readonly_project_history("target", &host, None).unwrap().unwrap().asks.contains_key(&unrelated));
        assert!(!store.prepare_project_history_indexes().unwrap()); // cold table has not been created
        let database = dir.join(hot_store::DATABASE_FILE);
        let generation = hot_store::generation(&database, "asks").unwrap().unwrap();
        crate::asks::archive::move_rows(&database, generation, &[("asks".into(), cold.clone())].into(),
            when, when).unwrap();
        assert!(!store.readonly_project_history("target", &host, None).unwrap().unwrap().asks.contains_key(&unrelated));
        assert!(store.prepare_project_history_indexes().unwrap());
        assert!(store.prepare_project_history_indexes().unwrap());
        let selected = store.readonly_project_history("target", &host, None).unwrap().unwrap();
        for id in [&hot, &cold, &parent, &outside] {
            assert!(selected.asks.contains_key(id));
            assert!(selected.asks[id].body.text.is_empty() && selected.asks[id].revisions.is_empty());
        }
        assert!(!selected.asks.contains_key(&unrelated));
        let full = store.readonly_history_snapshot().unwrap();
        let authority = crate::agent_management::AgentManagementSnapshot::empty();
        let mut timing = Trace::new(Path::ProjectDelegationTree);
        for query in ["/tree?limit=1".to_owned(), format!("/tree?limit=1&rootId={parent}")] {
            let left = page(&full, "target", &authority, None, &query, &mut timing).unwrap();
            let right = page(&selected, "target", &authority, None, &query, &mut timing).unwrap();
            for key in ["nodes", "coverage", "unresolvedEdges"] {
                assert_eq!(left[key], right[key], "first page field {key}");
            }
            if let (Some(l), Some(r)) = (left["nextCursor"].as_str(), right["nextCursor"].as_str()) {
                let left = page(&full, "target", &authority, None, &format!("{query}&cursor={l}"), &mut timing).unwrap();
                let right = page(&selected, "target", &authority, None, &format!("{query}&cursor={r}"), &mut timing).unwrap();
                assert_eq!(left["nodes"], right["nodes"]);
                assert!(right["nextCursor"].is_null());
            } else {
                assert_eq!(left["nextCursor"], right["nextCursor"]);
            }
        }
        store.with_state(|state| {
            state.asks.get_mut(&hot).unwrap().project_id = Some("cross".into());
        }).unwrap();
        let moved = store.readonly_project_history("target", &host, None).unwrap().unwrap();
        assert!(!moved.asks.contains_key(&hot));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn attempt_history_exposes_only_marked_catchup_time() {
        let mut state=AskState::default();
        let now=chrono::Utc::now();
        let id=state.create_ask(crate::asks::store::tests::new_ask("start-provenance-history","work"),now).unwrap().0.ask_id;
        state.update_ask(&id,now,|ask| {
            for n in [1,2] {
                let mut record=crate::asks::model::AttemptRecord::submitting(n,format!("native-{n}"),1,crate::asks::now_rfc3339(now));
                record.started_at=Some(crate::asks::now_rfc3339(now));
                record.started_at_inferred=n==2;
                ask.attempts.push(record);
            }
        });
        let history=attempts(&state,&id,"/attempts").unwrap();
        assert!(history["items"][0].get("startedAtInferred").is_none());
        assert_eq!(history["items"][1]["startedAtInferred"],true);
    }
    #[test]
    fn tree_cursor_keeps_its_snapshot_and_rejects_changed_authority() {
        let mut state=AskState::default();
        let project=format!("tree-{}",uuid::Uuid::new_v4().simple());
        for action in ["first","second"] {
            let mut request=crate::asks::store::tests::new_ask(action,"work");
            request.project_id=Some(project.clone());
            state.create_ask(request,chrono::Utc::now()).unwrap();
        }
        let mut authority=crate::agent_management::AgentManagementSnapshot::empty();
        let project_record = serde_json::from_value(json!({
            "project_id": project, "lifecycle": "active", "revision": 1,
            "created_at": "2026-11-25T00:00:00Z", "updated_at": "2026-11-25T00:00:00Z",
        })).unwrap();
        authority.project_states.insert(crate::agent_management::ProjectId::new(project.clone()).unwrap(), project_record);
        let before=state.clone();
        let mut timing=super::super::control_timing::Trace::new(super::super::control_timing::Path::ProjectDelegationTree);
        let first=page(&state,&project,&authority,None,"/tree?limit=1",&mut timing).unwrap();
        let cursor=first["nextCursor"].as_str().expect("second page");
        let path=format!("/tree?limit=1&cursor={cursor}");
        state.asks.clear(); // A later read must not mix new state into this page.
        let second=page(&state,&project,&authority,None,&path,&mut timing).unwrap();
        assert_eq!(second["nodes"].as_array().unwrap().len(),1);
        assert_ne!(first["nodes"][0],second["nodes"][0]);
        authority.store_revision+=1;
        assert!(page(&state,&project,&authority,None,&path,&mut timing).is_err());
        assert_eq!(before.asks.len(),2);
        assert!(state.asks.is_empty(),"query does not restore or mutate business records");
    }
}
