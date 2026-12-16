//! Owner HTTP entry points for the existing AskStore delegation controls.
//! Agent authority uses authenticated MCP context, never HTTP role parameters.
use std::net::TcpStream;
use chrono::Utc;
use serde::de::DeserializeOwned;
use serde_json::{json,Value};
use crate::asks::{operations::{self,EffectState},project_control as control,routing_policy as routing,
    store::{AskError,AskStore}};
use crate::http::server::{SimpleHttpRequest,write_json_response};

#[derive(Debug,PartialEq,Eq)]
pub enum Route { Tree(String), Attempts(String), Stop(String), Policy(String), Grants(String), Approvals(String), Approval(String), Revoke(String), Decision(String), ResumeContinuation(String), UnscopedContinuationApprovals, RunControl(String), Pause(String), Resume(String), Operation(String),
    /// r290 P10 (A1): owner receipt lookup (false) / settle (true) for every panel action.
    ProjectAction(String,bool) }
pub fn parse_path(path:&str)->Option<Route>{
    let parts:Vec<_>=path.split('/').collect();
    let valid=|s:&str|!s.is_empty()&&s.len()<=256&&s.bytes().all(|b|b.is_ascii_alphanumeric()||b"-_.:".contains(&b));
    match parts.as_slice(){
        ["","v2","projects",id,tail] if valid(id)=>match *tail{
            "delegations"=>Some(Route::Tree((*id).into())),
            "delegation-policy"=>Some(Route::Policy((*id).into())),
            "delegation-grants"=>Some(Route::Grants((*id).into())),
            "delegation-approvals"=>Some(Route::Approvals((*id).into())),
            "run-control"=>Some(Route::RunControl((*id).into())),
            "pause"=>Some(Route::Pause((*id).into())),
            "resume"=>Some(Route::Resume((*id).into())),_=>None},
        ["","v2","delegation-grants",id,"revoke"] if valid(id)=>Some(Route::Revoke((*id).into())),
        ["","v2","delegation-approvals",id,"decision"] if valid(id)=>Some(Route::Decision((*id).into())),
        ["","v2","delegation-approvals",id] if valid(id)=>Some(Route::Approval((*id).into())),
        ["","v2","delegations","continuation-approvals"]=>Some(Route::UnscopedContinuationApprovals),
        ["","v2","delegations",id,"resume-continuation"] if valid(id)=>Some(Route::ResumeContinuation((*id).into())),
        ["","v2","delegations",id,"attempts"] if valid(id)=>Some(Route::Attempts((*id).into())),
        ["","v2","delegations",id,"stop"] if valid(id)=>Some(Route::Stop((*id).into())),
        ["","v2","delegation-operations",id] if valid(id)=>Some(Route::Operation((*id).into())),
        // r290 P10 (A1)
        ["","v2","project-actions",id] if valid(id)=>Some(Route::ProjectAction((*id).into(),false)),
        ["","v2","project-actions",id,"settle"] if valid(id)=>Some(Route::ProjectAction((*id).into(),true)),
        _=>None
    }
}
fn invalid(message:impl Into<String>)->AskError{AskError::new("invalid_arguments",message)}
fn unavailable(error:impl std::fmt::Display)->AskError{AskError::new("persistence_unavailable",format!("{error}"))}
fn parse<T:DeserializeOwned>(value:&Value)->Result<T,AskError>{serde_json::from_value(value.clone()).map_err(|e|invalid(e.to_string()))}
fn route_error(error:routing::RoutingError)->AskError{AskError::new(error.code(),error.to_string())}

pub fn owner_context(snapshot:&crate::agent_management::AgentManagementSnapshot,project:&str)->Result<routing::RoutingContext,AskError>{
    routing::integration::trusted_context(snapshot,project,routing::RoutingActor::Owner,&routing::integration::local_host_id())
}

pub fn membership(snapshot:&crate::agent_management::AgentManagementSnapshot,project:&str)->control::Membership{
    membership_with_deleted(snapshot, project, &crate::agent_management::pending_forget::pending())
}

pub(crate) fn membership_with_deleted(
    snapshot: &crate::agent_management::AgentManagementSnapshot,
    project: &str,
    deleted: &std::collections::BTreeSet<String>,
) -> control::Membership {
    let mut members=std::collections::BTreeSet::new();
    for agent in snapshot.agents.values().filter(|a|a.retired_at.is_none()
        && snapshot.reversible_archive_projection.get(&a.cutex_session_id) != Some(&true)){
        if crate::agent_management::current_project_id(snapshot,agent).is_some_and(|p|p.as_str()==project){members.insert(agent.cutex_session_id.as_str().to_owned());}
    }
    for (id,m) in &snapshot.current_project_memberships{
        if m.project_id.as_ref().is_some_and(|p|p.as_str()==project)
            && !snapshot.agents.get(id).is_some_and(|a|a.retired_at.is_some())
            && snapshot.reversible_archive_projection.get(id) != Some(&true) {members.insert(id.as_str().into());}
    }
    // r271: a deleted session (roster row pending cleanup) is not a member.
    members.retain(|id|!deleted.contains(id));
    let mut excluded=std::collections::BTreeSet::new();
    if let Some(authority)=snapshot.projects.values().find(|a|a.project_id.as_str()==project){
        if snapshot.reversible_archive_projection.get(&authority.authorized_director_session) != Some(&true) {
            members.insert(authority.authorized_director_session.as_str().into());
        }
        excluded.insert(authority.authorized_director_session.as_str().into());
    }
    for (_,grants) in snapshot.operator_grants.iter().filter(|(p,_)|p.as_str()==project){
        for id in grants.keys(){if members.contains(id.as_str()){excluded.insert(id.as_str().into());}}
    }
    control::Membership{revision:snapshot.store_revision,members,excluded}
}

fn grant_view(grant:&routing::DelegationGrant)->Value{
    let mut result=serde_json::to_value(grant).expect("grant serializes");
    result.as_object_mut().unwrap().remove("consumption");
    result["allowedActions"]=json!({"revoke":grant.revoked_at.is_none()});result
}

fn approval_list_state(path: &str) -> Result<Option<String>, AskError> {
    let filter = crate::http::query::query_value(path, "state");
    if filter.as_deref().is_some_and(|value| !matches!(value, "pending" | "all")) {
        return Err(invalid("state must be pending or all"));
    }
    Ok(filter)
}

fn decide_owner_continuation(store: &AskStore, id: &str, path: &str, body: &Value) -> Result<Value, AskError> {
    use crate::asks::continuation::approval::{self, OwnerDecision};
    let input: OwnerDecision = parse(body)?;
    let digest = json!({"operation":"continuation.resume","path":path,"body":body});
    let host = routing::integration::local_host_id();
    routing::integration::with_authority(|snapshot| {
        let now = Utc::now();
        store.with_records(&[id], |state| {
            let ask = state.asks.get(id)
                .ok_or_else(|| AskError::new("ask_not_found", "No such delegation"))?;
            let ctx = ask.project_id.as_deref().map(|project| approval::owner_context(snapshot, project, &host));
            operations::execute(state, "owner", "continuation.resume", input.action_id(), &digest, now, |state| {
                approval::decide_owner(state, id, ctx.as_ref(), &input, now)
                    .map(|result| (result, EffectState::Committed))
            })
        }).map_err(unavailable)?
    })
}

/// Invoked only after the root AND human-principal checks in server.rs.
pub fn handle(stream:&mut TcpStream,request:&SimpleHttpRequest,route:Route)->anyhow::Result<()>{
    // r290 P10 (A1): same owner gate as every route of this parser.
    if let Route::ProjectAction(action,settle)=&route{return super::project_action_receipts::handle(stream,request,action,*settle);}
    let body=if request.body.is_empty(){Ok(json!({}))}else{serde_json::from_slice(&request.body).map_err(|e|invalid(e.to_string()))};
    use super::control_timing::{Path, Stage, Trace};
    let mut tree_timing = (matches!(&route, Route::Tree(_)) && request.method == "GET")
        .then(|| Trace::new(Path::ProjectDelegationTree));
    let result=body.and_then(|mut body| {
        let store=AskStore::open_default().map_err(unavailable)?;
        if let (Route::Tree(project), Some(timing)) = (&route, &mut tree_timing) {
            use crate::asks::{directory::Directory, store::HistoryReadTiming};
            timing.stage(Stage::ContextRead);
            let snapshot = timing.dispatch_step("roster", Directory::director_snapshot_shared)?;
            timing.stage(Stage::StoreRead);
            let host = routing::integration::local_host_id();
            let root = crate::http::query::query_value(&request.path, "rootId");
            let selected = timing.dispatch_step("projectHistory", || store.readonly_project_history(project, &host, root.as_deref()))
                .map_err(unavailable)?;
            let history = match selected {
                Some(state) => std::sync::Arc::new(state),
                None => {
                    let mut history_timing = HistoryReadTiming::default();
                    let history = store.readonly_history_shared(&mut history_timing);
                    timing.record_dispatch_step("historyGeneration", history_timing.generation);
                    timing.record_dispatch_step("historyWait", history_timing.wait);
                    timing.record_dispatch_step("historyDecode", history_timing.decode);
                    for (step, elapsed) in [
                        ("historyColdMerge", history_timing.cold_merge),
                        ("historyColdMergeDiscarded", history_timing.discarded_cold_merge),
                        ("historyFullDecode", history_timing.full_decode),
                    ] {
                        if let Some(elapsed) = elapsed {
                            timing.record_dispatch_step(step, elapsed);
                        }
                    }
                    history.map_err(unavailable)?
                }
            };
            if !history.asks.values().any(|a| a.project_id.as_deref() == Some(project.as_str())) {
                owner_context(&snapshot, project)?;
            }
            timing.stage(Stage::Dispatch);
            let directory = timing.dispatch_step("directory", Directory::load).ok();
            return super::delegation_tree::page(&history, project, &snapshot, directory.as_ref(), &request.path, timing);
        }
        let original=body.get("agenda").map(|_| body.clone());
        let selection=if let Route::Decision(id)=&route {
            if request.method!="POST"{return Err(invalid("POST required"));}
            let action=body["actionId"].as_str().unwrap_or_default().to_owned();
            crate::project_agendas::selection::ApprovalSelection::prepare(&store,"owner",&action,id,&mut body,Some(&request.path))
                .map_err(crate::project_agendas::selection::error)?
        }else{None};
        if let Route::Attempts(id)=&route{
            if request.method!="GET"{return Err(invalid("GET required"));}
            let history=store.lookup_snapshot(&[id.as_str()]).map_err(unavailable)?;
            return super::delegation_tree::attempts(&history,id,&request.path);
        }
        if let Route::Stop(id)=&route{
            if request.method!="POST"{return Err(invalid("POST required"));}
            #[derive(serde::Deserialize)]
            #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct StopInput{action_id:String,#[serde(default)]cascade:crate::asks::lineage::Cascade,#[serde(default)]stop_jobs:bool,expected_revision:Option<u64>}
            let input:StopInput=parse(&body)?;
            return crate::asks::lineage::stop(&store,None,id,input.cascade,input.stop_jobs,&input.action_id,input.expected_revision,Utc::now());
        }
        if let Route::Operation(action)=&route{
            if request.method!="GET"{return Err(invalid("GET required"));}
            return store.inspect(|s|operations::lookup(s,"owner",action)).map_err(unavailable);
        }
        if matches!(&route, Route::UnscopedContinuationApprovals) {
            if request.method != "GET" { return Err(invalid("GET required")); }
            let filter = approval_list_state(&request.path)?;
            return store.inspect(|s| json!({"routingApprovals":[],
                "continuationApprovals": crate::asks::continuation::approval::list(s, None, filter.as_deref() != Some("all"))}))
                .map_err(unavailable);
        }
        if let Route::ResumeContinuation(id) = &route {
            if request.method != "POST" { return Err(invalid("POST required")); }
            return decide_owner_continuation(&store, id, &request.path, &body);
        }
        let read_only = request.method == "GET";
        let host = routing::integration::local_host_id();
        let execute = |snapshot: &crate::agent_management::AgentManagementSnapshot| {
            let project=match &route{
                Route::Policy(p)|Route::Grants(p)|Route::Approvals(p)|Route::RunControl(p)|Route::Pause(p)|Route::Resume(p)|Route::Tree(p)=>p.clone(),
                Route::Approval(id)|Route::Decision(id)=>store.inspect(|s|s.routing.approvals.get(id).map(|a|a.project_id.clone()))
                    .map_err(unavailable)?.ok_or_else(||AskError::new("approval_not_found","no such approval"))?,
                Route::Revoke(id)=>store.inspect(|s|s.routing.grants.get(id).map(|g|g.project_id.clone()))
                    .map_err(unavailable)?.ok_or_else(||AskError::new("grant_not_found","no such grant"))?,
                Route::Operation(_)|Route::Attempts(_)|Route::Stop(_)|Route::ProjectAction(..)
                |Route::ResumeContinuation(_)|Route::UnscopedContinuationApprovals=>unreachable!(),
            };
            let routing_context = owner_context(snapshot, &project);
            let ctx = match routing_context {
                Ok(ctx) => ctx,
                Err(err) if matches!(&route, Route::Approvals(_)) && request.method == "GET" => {
                    let ctx = crate::asks::continuation::approval::owner_context(snapshot, &project, &host);
                    let filter = approval_list_state(&request.path)?;
                    return store.inspect(|s| {
                        if !s.asks.values().any(|a| a.project_id.as_deref() == Some(project.as_str())) {
                            return Err(err);
                        }
                        Ok(json!({"routingApprovals":[],
                            "continuationApprovals":crate::asks::continuation::approval::list(s,Some(&ctx),filter.as_deref()!=Some("all"))}))
                    }).map_err(unavailable)?;
                }
                Err(err) => return Err(err),
            };
            let controllers=routing::integration::ControllerView::load(snapshot)?;
            let membership=membership(snapshot,&project);
            let now=Utc::now();
            if request.method=="GET"{
                let approval_view=|s:&crate::asks::store::AskState,a:&routing::RoutingApproval|{
                    let mut value=serde_json::to_value(a).expect("approval serializes");
                    let actions=s.asks.get(a.delegation_ref.id()).and_then(|ask|routing::integration::request_and_root(s,ask,&host,&controllers).ok())
                        .map(|(request,root)|s.routing.approval_actions(&a.id,&ctx,&request,&root))
                        .unwrap_or(routing::ApprovalActions{approve:false,deny:false});
                    value["allowedActions"]=json!(actions);value
                };
                return store.inspect(|s|match &route{
                    Route::Policy(_)=>{let mut p=serde_json::to_value(s.routing.policy(&project)).unwrap();p["allowedActions"]=json!({"update":true});Ok(p)},
                    Route::Grants(_)=>Ok(json!({"grants":s.routing.grants.values().filter(|g|g.project_id==project).map(grant_view).collect::<Vec<_>>(),"allowedActions":{"create":true}})),
                    Route::Approvals(_)=>{
                        let filter=approval_list_state(&request.path)?;
                        Ok(json!({"continuationApprovals":crate::asks::continuation::approval::list(s,Some(&ctx),filter.as_deref()!=Some("all")),
                            "routingApprovals":s.routing.approvals.values()
                            .filter(|a|a.project_id==project)
                            .filter(|a|filter.as_deref()!=Some("pending")||a.state==routing::ApprovalState::Pending)
                            .map(|a|approval_view(s,a)).collect::<Vec<_>>()}))
                    },
                    Route::Approval(id)=>s.routing.approvals.get(id).map(|a|approval_view(s,a)).ok_or_else(||AskError::new("approval_not_found","no such approval")),
                    Route::RunControl(_)=>Ok(control::view_with_membership(s,&ctx,&membership)),
                    _=>Err(invalid("unsupported GET")),
                }).map_err(unavailable)?;
            }
            let action=body.get("actionId").and_then(Value::as_str).ok_or_else(||invalid("actionId required"))?;
            let operation=match (&route,request.method.as_str()){
                (Route::Policy(_),"PUT")=>"policy.update",(Route::Grants(_),"POST")=>"grant.create",
                (Route::Revoke(_),"POST")=>"grant.revoke",(Route::Pause(_),"POST")=>"project.pause",
                (Route::Resume(_),"POST")=>"project.resume",(Route::Decision(_),"POST")=>"approval.decide",
                _=>return Err(invalid("unsupported method")),
            };
            let digest_input=json!({"operation":operation,"path":request.path,"body":original.as_ref().unwrap_or(&body)});
            store.with_state(|s|operations::execute(s,"owner",operation,action,&digest_input,now,|s|{
                match &route{
                    Route::Policy(_)=>{
                        let input=parse(&body)?;
                        let p=s.routing.update_policy(&ctx,&input,now).map_err(route_error)?;
                        Ok((json!({"policy":p}),EffectState::Committed))
                    },
                    Route::Grants(_)=>{
                        let input:routing::CreateGrantRequest=parse(&body)?;
                        if input.root_delegation_ref.host_id()!=host||input.requester_ref.host_id()!=host
                            || input.target_refs.iter().any(|r|r.host_id()!=host){return Err(AskError::new("cross_host_scope_unverified","verified peer grant scope required"));}
                        if !membership.members.contains(input.requester_ref.id())||input.target_refs.iter().any(|r|!membership.members.contains(r.id())){return Err(AskError::new("scope_mismatch","grant participants must be current project members"));}
                        let root=s.asks.get(input.root_delegation_ref.id()).filter(|a|a.project_id.as_deref()==Some(project.as_str())&&a.is_open())
                            .ok_or_else(||AskError::new("root_closed","open project root required"))?;
                        let (_,root)=routing::integration::request_and_root(s,root,&host,&controllers)?;
                        let grant=s.routing.create_grant(&crate::asks::new_id("grant"),&ctx,&input,&root,now).map_err(route_error)?;
                        Ok((json!({"grant":grant_view(&grant)}),EffectState::Committed))
                    },
                    Route::Revoke(id)=>{
                        let grant=s.routing.revoke_grant(id,&ctx,&parse(&body)?,now).map_err(route_error)?;
                        Ok((json!({"grant":grant_view(&grant)}),EffectState::Committed))
                    },
                    Route::Decision(id)=>{
                        let approval=s.routing.approvals.get(id).ok_or_else(||AskError::new("approval_not_found","no such approval"))?;
                        let ask=s.asks.get(approval.delegation_ref.id()).ok_or_else(||AskError::new("ask_not_found","no such delegation"))?;
                        let (routing_request,root)=routing::integration::request_and_root(s,ask,&host,&controllers)?;
                        let decision=s.routing.decide_approval(id,&ctx,&routing_request,&root,&parse(&body)?,now).map_err(route_error)?;
                        routing::integration::complete_approved_review(s,snapshot,routing_request.delegation_ref.id(),&host,now,&controllers)?;
                        let mut recipients=vec![super::services::HOST_EVENT_SESSION_ID.to_owned()];
                        if let Some(director)=&ctx.current_director{recipients.push(director.id().to_owned());}
                        s.notice(routing::integration::ROUTING_CHANGED,recipients,
                            json!({"projectId":project,"resourceId":decision.id,"revision":decision.revision}));
                        Ok((json!({"routingApproval":decision,"delegationId":routing_request.delegation_ref.id()}),EffectState::Committed))
                    },
                    Route::Pause(_)=>{
                        let input:control::PauseRequest=parse(&body)?;
                        let result=control::pause(s,&ctx,&input,&membership,&host,now)?;
                        let effect=if result["runControl"]["phase"]=="paused"{EffectState::Committed}else{EffectState::Partial};
                        Ok((result,effect))
                    },
                    Route::Resume(_)=>Ok((control::resume(s,&ctx,&parse(&body)?,&host,now)?,EffectState::Committed)),
                    _=>Err(invalid("unsupported mutation")),
                }
            })).map_err(unavailable)?
        };
        let mut result=if read_only {
            // This boundary already authenticated the owner. State and roster
            // are committed snapshots; the response is never mutation authority.
            let snapshot = crate::asks::directory::Directory::director_snapshot_shared()?;
            execute(&snapshot)
        } else {
            routing::integration::with_authority(execute)
        }?;
        if let Some(selection)=selection {
            result["agendaSelection"]=selection.finish(&result).unwrap_or_else(crate::project_agendas::selection::refusal);
        }
        Ok(result)
    });
    if let Some(timing) = &mut tree_timing {
        timing.status(if result.is_ok() { 200 } else { 409 });
        timing.stage(Stage::ResponseWrite);
    }
    match result{
        Ok(mut value)=>{
            if matches!(&route, Route::Decision(_)) {
                crate::asks::tools::display_approval_delegation_id(&mut value);
            }
            write_json_response(stream,200,"OK",&value)
        },
        Err(error) if error.code=="approval_changed"=>super::server::write_v2_error(
            stream,409,"Conflict",error.code,&error.detail,false,json!({"refresh":"continuationApprovals"})),
        Err(error)=>super::server::write_v2_error(stream,409,"Conflict",error.code,&error.detail,false,if error.extra.is_object(){error.extra.clone()}else{json!({})}),
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn owner_delegation_tree_reads_while_authority_is_held() {
        use std::io::Read;
        use std::net::{TcpListener, TcpStream};
        use std::time::Duration;

        let roster = crate::agent_management::AgentManagementStore::open_default().unwrap();
        let store = AskStore::open_default().unwrap();
        let project = format!("routing-lock-{}", uuid::Uuid::new_v4());
        let mut input = crate::asks::store::tests::new_ask(&project, "history fixture");
        input.project_id = Some(project.clone());
        store.with_state(|state| {
            state.create_ask(input, Utc::now()).unwrap();
        }).unwrap();
        let fence = roster.lock_mutations().unwrap();
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = server.local_addr().unwrap();
        let path = format!("/v2/projects/{project}/delegations");
        let worker = std::thread::spawn(move || {
            let (mut stream, _) = server.accept().unwrap();
            let request = SimpleHttpRequest {
                method: "GET".into(),
                path: path.clone(),
                headers: Default::default(),
                body: Vec::new(),
            };
            handle(&mut stream, &request, parse_path(&path).unwrap()).unwrap();
        });
        let mut client = TcpStream::connect(address).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut response = String::new();
        let fetched = client.read_to_string(&mut response);
        drop(fence);
        worker.join().unwrap();
        fetched.expect("the owner GET must not wait for authority");
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("history fixture"));
    }

    #[test]fn paths_are_exact_and_reads_cannot_mutate(){
        assert_eq!(parse_path("/v2/projects/p/pause"),Some(Route::Pause("p".into())));
        // Deliberately invalid shapes are not route literals for access's
        // source inventory; keep its scan strict for actual endpoints.
        assert!(parse_path(concat!("/v2", "/projects//pause")).is_none());
        assert!(parse_path(concat!("/v2", "/delegation-operations/a/extra")).is_none());
    }
}
