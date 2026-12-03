//! The Management daemon owns recovery of persisted owner intents. Keep it
//! off request threads so one unavailable runtime cannot stall PA reads.
use super::Store;
use crate::management::{
    control_plane::HumanManagementPrincipal, server::ManagementRequestContext,
};
use std::{
    sync::OnceLock,
    time::{Duration, Instant},
};

fn repair_missing(store: &Store) -> anyhow::Result<()> {
    let mut after = String::new();
    loop {
        let page = store.list(&after, 100)?;
        if page.is_empty() {
            return Ok(());
        }
        for row in page {
            after = row.id.clone();
            let Some(session) = row.session_id.as_deref() else {
                continue;
            };
            if crate::session::store::shared_session_row(session)?.is_some() {
                continue;
            }
            match super::lifecycle::repair_binding(store, &row.id) {
                Ok(super::lifecycle::BindingRepair::Rebound(_)) => {
                    crate::management::v2::documents::publish_host_event(
                        super::CHANGED_EVENT,
                        serde_json::json!({"assistantId":row.id,"areas":["assistant","agenda","requests"]}),
                    )
                }
                Ok(_) => {}
                Err(e) => eprintln!(
                    "Personal Assistant {} binding repair deferred: {e:#}",
                    row.id
                ),
            }
        }
    }
}

pub fn start(context: ManagementRequestContext) -> anyhow::Result<()> {
    static STARTED: OnceLock<()> = OnceLock::new();
    if STARTED.set(()).is_err() {
        return Ok(());
    }
    if let Err(error) = super::project_admin::roles::start_recovery(context) {
        eprintln!("Personal Assistant project role recovery unavailable: {error:#}");
    }
    std::thread::Builder::new()
        .name("cutex-pa-owner-recovery".into())
        .spawn(move || {
            let principal = HumanManagementPrincipal::authenticated();
            let mut last_repair: Option<Instant> = None;
            let mut self_cursor=0;
            let mut passive_cursor = None;
            let mut last_passive: Option<Instant> = None;
            let mut stop_cursor=None;
            let mut last_stop: Option<Instant> = None;
            loop {
                let result = (|| -> anyhow::Result<()> {
                    if !Store::present()? {
                        return Ok(());
                    }
                    let store = Store::open_default()?;
                    if let Err(error) = crate::approvals::ApprovalStore::open_default()
                        .and_then(|approvals| super::project_admin::creation::reconcile_decisions(&store, &approvals))
                    {
                        eprintln!("Personal Assistant project approval recovery deferred: {error:#}");
                    }
                    if let Err(error) = super::project_admin::creation::advance_approved_creation(
                        &store, context.prepare_pa_project_director,
                    ) {
                        eprintln!("Personal Assistant project creation recovery deferred: {error:#}");
                    }
                    if stop_cursor.is_some() || last_stop.is_none_or(|at|at.elapsed()>=Duration::from_secs(30)) {
                        match super::request_stop::route_waiting_stops(&store,stop_cursor.unwrap_or(0),100) {
                            Ok(next)=>{stop_cursor=next; if next.is_none(){last_stop=Some(Instant::now());}},
                            Err(error)=>{
                                eprintln!("Personal Assistant unassigned stop delivery deferred: {error:#}");
                                stop_cursor=None;
                                last_stop=Some(Instant::now());
                            }
                        }
                    }
                    if passive_cursor.is_some() || last_passive.is_none_or(|at| at.elapsed() >= Duration::from_secs(300)) {
                        match store.mark_request_stale_page(passive_cursor.unwrap_or(0), 100, chrono::Utc::now()) {
                            Ok((_, next)) => {
                                passive_cursor = next;
                                if next.is_none() { last_passive = Some(Instant::now()); }
                            }
                            Err(error) => {
                                eprintln!("Personal Assistant passive request markers deferred: {error:#}");
                                passive_cursor = None;
                                last_passive = Some(Instant::now());
                            }
                        }
                    }
                    let pending=super::self_actions::pending_effects_after(&store,self_cursor,100)?;
                    if pending.is_empty() {self_cursor=0;}
                    for (sequence,intent) in pending {
                        self_cursor=sequence;
                        if let Err(e)=(context.execute_pa_self_effect)(&intent) {
                            if super::self_supersession::resolve_stale(&store,&intent,&e)?.is_some() {
                                continue;
                            }
                            if super::self_actions::record_effect_error(&store,&intent,&e)? {
                                eprintln!("Personal Assistant {} self action {} deferred: {e:#}",intent.target().assistant_id(),intent.action_id());
                            }
                        }
                    }
                    if last_repair.is_none_or(|at| at.elapsed() >= Duration::from_secs(300)) {
                        repair_missing(&store)?;
                        super::host::with_directory(|snapshot| {
                            store.reconcile_project_catalog(snapshot)?;
                            for row in super::project_scope::rows(&store.connection()?)? {
                                store.auto_migrate_project_rules(&row.id)?;
                            }
                            Ok(())
                        })?;
                        if let Err(error)=super::creation_rules::cleanup_unbound(&store) {
                            eprintln!("Personal Assistant creation-rule cleanup deferred: {error:#}");
                        }
                        last_repair = Some(Instant::now());
                    }
                    for (id, result) in
                        super::lifecycle_host::replay_pending(&store, &principal, &context)?
                    {
                        if let Err(e) = result {
                            eprintln!("Personal Assistant {id} lifecycle recovery deferred: {e:#}");
                        }
                    }
                    super::project_scope::refresh(&store)?;
                    super::naming_host::reconcile_all(&store, &principal, &context)
                })();
                if let Err(e) = result {
                    eprintln!("Personal Assistant owner recovery deferred: {e:#}");
                }
                std::thread::sleep(Duration::from_secs(5));
            }
        })?;
    Ok(())
}
