use super::*;
use crate::approvals::ApprovalStore;

type Answer = Arc<dyn Fn(&str, u32) -> Option<String> + Send + Sync>;

struct FakeAsk {
    settled: Option<AskPoll>,
    session: String,
    text: String,
    nth: u32,
    polls: u32,
    stopped: bool,
}

#[derive(Default)]
struct FakeState {
    unavailable_polls: usize,
    failed_notices: usize,
    author_gone: bool,
    notice_attempts: usize,
    asks: HashMap<String, FakeAsk>,
    starts_by_action: HashMap<String, StepHandle>,
    starts: Vec<StepStart>,
    notices: Vec<(String, String)>,
    stopped: Vec<String>,
    released: Vec<String>,
    max_live: usize,
    next: u32,
}

struct Fake {
    state: Mutex<FakeState>,
    answer: Answer,
    tokens_per_ask: u64,
    /// Polls before an ask answers.
    delay: u32,
}

impl Fake {
    fn new(answer: impl Fn(&str, u32) -> Option<String> + Send + Sync + 'static) -> Arc<Self> {
        Self::with(answer, 100, 1)
    }
    fn with(answer: impl Fn(&str, u32) -> Option<String> + Send + Sync + 'static, tokens: u64, delay: u32) -> Arc<Self> {
        Arc::new(Self { state: Mutex::new(FakeState::default()), answer: Arc::new(answer), tokens_per_ask: tokens, delay })
    }
    fn starts(&self) -> usize {
        self.state.lock().unwrap().starts.len()
    }
    fn live(state: &FakeState) -> usize {
        state.asks.values().filter(|a| !a.stopped && a.polls != u32::MAX).count()
    }
}

/// The prompt part of a brief (after "Task:\n"); repairs pass through.
fn task_of(text: &str) -> &str {
    text.split_once("\nTask:\n").map(|(_, t)| t).unwrap_or(text)
}

impl StepBackend for Fake {
    fn start(&self, step: &StepStart) -> Result<StepHandle, RunError> {
        let mut state = self.state.lock().unwrap();
        state.next += 1;
        let session = format!("cutex.step-{}", state.next);
        let ask = format!("ask-{}", state.next);
        state.starts.push(step.clone());
        state.asks.insert(ask.clone(), FakeAsk { settled: None, session: session.clone(), text: step.brief.clone(), nth: 1, polls: 0, stopped: false });
        let live = Self::live(&state);
        state.max_live = state.max_live.max(live);
        let handle = StepHandle { session_id: session, ask_id: ask };
        state.starts_by_action.insert(step.action_id.clone(), handle.clone());
        Ok(handle)
    }
    fn find_started_step(&self, action_id: &str) -> Result<Option<StepHandle>, RunError> {
        Ok(self.state.lock().unwrap().starts_by_action.get(action_id).cloned())
    }
    fn follow_up(&self, _run: &RunRecord, session_id: &str, _action_id: &str, _title: &str, text: &str) -> Result<String, RunError> {
        let mut state = self.state.lock().unwrap();
        state.next += 1;
        let ask = format!("ask-{}", state.next);
        let nth = state.asks.values().filter(|a| a.session == session_id).count() as u32 + 1;
        state.asks.insert(ask.clone(), FakeAsk { settled: None, session: session_id.into(), text: text.into(), nth, polls: 0, stopped: false });
        Ok(ask)
    }
    fn poll(&self, ask_ids: &[String]) -> HashMap<String, AskPoll> {
        let mut state = self.state.lock().unwrap();
        let mut out = HashMap::new();
        if !ask_ids.is_empty() && state.unavailable_polls > 0 {
            state.unavailable_polls -= 1;
            return out;
        }
        for id in ask_ids {
            let Some(ask) = state.asks.get_mut(id) else {
                out.insert(id.clone(), AskPoll::Missing);
                continue;
            };
            if ask.stopped {
                out.insert(id.clone(), AskPoll::Failed { code: "stopped".into(), message: "stopped".into(), tokens: 0 });
                continue;
            }
            if let Some(settled) = &ask.settled {
                out.insert(id.clone(), settled.clone());
                continue;
            }
            ask.polls += 1;
            let answer = if ask.polls > self.delay { (self.answer)(task_of(&ask.text), ask.nth) } else { None };
            match answer {
                Some(text) if text == "!fail" => {
                    ask.polls = u32::MAX;
                    let settled = AskPoll::Failed { code: "step_failed".into(), message: "boom".into(), tokens: self.tokens_per_ask };
                    ask.settled = Some(settled.clone());
                    out.insert(id.clone(), settled);
                }
                Some(text) => {
                    ask.polls = u32::MAX;
                    let settled = AskPoll::Answered { text, tokens: self.tokens_per_ask * ask.nth as u64 };
                    ask.settled = Some(settled.clone());
                    out.insert(id.clone(), settled);
                }
                None => {
                    out.insert(id.clone(), AskPoll::Pending { progress: None, activity: Some("working".into()), tokens: 1, blocked: false, quota_reset_known: false });
                }
            }
        }
        out
    }
    fn stop(&self, ask_id: &str) {
        let mut state = self.state.lock().unwrap();
        if let Some(ask) = state.asks.get_mut(ask_id) {
            ask.stopped = true;
        }
        state.stopped.push(ask_id.into());
    }
    fn release(&self, session_ids: &[String]) {
        self.state.lock().unwrap().released.extend(session_ids.iter().cloned());
    }
    fn notify_author(&self, session_id: &str, _run_id: &str, text: &str) -> Result<NoticeDelivery, String> {
        let mut state = self.state.lock().unwrap();
        state.notice_attempts += 1;
        if state.author_gone { return Ok(NoticeDelivery::AuthorGone); }
        if state.failed_notices > 0 {
            state.failed_notices -= 1;
            return Err("retry later".into());
        }
        state.notices.push((session_id.into(), text.into()));
        Ok(NoticeDelivery::Queued)
    }
}

struct FakeFacts;
impl Facts for FakeFacts {
    fn profile_facts(&self, names: &[String]) -> Result<Vec<ProfileFact>, RunError> {
        names
            .iter()
            .map(|n| match n.as_str() {
                "codex-a" | "codex-b" | "A" | "B" | "C" | "AB" | "A42" => Ok(ProfileFact { id: format!("id-{n}"), name: n.clone(), runtime: "codex".into(), variant_id: None }),
                "claude-c" => Ok(ProfileFact { id: format!("id-{n}"), name: n.clone(), runtime: "claude".into(), variant_id: None }),
                _ => Err(RunError { code: "unknown_profile".into(), message: format!("no profile {n}") }),
            })
            .collect()
    }
    fn author_facts(&self, session_id: &str) -> Option<AuthorFacts> {
        (session_id == "cutex.author" || session_id == "cutex.other").then(|| AuthorFacts {
            permissions: Some(StepPermissions {
                permissions: crate::config::new_thread::LaunchPermissions::builtin(crate::config::new_thread::ThreadKind::Agent),
                allow_write: true, allow_exec: true,
            }),
            name: Some("Author".into()),
            profile: Some("codex-a".into()),
            cwd: "/tmp".into(),
            project_id: Some("proj".into()),
            is_step_session: false,
        })
    }
}

struct Harness {
    service: Arc<WorkflowService>,
    fake: Arc<Fake>,
    approvals_path: PathBuf,
    events: Arc<Mutex<Vec<(String, Value)>>>,
    dir: PathBuf,
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn new_service(dir: &std::path::Path, fake: Arc<Fake>, approvals: Option<ApprovalStore>, events: Arc<Mutex<Vec<(String, Value)>>>) -> Arc<WorkflowService> {
    let store = WorkflowStore::open(dir.join("workflows")).unwrap();
    let service = WorkflowService::new(
        store,
        fake,
        Arc::new(FakeFacts),
        ExecMode::InProcess,
        approvals,
        Arc::new(move |method: &str, params: Value| events.lock().unwrap().push((method.to_string(), params))),
        Arc::new(WorkflowSettings::default),
    );
    service.set_poll_interval(Duration::from_millis(10));
    service
}

fn harness(fake: Arc<Fake>) -> Harness {
    let dir = std::env::temp_dir().join(format!("cutex-wf-engine-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    let approvals_path = dir.join("approvals.json");
    let events = Arc::new(Mutex::new(Vec::new()));
    let service = new_service(&dir, fake.clone(), Some(ApprovalStore::at(&approvals_path)), events.clone());
    Harness { service, fake, approvals_path, events, dir }
}

const HEAD: &str = "export const meta = { name: 'demo', description: 'a demo', phases: [{ title: 'Find' }, { title: 'Judge' }] }\n";

fn owner_request(body: &str) -> StartRequest {
    StartRequest { author: Some(Author::Owner), script: format!("{HEAD}{body}"), cwd: Some("/tmp".into()), ..Default::default() }
}

fn agent_request(body: &str) -> StartRequest {
    StartRequest {
        author: Some(Author::Agent { cutex_session_id: "cutex.author".into(), name: None }),
        script: format!("{HEAD}{body}"),
        ..Default::default()
    }
}

fn wait_for(h: &Harness, run_id: &str, mut done: impl FnMut(&RunRecord) -> bool) -> RunRecord {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        h.service.tick();
        let run = h.service.store().run(run_id).unwrap().unwrap();
        if done(&run) {
            return run;
        }
        assert!(Instant::now() < deadline, "timed out: {run:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn finished(h: &Harness, run_id: &str) -> RunRecord {
    let run = wait_for(h, run_id, |r| r.state.is_terminal());
    assert!(h.service.wait_idle(Duration::from_secs(5)));
    h.service.store().run(run_id).unwrap().unwrap()
}

fn approve(h: &Harness, run: &RunRecord) {
    ApprovalStore::at(&h.approvals_path).decide(run.approval_id.as_ref().unwrap(), true, None, chrono::Utc::now()).unwrap();
}

#[test]
fn activity_expires_and_identical_tool_names_with_new_evidence_reset_the_alarm() {
    let now = Instant::now();
    let threshold = Duration::from_secs(300);
    let writing = (Some("event-1".into()), Some("writing".into()), 0);
    let mut watch = StepWatch { evidence: writing.clone(), since: now, warned: false };
    let read = |seconds| now + Duration::from_secs(seconds);
    assert_eq!(watch.observe(writing.clone(), read(59), threshold).0.as_deref(), Some("writing"));
    assert_ne!(watch.observe(writing.clone(), read(60), threshold).0.as_deref(), Some("writing"));
    assert!(watch.observe(writing.clone(), read(300), threshold).1);
    assert!(!watch.observe(writing.clone(), read(360), threshold).1);
    let activity = (Some("event-2".into()), writing.1, 0);
    assert!(!watch.observe(activity.clone(), read(361), threshold).1);
    assert!(!watch.observe(activity.clone(), read(660), threshold).1);
    assert!(watch.observe(activity, read(661), threshold).1);
}

#[test]
fn silent_workflow_warns_author_once_without_consuming_completion() {
    let h = harness(Fake::new(|_, _| None));
    *h.service.warn_after.lock().unwrap() = Duration::from_millis(80);
    let run = h.service.submit(agent_request("return await agent('wait')")).unwrap().run;
    approve(&h, &run);
    wait_for(&h, &run.run_id, |_| !h.fake.state.lock().unwrap().notices.is_empty());
    let step = h.service.store().steps(&run.run_id).unwrap().remove(0);
    assert_eq!(step.state, StepState::Running);
    assert!(step.activity.unwrap().contains("No new activity"));
    h.service.stop(&run.run_id, StopReason::User).unwrap();
    finished(&h, &run.run_id);
    let state = h.fake.state.lock().unwrap();
    assert_eq!(state.notices.len(), 2);
    assert!(state.notices[0].1.contains("[workflow progress]"));
    assert!(state.notices[1].1.contains("[workflow completion]"));
}

#[test]
fn unavailable_step_status_still_warns_once_and_recovers_without_stopping() {
    let harness = harness(Fake::new(|_, _| Some("done".into())));
    *harness.service.warn_after.lock().unwrap() = Duration::from_millis(80);
    harness.fake.state.lock().unwrap().unavailable_polls = usize::MAX;
    let run = harness.service.submit(agent_request("return await agent('wait')")).unwrap().run;
    approve(&harness, &run);
    wait_for(&harness, &run.run_id, |_| !harness.fake.state.lock().unwrap().notices.is_empty());
    let step = harness.service.store.steps(&run.run_id).unwrap().remove(0);
    assert_eq!(step.state, StepState::Running);
    assert!(step.activity.unwrap().contains("No new activity"));
    harness.fake.state.lock().unwrap().unavailable_polls = 0;
    assert_eq!(finished(&harness, &run.run_id).state, RunState::Completed);
    let state = harness.fake.state.lock().unwrap();
    assert!(state.stopped.is_empty());
    assert_eq!(state.notices.len(), 2);
    assert!(state.notices[0].1.contains("[workflow progress]"));
    assert!(state.notices[1].1.contains("[workflow completion]"));
}

#[test]
fn owner_run_fans_out_and_returns_the_script_value() {
    let h = harness(Fake::new(|prompt, _| Some(if prompt == "judge" { "Here: {\"n\": 3}".to_string() } else { format!("ok:{prompt}") })));
    let body = "phase('Find')\nconst xs = await parallel(['a','b','c'].map(x => () => agent('look at ' + x, {label: x})))\nphase('Judge')\nconst v = await agent('judge', {schema: {type: 'object', properties: {n: {type: 'number'}}, required: ['n']}})\nlog('judged')\nreturn {xs, v}";
    let outcome = h.service.submit(owner_request(body)).unwrap();
    assert_eq!(outcome.run.state, RunState::Running);
    assert_eq!(outcome.run.seq, 1);
    let run = finished(&h, &outcome.run.run_id);
    assert_eq!(run.state, RunState::Completed, "{run:?}");
    assert_eq!(run.result, Some(json!({"xs": ["ok:look at a", "ok:look at b", "ok:look at c"], "v": {"n": 3}})));
    assert_eq!(run.counts.done, 4);
    assert_eq!(run.tokens, 400);
    assert_eq!(run.current_phase.as_deref(), Some("Judge"));
    let steps = h.service.store().steps(&run.run_id).unwrap();
    assert_eq!(steps.iter().filter(|s| s.phase.as_deref() == Some("Find")).count(), 3);
    assert!(steps.iter().all(|s| s.profile.is_none()), "owner run without profile");
    // Step sessions are released when the run ends; an owner run sends no agent notice.
    assert_eq!(h.fake.state.lock().unwrap().released.len(), 4);
    assert!(h.fake.state.lock().unwrap().notices.is_empty());
    let view = h.service.run_view(&run.run_id, &["log"]).unwrap();
    assert_eq!(view["phaseProgress"][0]["done"], json!(3));
    assert!(view["log"].as_array().unwrap().iter().any(|l| l["text"] == "judged"));
    {
        let events = h.events.lock().unwrap();
        assert!(events.iter().any(|(m, p)| m == RUN_CHANGED_EVENT && p["state"] == "completed"));
        assert!(events.iter().any(|(m, _)| m == STEP_CHANGED_EVENT));
        assert!(events.iter().any(|(m, p)| m == LOG_EVENT && p["text"] == "judged"));
    }
    // The brief says the final message is a return value and carries the schema.
    let state = h.fake.state.lock().unwrap();
    let judge = state.starts.iter().find(|s| s.brief.ends_with("judge")).unwrap();
    assert!(judge.brief.contains("JSON Schema") && judge.brief.contains("\"required\""));
    assert!(judge.action_id.starts_with(&format!("{}:", run.run_id)));
}

#[test]
fn failed_completion_is_retried_after_restart_and_only_until_delivered() {
    let h = harness(Fake::new(|_, _| Some("answer".into())));
    let run = h.service.submit(agent_request("return await agent('one')")).unwrap().run;
    h.fake.state.lock().unwrap().failed_notices = 2;
    h.fake.state.lock().unwrap().unavailable_polls = 1;
    approve(&h, &run);
    let done = finished(&h, &run.run_id);
    assert_eq!(done.state, RunState::Completed);
    assert!(!done.notified);
    assert_eq!(done.pending_notice_attempts, Some(1));
    let second = new_service(&h.dir, h.fake.clone(), None, h.events.clone());
    second.recover();
    assert!(h.fake.state.lock().unwrap().notices.is_empty());
    for _ in 0..3 {
        second.notice_scan.lock().unwrap().1 = None;
        second.tick();
    }
    let delivered = second.store.run(&run.run_id).unwrap().unwrap();
    assert!(delivered.notified);
    assert_eq!(delivered.pending_notice_attempts, None);
    let state = h.fake.state.lock().unwrap();
    assert_eq!(state.notices.len(), 1);
    assert!(state.notices[0].1.contains(&run.run_id));
    assert!(state.stopped.is_empty());
}

#[test]
fn recovery_skips_legacy_and_intentionally_silent_runs_and_retires_missing_authors() {
    let harness = harness(Fake::new(|_, _| None));
    let run = harness.service.submit(agent_request("return await agent('stop')")).unwrap().run;
    let stopped = harness.service.stop(&run.run_id, StopReason::Model).unwrap();
    assert!(!stopped.notified && stopped.pending_notice_attempts.is_none());
    let mut legacy = stopped.clone();
    legacy.run_id = "wr-legacy".into();
    legacy.state = RunState::Completed;
    assert!(json!(legacy).get("pendingNoticeAttempts").is_none());
    harness.service.store.insert_run(&legacy).unwrap();
    let second = new_service(&harness.dir, harness.fake.clone(), None, harness.events.clone());
    second.recover();
    assert_eq!(harness.fake.state.lock().unwrap().notice_attempts, 0);
    let mut intended = legacy.clone();
    intended.run_id = "wr-interrupted-before-notify".into();
    intended.pending_notice_attempts = Some(0);
    second.store.insert_run(&intended).unwrap();
    harness.fake.state.lock().unwrap().author_gone = true;
    for _ in 0..4 {
        second.notice_scan.lock().unwrap().1 = None;
        second.tick();
    }
    assert_eq!(harness.fake.state.lock().unwrap().notice_attempts, 1);
    let abandoned = second.store.run(&intended.run_id).unwrap().unwrap();
    assert!(!abandoned.notified && abandoned.pending_notice_attempts.is_none());
}

#[test]
fn automatic_approval_origin_survives_the_run_journal() {
    let harness = harness(Fake::new(|_, _| None));
    let mut run = harness.service.submit(agent_request("return await agent('one')")).unwrap().run;
    let approvals = ApprovalStore::at(&harness.approvals_path);
    let mut record = approvals.get(run.approval_id.as_deref().unwrap(), chrono::Utc::now()).unwrap().unwrap();
    record.auto_decision = true;
    run.plan_approval = Some(plan_approval(&record));
    harness.service.store.save_run(&mut run).unwrap();
    let origin = harness.service.store.run(&run.run_id).unwrap().unwrap().step_origin();
    assert_eq!(origin.plan_approval, Some(PlanApproval::OwnerRule));
    assert!(crate::workflows::asks_bridge::step_header(Some(&origin)).contains("approved by an owner rule"));
}

#[test]
fn agent_runs_wait_for_the_owners_approval_and_notify_the_author() {
    let h = harness(Fake::new(|prompt, _| Some(format!("ok:{prompt}"))));
    let run = h.service.submit(agent_request("return await agent('hello', {profile: 'claude-c'})")).unwrap().run;
    assert_eq!(run.state, RunState::PendingApproval);
    assert_eq!(run.step_profiles, vec!["codex-a".to_string(), "claude-c".to_string()]);
    let approval_id = run.approval_id.clone().unwrap();
    let approvals = ApprovalStore::at(&h.approvals_path);
    let record = approvals.get(&approval_id, chrono::Utc::now()).unwrap().unwrap();
    assert_eq!(record.kind, ApprovalKind::WorkflowRun);
    assert_eq!(record.details["claudeProfiles"], json!(["claude-c"]));
    assert!(record.summary.contains("Step permissions") && record.summary.contains("write and exec off"));
    assert_eq!(record.details["stepPermissions"]["permissions"]["sandbox"], "workspace-write");
    let mut changed = run.clone();
    changed.step_permissions.as_mut().unwrap().allow_exec = false;
    assert_ne!(record.request_sha256, approval_request(&changed, &FakeFacts.profile_facts(&run.step_profiles).unwrap()).request_sha256);
    assert_eq!(record.details["maxAgents"], json!(30));
    assert_eq!(record.details["maxConcurrency"], json!(4));
    assert_eq!(record.details["maxTokens"], json!(2_000_000));
    assert_eq!(record.details["phases"][0]["title"], json!("Find"));
    assert!(h.events.lock().unwrap().iter().any(|(m, p)| m == "cutex/approvals/changed" && p["reason"] == "requested"));
    // Nothing runs before the decision.
    h.service.tick();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(h.fake.starts(), 0);
    approve(&h, &run);
    let run = finished(&h, &run.run_id);
    assert_eq!(run.state, RunState::Completed);
    assert_eq!(run.result, Some(json!("ok:hello")));
    assert_eq!(approvals.get(&approval_id, chrono::Utc::now()).unwrap().unwrap().state, ApprovalState::Consumed);
    assert_eq!(h.fake.state.lock().unwrap().starts[0].profile.as_deref(), Some("id-claude-c"));
    assert_eq!(h.fake.state.lock().unwrap().starts[0].origin.plan_approval, Some(PlanApproval::Owner));
    let notices = h.fake.state.lock().unwrap().notices.clone();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].0, "cutex.author");
    assert!(notices[0].1.starts_with("[workflow completion] Workflow \"demo\""), "{}", notices[0].1);
    assert!(notices[0].1.contains("Result (JSON): \"ok:hello\""), "{}", notices[0].1);
    assert!(run.notified);
}

#[test]
fn workflow_proposal_reason_is_bounded_and_shown_on_the_card() {
    let h = harness(Fake::new(|_, _| None));
    let store = WorkflowStore::open(h.dir.join("workflows")).unwrap();
    let approvals = ApprovalStore::at(&h.approvals_path);
    let settings = WorkflowSettings::default();
    let mut request = agent_request("return 'proposal'");
    request.initiated = Some(WorkflowInitiator::AgentProposal);
    for reason in [None, Some("  ".into()), Some("图".repeat(301))] {
        request.reason = reason;
        let error = submit_run(&store, Some(&approvals), &FakeFacts, &settings, request.clone()).unwrap_err();
        assert_eq!(error.code, "invalid_reason");
    }
    let reason = "查".repeat(300);
    request.reason = Some(reason.clone());
    let run = submit_run(&store, Some(&approvals), &FakeFacts, &settings, request).unwrap().run;
    assert_eq!(run.state, RunState::PendingApproval);
    let stored = store.run(&run.run_id).unwrap().unwrap();
    assert_eq!(run_summary(&stored)["reason"], reason);
    assert_eq!(run_summary(&stored)["initiated"], "agent_proposal");
    let card = approvals.get(run.approval_id.as_deref().unwrap(), chrono::Utc::now()).unwrap().unwrap();
    assert_eq!(card.details["reason"], reason);
    assert_eq!(card.details["initiated"], "agent_proposal");
    assert_eq!(card.reason, "workflow_run");
    let mut second = agent_request("return 'configured'");
    second.initiated = Some(WorkflowInitiator::AgentProposal);
    second.reason = Some("Compare independent sources".into());
    let without_approval = WorkflowSettings { require_approval: false, ..settings };
    assert_eq!(submit_run(&store, Some(&approvals), &FakeFacts, &without_approval, second.clone()).unwrap_err().code,
               "workflow_approval_pending");
    approvals.decide(run.approval_id.as_deref().unwrap(), false, None, chrono::Utc::now()).unwrap();
    let direct = submit_run(&store, Some(&approvals), &FakeFacts, &without_approval, second).unwrap().run;
    assert_eq!(direct.state, RunState::Running);
    assert!(direct.approval_id.is_none());
}

#[test]
fn workflow_approval_limit_holds_across_connections_and_releases_on_denial() {
    let h = harness(Fake::new(|_, _| None));
    let barrier = std::sync::Barrier::new(2);
    let submit = |source, body| {
        let store = WorkflowStore::open(h.dir.join("workflows")).unwrap();
        let approvals = ApprovalStore::at(&h.approvals_path);
        let mut request = agent_request(body);
        request.initiated = Some(source);
        request.reason = Some("Parallel review across independent modules".into());
        barrier.wait();
        submit_run(&store, Some(&approvals), &FakeFacts, &WorkflowSettings::default(), request)
    };
    let outcomes = std::thread::scope(|scope| {
        let first = scope.spawn(|| submit(WorkflowInitiator::AgentProposal, "return 'first'"));
        let second = scope.spawn(|| submit(WorkflowInitiator::OwnerRequest, "return 'second'"));
        [first.join().unwrap(), second.join().unwrap()]
    });
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    let pending = outcomes.iter().find_map(|outcome| outcome.as_ref().ok()).unwrap();
    let refused = outcomes.iter().find_map(|outcome| outcome.as_ref().err()).unwrap();
    assert_eq!(refused.code, "workflow_approval_pending");
    let approvals = ApprovalStore::at(&h.approvals_path);
    assert_eq!(approvals.list(false, chrono::Utc::now()).unwrap().len(), 1);
    approvals.decide(pending.run.approval_id.as_deref().unwrap(), false, None, chrono::Utc::now()).unwrap();
    let mut request = agent_request("return 'another'");
    request.initiated = Some(WorkflowInitiator::OwnerRequest);
    let second = h.service.submit(request).unwrap().run;
    assert_eq!(second.state, RunState::PendingApproval);
    approve(&h, &second);
    let third = h.service.submit(agent_request("return 'third'")).unwrap().run;
    assert_eq!(third.state, RunState::PendingApproval);
    assert_eq!(finished(&h, &second.run_id).state, RunState::Completed);
    h.service.stop(&third.run_id, StopReason::User).unwrap();
    let card = approvals.get(third.approval_id.as_deref().unwrap(), chrono::Utc::now()).unwrap().unwrap();
    assert_eq!(card.state, ApprovalState::Expired);
    assert_eq!(h.service.submit(agent_request("return 'fourth'")).unwrap().run.state, RunState::PendingApproval);
}

#[test]
fn denied_plans_are_rejected_and_bad_requests_refused() {
    let h = harness(Fake::new(|_, _| Some("x".into())));
    let run = h.service.submit(agent_request("return 1")).unwrap().run;
    let approvals = ApprovalStore::at(&h.approvals_path);
    approvals.decide(run.approval_id.as_ref().unwrap(), false, Some("no".into()), chrono::Utc::now()).unwrap();
    let run = finished(&h, &run.run_id);
    assert_eq!(run.state, RunState::Rejected);
    assert!(h.fake.state.lock().unwrap().notices[0].1.contains("rejected"));
    let error = h.service.submit(agent_request("return await agent('x', {profile: 'nope'})")).unwrap_err();
    assert_eq!(error.code, "unknown_profile");
    let error = h.service.submit(agent_request("let x = ;")).unwrap_err();
    assert_eq!(error.code, "script_invalid");
    assert!(error.message.starts_with("<script>:L2:C"), "{}", error.message);
    let mut request = agent_request("return 1");
    request.limits.max_tokens = Some(WorkflowSettings::default().max_tokens_ceiling + 1);
    assert_eq!(h.service.submit(request).unwrap_err().code, "invalid_limits");
}

#[test]
fn business_accounts_do_not_change_a_workflow_plan_or_its_resume() {
    let h = harness(Fake::new(|_, _| None));
    let body = "return {account: 'invoice-001', nested: {account: 'codex-b'}}";
    let first = h.service.submit(owner_request(body)).unwrap().run;
    let first = finished(&h, &first.run_id);
    let resumed = h.service.resume(&first.run_id, true).unwrap().run;
    let resumed = finished(&h, &resumed.run_id);
    for run in [first, resumed] {
        assert!(run.step_profiles.is_empty());
        assert_eq!(run.result, Some(json!({"account":"invoice-001","nested":{"account":"codex-b"}})));
    }
    assert_eq!(h.fake.starts(), 0);
}

#[test]
fn quoted_account_and_saved_legacy_profile_use_the_approved_step_account() {
    for key in ["'account'", "\"profile\"", "profile"] {
        let h = harness(Fake::new(|p, _| Some(p.to_string())));
        let body = format!("const data = {{account:'invoice-001'}}\nreturn await agent(data.account, {{{key}: 'codex-b'}})");
        let first = h.service.submit(agent_request(&body)).unwrap().run;
        assert_eq!(first.step_profiles, ["codex-a", "codex-b"]);
        approve(&h, &first);
        let first = finished(&h, &first.run_id);
        assert_eq!(first.result, Some(json!("invoice-001")));
        let resumed = h.service.resume(&first.run_id, true).unwrap().run;
        assert_eq!(resumed.state, RunState::Running);
        let resumed = finished(&h, &resumed.run_id);
        assert_eq!(resumed.script_sha256, first.script_sha256);
        assert_eq!(resumed.result, first.result);
        assert_eq!(resumed.counts.cached, 1);
        assert_eq!(h.fake.starts(), 1);
    }
}

#[test]
fn r336_approved_indirect_accounts_survive_resume_and_reuse_the_journal() {
    for body in [
        "const opts={profile:'codex-b'}; return await agent('x',opts)",
        "const opts={profile:'codex-b'}; return await agent('x',{...opts})",
        "return await agent('x',{...{profile:'codex-b'}})",
        "const opts={profile:'codex-b'};return await agent('x',{...opts,model:'M'})",
    ] {
        let h = harness(Fake::new(|p, _| Some(p.to_string())));
        let approvals = ApprovalStore::at(&h.approvals_path);
        // Seed r336's pre-execution record, including the extra literal the
        // old scanner found. Use the real approval store, driver and journal.
        let settings = WorkflowSettings { require_approval: false, ..Default::default() };
        let mut old = submit_run(h.service.store(), Some(&approvals), &FakeFacts, &settings, agent_request(body)).unwrap().run;
        old.step_profiles = vec!["codex-a".into(), "codex-b".into()];
        old.account_ids = accounts::resolve(&FakeFacts, &old.step_profiles).unwrap().1;
        old.state = RunState::PendingApproval;
        let card = approval_request(&old, &FakeFacts.profile_facts(&old.step_profiles).unwrap());
        let GateOutcome::Pending { record, .. } = approvals.gate(card, chrono::Utc::now()).unwrap() else { panic!() };
        old.approval_id = Some(record.approval_id);
        h.service.store().save_run(&mut old).unwrap();
        approve(&h, &old);
        let mut old = finished(&h, &old.run_id);
        assert_eq!(old.result, Some(json!("x")), "{body}");
        // Recreate the legacy approval without an identity binding. Carry
        // its account references into a fresh card, never their authority.
        old.account_ids.clear();
        let mut legacy = approval_request(&old, &FakeFacts.profile_facts(&old.step_profiles).unwrap());
        legacy.details.as_object_mut().unwrap().remove("accountIds");
        let GateOutcome::Pending { record, .. } = approvals.gate(legacy.clone(), chrono::Utc::now()).unwrap() else { panic!() };
        old.approval_id = Some(record.approval_id);
        approve(&h, &old);
        assert!(matches!(approvals.gate(legacy, chrono::Utc::now()).unwrap(), GateOutcome::Approved(_)));
        h.service.store().save_run(&mut old).unwrap();
        let resumed = h.service.resume(&old.run_id, true).unwrap().run;
        assert_eq!(resumed.state, RunState::PendingApproval, "{body}");
        assert_ne!(resumed.approval_id, old.approval_id);
        assert_eq!(resumed.account_ids["codex-b"], "id-codex-b");
        assert_eq!(resumed.step_profiles, old.step_profiles);
        approve(&h, &resumed);
        let resumed = finished(&h, &resumed.run_id);
        assert_eq!(resumed.counts.cached, 1, "{body}");
        assert_eq!(resumed.result, old.result);
        assert_eq!(h.fake.starts(), 1);
        let mut changed = agent_request(body);
        changed.args = json!({"different":true});
        changed.resume_from_run_id = Some(old.run_id);
        let changed = h.service.submit(changed).unwrap().run;
        assert_eq!(changed.state, RunState::PendingApproval);
        assert_eq!(changed.step_profiles, ["codex-a"]);
    }
}

fn additional_account_card(h: &Harness, run: &RunRecord) -> crate::approvals::ApprovalRecord {
    let approvals = ApprovalStore::at(&h.approvals_path);
    let mut card = None;
    wait_for(h, &run.run_id, |current| {
        assert!(!current.state.is_terminal(), "{current:?}");
        card = approvals.list(false, chrono::Utc::now()).unwrap().into_iter()
            .find(|r| r.details["runId"] == run.run_id && r.details["additionalAccount"].is_string());
        card.is_some()
    });
    card.unwrap()
}

#[test]
fn dynamic_option_cases_gate_the_real_account_and_ignore_non_calls() {
    for &(id, body, _, _, dynamic) in script::OPTION_CASES {
        if !dynamic {
            continue;
        }
        let h = harness(Fake::new(|p, _| Some(p.to_string())));
        // Case 9 is a bare expression. Await it so the script cannot exit
        // and abandon its promise before the owner responds.
        let body = if id == 9 { format!("return await {body}") } else { body.to_owned() };
        let run = h.service.submit(owner_request(&body)).unwrap().run;
        assert!(run.step_profiles.is_empty(), "case {id}");
        match id {
            17 | 29 => {
                let run = finished(&h, &run.run_id);
                assert_eq!(run.state, RunState::Completed);
                assert!(run.step_profiles.is_empty());
                assert_eq!(h.fake.starts(), 0);
            }
            19 => {
                let run = finished(&h, &run.run_id);
                assert_eq!(run.error.unwrap().code, "invalid_option");
                assert_eq!(h.fake.starts(), 0);
            }
            _ => {
                let actual = match id {
                    6 | 7 | 9 | 18 | 22 | 25 | 26 => "B",
                    8 => "C",
                    13 => "AB",
                    15 => "A42",
                    14 | 16 | 20 | 27 | 28 => "A",
                    _ => panic!("missing expected account for {id}"),
                };
                let card = additional_account_card(&h, &run);
                assert_eq!(card.details["stepProfiles"], json!([actual]), "case {id}");
                assert_eq!(h.fake.starts(), 0);
                ApprovalStore::at(&h.approvals_path).decide(&card.approval_id, true, None, chrono::Utc::now()).unwrap();
                let run = finished(&h, &run.run_id);
                assert_eq!(run.state, RunState::Completed, "case {id}: {:?}", run.error);
                assert_eq!(run.step_profiles, [actual]);
                assert_eq!(h.fake.starts(), 1);
            }
        }
    }
}

#[test]
fn computed_account_waits_for_an_explicit_decision_and_is_saved_only_after_approval() {
    let h = harness(Fake::new(|p, _| Some(p.to_string())));
    let body = "const opts = {account:'codex-b'}; return await parallel(['a','b'].map(p => () => agent(p, {...opts})))";
    let first = h.service.submit(agent_request(body)).unwrap().run;
    assert_eq!(first.step_profiles, ["codex-a"]);
    approve(&h, &first);
    let card = additional_account_card(&h, &first);
    assert_eq!(card.details["additionalAccount"], "codex-b");
    assert_eq!(card.details["stepProfiles"], json!(["codex-a","codex-b"]));
    assert_eq!(h.fake.starts(), 0);
    assert!(h.service.store().steps(&first.run_id).unwrap().is_empty());
    let approvals = ApprovalStore::at(&h.approvals_path);
    approvals.decide(&card.approval_id, true, None, chrono::Utc::now()).unwrap();
    let run = finished(&h, &first.run_id);
    assert_eq!(run.result, Some(json!(["a","b"])));
    assert_eq!(run.approval_id.as_ref(), Some(&card.approval_id));
    assert_eq!(run.step_profiles, ["codex-a", "codex-b"]);
    assert_eq!(approvals.get(&card.approval_id, chrono::Utc::now()).unwrap().unwrap().state, ApprovalState::Consumed);
    assert!(approvals.list(false, chrono::Utc::now()).unwrap().is_empty());
    let resumed = h.service.resume(&run.run_id, true).unwrap().run;
    assert_eq!(finished(&h, &resumed.run_id).counts.cached, 2);
    assert_eq!(h.fake.starts(), 2);
}

#[test]
fn computed_account_denial_and_stop_never_start_the_step() {
    for body in [
        "try { await agent('x', {profile: dyn()}) } catch (e) { return e.code }\nfunction dyn() { return 'codex-b' }",
        "const data = {account:'codex-b'}; try { await agent('x', {account:data.account}) } catch (e) { return e.code }",
    ] {
        let h = harness(Fake::new(|p, _| Some(p.to_string())));
        let approvals = ApprovalStore::at(&h.approvals_path);
        let run = h.service.submit(owner_request(body)).unwrap().run;
        let card = additional_account_card(&h, &run);
        approvals.decide(&card.approval_id, false, None, chrono::Utc::now()).unwrap();
        let run = finished(&h, &run.run_id);
        assert_eq!(run.result, Some(json!("account_not_approved")));
        assert!(run.step_profiles.is_empty());
        let run = h.service.submit(owner_request(body)).unwrap().run;
        let card = additional_account_card(&h, &run);
        h.service.stop(&run.run_id, StopReason::User).unwrap();
        assert_eq!(finished(&h, &run.run_id).state, RunState::Stopped);
        assert_eq!(approvals.get(&card.approval_id, chrono::Utc::now()).unwrap().unwrap().state, ApprovalState::Expired);
        assert_eq!(h.fake.starts(), 0);
    }
}

// Model two immutable accounts. Blue is renamed to Amber, then its
// released name is taken by another account on the same runtime.
#[derive(Default)]
struct RenamedAccounts {
    stage: std::sync::atomic::AtomicUsize,
}

impl Facts for RenamedAccounts {
    fn profile_facts(&self, names: &[String]) -> Result<Vec<ProfileFact>, RunError> {
        let state = self.stage.load(Ordering::SeqCst);
        let first = if state == 0 { "Blue" } else { "Amber" };
        let second = if state == 2 { "Blue" } else { "Other" };
        names.iter().map(|reference| {
            for (id, name) in [("id-1", first), ("id-2", second), ("id-3", "Green")] {
                if reference == name || reference == id {
                    return Ok(ProfileFact { id: id.into(), name: name.into(), runtime: "codex".into(), variant_id: None });
                }
            }
            FakeFacts.profile_facts(std::slice::from_ref(reference)).map(|mut rows| rows.remove(0))
        }).collect()
    }

    fn author_facts(&self, session_id: &str) -> Option<AuthorFacts> {
        FakeFacts.author_facts(session_id)
    }
}

fn rename_harness() -> (Harness, Arc<RenamedAccounts>) {
    let mut h = harness(Fake::new(|p, _| Some(p.to_string())));
    let facts = Arc::new(RenamedAccounts::default());
    Arc::get_mut(&mut h.service).unwrap().facts = facts.clone();
    (h, facts)
}

#[test]
fn renamed_accounts_never_transfer_an_approval_or_retarget_a_queued_step() {
    let (h, facts) = rename_harness();
    let first = h.service.submit(agent_request("return await agent('x',{profile:'Blue'})")).unwrap().run;
    assert_eq!(first.account_ids["Blue"], "id-1");
    approve(&h, &first);
    let first = finished(&h, &first.run_id);
    assert_eq!(h.fake.state.lock().unwrap().starts[0].profile.as_deref(), Some("id-1"));
    assert!(!accounts::authorized(&first, facts.as_ref(), "id-1").unwrap());
    assert!(!accounts::authorized(&first, facts.as_ref(), "blue").unwrap());
    facts.stage.store(1, Ordering::SeqCst);
    assert_eq!(h.service.resume(&first.run_id, true).unwrap_err().code, "unknown_profile");
    facts.stage.store(2, Ordering::SeqCst);
    assert!(accounts::verified_id(&first, facts.as_ref(), "Blue").is_err());
    let resumed = h.service.resume(&first.run_id, true).unwrap().run;
    assert_eq!(resumed.state, RunState::PendingApproval);
    assert_eq!(resumed.account_ids["Blue"], "id-2");
    assert_ne!(first.approval_id, resumed.approval_id);
    let card = ApprovalStore::at(&h.approvals_path).get(resumed.approval_id.as_ref().unwrap(), chrono::Utc::now()).unwrap().unwrap();
    assert_eq!(card.details["accountReapproval"], true);
    assert_eq!(card.details["accountIds"]["Blue"], "id-2");
    assert_eq!(h.fake.starts(), 1);
    approve(&h, &resumed);
    assert_eq!(finished(&h, &resumed.run_id).counts.cached, 1);
    let by_id = h.service.submit(agent_request("return await agent('x',{account:'id-1'})")).unwrap().run;
    approve(&h, &by_id);
    let by_id = finished(&h, &by_id.run_id);
    facts.stage.store(0, Ordering::SeqCst);
    let stable = h.service.resume(&by_id.run_id, true).unwrap().run;
    assert_eq!(stable.approval_id, by_id.approval_id);
    assert_eq!(finished(&h, &stable.run_id).counts.cached, 1);
}

#[test]
fn adding_green_preserves_blue_and_never_fills_a_missing_legacy_binding() {
    for legacy in [false, true] {
        let (h, facts) = rename_harness();
        let approvals = ApprovalStore::at(&h.approvals_path);
        let mut run = submit_run(h.service.store(), Some(&approvals), facts.as_ref(), &WorkflowSettings::default(),
            owner_request("const g='Green'; const a=await agent('first',{account:g}); return [a,await agent('second',{account:'Blue'})]")).unwrap().run;
        assert_eq!(run.account_ids["Blue"], "id-1");
        if legacy {
            run.account_ids.clear();
            h.service.store().save_run(&mut run).unwrap();
        }
        facts.stage.store(2, Ordering::SeqCst);
        let (next, card) = accounts::proposal(&run, facts.as_ref(), "Green").unwrap();
        assert_eq!(card.details["additionalAccount"], "Green");
        assert_eq!(next.account_ids.get("Blue"), run.account_ids.get("Blue"));
        assert!(accounts::verified_id(&next, facts.as_ref(), "Blue").is_err());
        assert_eq!(accounts::verified_id(&next, facts.as_ref(), "Green").unwrap(), "id-3");
        let green = additional_account_card(&h, &run);
        assert_eq!(green.request_sha256, card.request_sha256);
        approvals.decide(&green.approval_id, true, None, chrono::Utc::now()).unwrap();
        let blue = additional_account_card(&h, &run);
        assert_eq!(blue.details["additionalAccount"], "Blue");
        assert_eq!(blue.details["accountIds"]["Blue"], "id-2");
        let persisted = h.service.store().run(&run.run_id).unwrap().unwrap();
        assert_eq!(persisted.account_ids.get("Blue"), run.account_ids.get("Blue"));
        assert_eq!(persisted.account_ids["Green"], "id-3");
        assert_eq!(h.fake.starts(), 1);
        approvals.decide(&blue.approval_id, true, None, chrono::Utc::now()).unwrap();
        assert_eq!(finished(&h, &run.run_id).result, Some(json!(["first","second"])));
        let starts = &h.fake.state.lock().unwrap().starts;
        assert_eq!(starts.iter().map(|step| step.profile.as_deref()).collect::<Vec<_>>(), [Some("id-3"), Some("id-2")]);
    }
}

#[test]
fn replacement_while_initial_or_additional_card_is_open_requires_a_new_decision() {
    for dynamic in [false, true] {
        let (h, facts) = rename_harness();
        let approvals = ApprovalStore::at(&h.approvals_path);
        let run = if dynamic {
            h.service.submit(owner_request("const a='Blue'; return await agent('x',{account:a})")).unwrap().run
        } else {
            h.service.submit(agent_request("return await agent('x',{account:'Blue'})")).unwrap().run
        };
        let card = if dynamic {
            additional_account_card(&h, &run)
        } else {
            approvals.get(run.approval_id.as_ref().unwrap(), chrono::Utc::now()).unwrap().unwrap()
        };
        assert_eq!(card.details["accountIds"]["Blue"], "id-1");
        facts.stage.store(2, Ordering::SeqCst);
        approvals.decide(&card.approval_id, true, None, chrono::Utc::now()).unwrap();
        wait_for(&h, &run.run_id, |_| approvals.list(false, chrono::Utc::now()).unwrap().iter()
            .any(|c| c.details["accountIds"]["Blue"] == "id-2"));
        let fresh = approvals.list(false, chrono::Utc::now()).unwrap().remove(0);
        assert_ne!(fresh.approval_id, card.approval_id);
        assert_ne!(fresh.request_sha256, card.request_sha256);
        assert_eq!(h.fake.starts(), 0);
        approvals.decide(&fresh.approval_id, true, None, chrono::Utc::now()).unwrap();
        assert_eq!(finished(&h, &run.run_id).result, Some(json!("x")));
        assert_eq!(h.fake.state.lock().unwrap().starts[0].profile.as_deref(), Some("id-2"));
    }
}

const DYNAMIC_STEP: &str = "const a='codex-b'; return await agent('x',{account:a})";

#[test]
fn failed_expansion_write_refuses_dispatch_and_resume_repairs_the_consumed_card() {
    let mut h = harness(Fake::new(|p, _| Some(p.to_string())));
    let run = h.service.submit(owner_request(DYNAMIC_STEP)).unwrap().run;
    let card = additional_account_card(&h, &run);
    let approvals = ApprovalStore::at(&h.approvals_path);
    let db = rusqlite::Connection::open(h.dir.join("workflows/runs.sqlite3")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_expansion BEFORE UPDATE OF data ON workflow_run
        WHEN json_extract(OLD.data,'$.accountIntent') IS NOT NULL AND json_extract(NEW.data,'$.accountIntent') IS NULL
        BEGIN SELECT RAISE(ABORT,'injected expansion failure'); END;").unwrap();
    approvals.decide(&card.approval_id, true, None, chrono::Utc::now()).unwrap();
    let failed = finished(&h, &run.run_id);
    assert_eq!(failed.error.unwrap().code, "account_plan_write_failed");
    assert!(failed.step_profiles.is_empty());
    assert_eq!(failed.account_intent.unwrap().approval_id, card.approval_id);
    assert_eq!(approvals.get(&card.approval_id, chrono::Utc::now()).unwrap().unwrap().state, ApprovalState::Consumed);
    assert!(h.service.store().steps(&run.run_id).unwrap().is_empty());
    assert!(!h.events.lock().unwrap().iter().any(|(_, e)| e["reason"] == "consumed"));
    assert_eq!(h.fake.starts(), 0);
    db.execute_batch("DROP TRIGGER fail_expansion").unwrap();
    drop(db);
    h.service = new_service(&h.dir, h.fake.clone(), Some(ApprovalStore::at(&h.approvals_path)), h.events.clone());
    h.service.recover();
    let resumed = h.service.resume(&run.run_id, true).unwrap().run;
    assert_eq!(resumed.approval_id.as_ref(), Some(&card.approval_id));
    let repaired = finished(&h, &resumed.run_id);
    assert_eq!(repaired.result, Some(json!("x")));
    assert_eq!(repaired.account_ids["codex-b"], "id-codex-b");
    assert!(repaired.account_intent.is_none());
    assert_eq!(approvals.list(true, chrono::Utc::now()).unwrap().len(), 1);
    assert_eq!(h.fake.starts(), 1);
}

#[test]
fn crash_on_either_side_of_expansion_commit_replays_only_the_same_card() {
    for boundary in ["staged", "consumed", "saved"] {
        let mut h = harness(Fake::new(|p, _| Some(p.to_string())));
        let approvals = ApprovalStore::at(&h.approvals_path);
        let store = h.service.store();
        let mut run = submit_run(store, Some(&approvals), &FakeFacts, &WorkflowSettings::default(), owner_request(DYNAMIC_STEP)).unwrap().run;
        let (_, request) = accounts::proposal(&run, &FakeFacts, "codex-b").unwrap();
        let GateOutcome::Pending { record, .. } = approvals.request_workflow_account(request.clone(), chrono::Utc::now()).unwrap() else { panic!() };
        approvals.decide(&record.approval_id, true, None, chrono::Utc::now()).unwrap();
        run.account_intent = Some(AccountIntent { account: "codex-b".into(), approval_id: record.approval_id.clone(), digest: request.request_sha256.clone() });
        store.save_run(&mut run).unwrap();
        for field in ["run", "digest", "id"] {
            let mut other = request.clone();
            let mut id = record.approval_id.clone();
            match field {
                "run" => other.details["runId"] = json!("wrong-run"),
                "digest" => other.request_sha256.push('0'),
                _ => id.push('0'),
            }
            assert!(approvals.consume_workflow_plan(&id, &other, chrono::Utc::now()).unwrap().is_none());
        }
        if boundary != "staged" {
            assert!(approvals.consume_workflow_plan(&record.approval_id, &request, chrono::Utc::now()).unwrap().is_some());
        }
        if boundary == "saved" {
            accounts::finish_intent(store, Some(&approvals), &FakeFacts, &mut run).unwrap().unwrap();
        }
        assert_eq!(h.fake.starts(), 0);
        h.service = new_service(&h.dir, h.fake.clone(), Some(ApprovalStore::at(&h.approvals_path)), h.events.clone());
        h.service.recover();
        let done = finished(&h, &run.run_id);
        assert_eq!(done.result, Some(json!("x")), "{boundary}");
        assert_eq!(done.approval_id.as_ref(), Some(&record.approval_id));
        assert_eq!(done.account_ids["codex-b"], "id-codex-b");
        assert!(done.account_intent.is_none());
        assert_eq!(h.service.store().steps(&run.run_id).unwrap().len(), 1);
        assert_eq!(h.fake.starts(), 1);
        assert_eq!(approvals.list(true, chrono::Utc::now()).unwrap().len(), 1);
    }
}

#[test]
fn agent_and_token_caps_throw_inside_the_script() {
    let h = harness(Fake::with(|p, _| Some(p.to_string()), 600, 0));
    let mut request = owner_request("const out = []\nfor (const p of ['a','b','c']) { try { out.push(await agent(p)) } catch (e) { out.push(e.code) } }\nreturn out");
    request.limits.max_agents = Some(2);
    let run = finished(&h, &h.service.submit(request).unwrap().run.run_id);
    assert_eq!(run.result, Some(json!(["a", "b", "agent_limit"])));
    let mut request = owner_request("const out = []\nfor (const p of ['a','b','c']) { try { out.push(await agent(p)) } catch (e) { out.push(e.code) } }\nreturn {out, spent: budget.spent(), total: budget.total}");
    request.limits.max_tokens = Some(1000);
    let run = finished(&h, &h.service.submit(request).unwrap().run.run_id);
    assert_eq!(run.result, Some(json!({"out": ["a", "b", "budget_exhausted"], "spent": 1200, "total": 1000})));
    let run = finished(&h, &h.service.submit(owner_request("return await agent('account step', {account: 'codex-b'})")).unwrap().run.run_id);
    assert!(run.step_profiles.iter().any(|name| name == "codex-b"));
    assert_eq!(run.result, Some(json!("account step")));
    let run = finished(&h, &h.service.submit(owner_request("try { await agent('x', {'account': 'codex-b', profile: 'codex-b'}) } catch (e) { return e.code }")).unwrap().run.run_id);
    assert_eq!(run.result, Some(json!("invalid_option")));
    // Bad options throw too.
    let run = finished(&h, &h.service.submit(owner_request("try { await agent('x', {isolation: 'worktree'}) } catch (e) { return e.code }")).unwrap().run.run_id);
    assert_eq!(run.result, Some(json!("unsupported_option")));
    let run = finished(&h, &h.service.submit(owner_request("try { await agent('x', {schema: {type: 'object', properties: {}, required: ['a']}}) } catch (e) { return e.code }")).unwrap().run.run_id);
    assert_eq!(run.result, Some(json!("invalid_schema")));
}

#[test]
fn concurrency_is_capped_per_run() {
    let h = harness(Fake::with(|p, _| Some(p.to_string()), 1, 3));
    let mut request = owner_request("return await parallel([1,2,3,4,5,6].map(i => () => agent('p' + i)))");
    request.limits.max_concurrency = Some(2);
    let run = finished(&h, &h.service.submit(request).unwrap().run.run_id);
    assert_eq!(run.counts.done, 6);
    let max_live = h.fake.state.lock().unwrap().max_live;
    assert!(max_live <= 2, "max live {max_live}");
}

#[test]
fn schema_mismatch_gets_one_repair_then_null() {
    let schema = "{type: 'object', properties: {ok: {type: 'boolean'}}, required: ['ok']}";
    // First answer wrong, the repair right.
    let h = harness(Fake::new(|_, nth| Some(if nth == 1 { "not json".into() } else { "{\"ok\": true}".into() })));
    let run = finished(&h, &h.service.submit(owner_request(&format!("return await agent('x', {{schema: {schema}}})"))).unwrap().run.run_id);
    assert_eq!(run.result, Some(json!({"ok": true})));
    let steps = h.service.store().steps(&run.run_id).unwrap();
    assert_eq!(steps[0].repairs, 1);
    assert_eq!(steps[0].ask_ids.len(), 2);
    // Both wrong: null and a schema_mismatch log line.
    let h = harness(Fake::new(|_, _| Some("{\"ok\": \"yes\"}".into())));
    let run = finished(&h, &h.service.submit(owner_request(&format!("return await agent('x', {{schema: {schema}}})"))).unwrap().run.run_id);
    assert_eq!(run.result.clone().unwrap_or(Value::Null), Value::Null);
    assert_eq!(run.state, RunState::Completed);
    assert_eq!(run.counts.failed, 1);
    let log = h.service.store().log_tail(&run.run_id, 10).unwrap();
    assert!(log.iter().any(|l| l.text.contains("schema_mismatch")), "{log:?}");
}

#[test]
fn failed_steps_are_null_and_script_errors_end_the_run() {
    let h = harness(Fake::new(|p, _| Some(if p == "bad" { "!fail".into() } else { p.into() })));
    let run = finished(&h, &h.service.submit(owner_request("return await parallel([() => agent('good'), () => agent('bad')])")).unwrap().run.run_id);
    assert_eq!(run.result, Some(json!(["good", null])));
    let run = finished(&h, &h.service.submit(owner_request("await agent('good')\nthrow new Error('nope')")).unwrap().run.run_id);
    assert_eq!(run.state, RunState::Errored);
    assert_eq!(run.error.as_ref().unwrap().code, "script_error");
    assert!(run.error.as_ref().unwrap().message.contains("nope"));
}

fn wait_steps_running(h: &Harness, run_id: &str, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        h.service.tick();
        let steps = h.service.store().steps(run_id).unwrap();
        if steps.len() == n && steps.iter().all(|s| s.state == StepState::Running) {
            return;
        }
        assert!(Instant::now() < deadline, "{steps:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn stop_kills_the_script_and_stops_running_steps() {
    let h = harness(Fake::new(|_, _| None));
    let run = h.service.submit(owner_request("return await parallel([() => agent('a'), () => agent('b')])")).unwrap().run;
    wait_steps_running(&h, &run.run_id, 2);
    h.service.stop(&run.run_id, StopReason::User).unwrap();
    let run = finished(&h, &run.run_id);
    assert_eq!(run.state, RunState::Stopped);
    assert_eq!(run.stop_reason, Some(StopReason::User));
    assert_eq!(h.fake.state.lock().unwrap().stopped.len(), 2);
    assert_eq!(run.counts.failed, 2);
    // A stop request written by another process (Agent Bus workflow_stop).
    let run = h.service.submit(owner_request("return await agent('a')")).unwrap().run;
    wait_steps_running(&h, &run.run_id, 1);
    h.service.store().request_stop(&run.run_id, StopReason::Model).unwrap();
    let run = finished(&h, &run.run_id);
    assert_eq!(run.stop_reason, Some(StopReason::Model));
    // Stopping a pending run needs no driver.
    let pending = h.service.submit(agent_request("return 1")).unwrap().run;
    assert_eq!(h.service.stop(&pending.run_id, StopReason::User).unwrap().state, RunState::Stopped);
}

#[test]
fn resume_reuses_finished_steps_and_needs_no_new_approval() {
    let fail_second = Arc::new(AtomicBool::new(true));
    let flag = fail_second.clone();
    let h = harness(Fake::new(move |p, _| Some(if p == "two" && flag.load(Ordering::SeqCst) { "!fail".into() } else { format!("r:{p}") })));
    let body = "const a = await agent('one')\nconst b = await agent('two')\nif (b === null) throw new Error('two failed')\nreturn [a, b]";
    let first = h.service.submit(agent_request(body)).unwrap().run;
    approve(&h, &first);
    let first = finished(&h, &first.run_id);
    assert_eq!(first.state, RunState::Errored);
    assert_eq!(h.fake.starts(), 2);
    fail_second.store(false, Ordering::SeqCst);
    let mut request = agent_request(body);
    request.resume_from_run_id = Some(first.run_id.clone());
    let second = h.service.submit(request).unwrap().run;
    assert_eq!(second.state, RunState::Running, "same script, same caps: no new approval");
    let second = finished(&h, &second.run_id);
    assert_eq!(second.result, Some(json!(["r:one", "r:two"])));
    assert_eq!(second.counts.cached, 1);
    assert_eq!(h.fake.starts(), 3, "only the failed step ran again");
    // An edited script asks the owner again.
    let mut request = agent_request(&format!("{body}\n// edited"));
    request.resume_from_run_id = Some(first.run_id.clone());
    assert_eq!(h.service.submit(request).unwrap().run.state, RunState::PendingApproval);
    // Another agent may not resume it.
    let mut request = agent_request(body);
    request.author = Some(Author::Agent { cutex_session_id: "cutex.other".into(), name: None });
    request.resume_from_run_id = Some(first.run_id.clone());
    assert_eq!(h.service.submit(request).unwrap_err().code, "not_run_author");
}

#[test]
fn fresh_install_stops_at_restart_and_allows_manual_resume_and_plan_approval() {
    let mut h = harness(Fake::new(|p, _| Some(p.to_string())));
    let home = h.dir.join("home");
    crate::config::fresh_agent_permissions::run_at(&home, false, chrono::Utc::now()).unwrap();
    let raw = std::fs::read(home.join("config.json")).unwrap();
    let settings = serde_json::from_slice::<crate::profiles::model::CodezConfig>(&raw).unwrap().workflows;
    let body = "return await agent('one')";
    // Persist a running plan just before the driver would start.
    let run = submit_run(h.service.store(), None, &FakeFacts, &settings, owner_request(body)).unwrap().run;
    assert_eq!(run.state, RunState::Running);
    h.service = WorkflowService::new(
        WorkflowStore::open(h.dir.join("workflows")).unwrap(),
        h.fake.clone(),
        Arc::new(FakeFacts),
        ExecMode::InProcess,
        Some(ApprovalStore::at(&h.approvals_path)),
        Arc::new(|_, _| {}),
        Arc::new(move || settings.clone()),
    );
    h.service.set_poll_interval(Duration::from_millis(10));
    h.service.recover();
    let stopped = finished(&h, &run.run_id);
    assert_eq!(stopped.stop_reason, Some(StopReason::Interrupted));
    assert_eq!(h.fake.starts(), 0);
    let mut resume = owner_request(body);
    resume.resume_from_run_id = Some(run.run_id);
    let resumed = h.service.submit(resume).unwrap().run;
    assert_eq!(finished(&h, &resumed.run_id).result, Some(json!("one")));
    let proposal = h.service.submit(agent_request(body)).unwrap().run;
    assert_eq!(proposal.state, RunState::PendingApproval);
    assert_eq!(h.fake.starts(), 1);
}

#[test]
fn restart_recovery_reattaches_a_step_waiting_for_a_known_quota_reset() {
    let fake = Fake::with(|p, _| Some(format!("r:{p}")), 10, 0);
    let h = harness(fake.clone());
    // First execution: both steps answered; capture the journal shape.
    let body = "const a = await agent('one')\nconst b = await agent('two')\nreturn [a, b]";
    let done = finished(&h, &h.service.submit(owner_request(body)).unwrap().run.run_id);
    let steps = h.service.store().steps(&done.run_id).unwrap();
    assert_eq!(steps.len(), 2);
    // Rebuild that run as a daemon exit would leave it: running, step one
    // done, step two's ask still alive (a fresh fake ask), no driver.
    let mut run = done.clone();
    run.run_id = "wr-restarted".into();
    run.state = RunState::Running;
    run.result = None;
    run.ended_at = None;
    h.service.store().insert_run(&run).unwrap();
    let mut one = steps[0].clone();
    one.run_id = run.run_id.clone();
    h.service.store().save_step(&one).unwrap();
    let handle = fake.start(&StepStart {
        run_id: run.run_id.clone(), run_name: "demo".into(), run_seq: 9, step_key: steps[1].step_key.clone(), label: None,
        profile: None, model: None, effort: None, cwd: "/tmp".into(), origin: run.step_origin(), permissions: None, title: "t".into(),
        brief: "x\nTask:\ntwo".into(), action_id: "a".into(),
    }).unwrap();
    let mut two = steps[1].clone();
    two.run_id = run.run_id.clone();
    two.state = StepState::Running;
    two.result = None;
    two.tokens = 0;
    two.ended_at = None;
    two.session_id = Some(handle.session_id);
    two.ask_id = Some(handle.ask_id.clone());
    two.ask_ids = vec![handle.ask_id.clone()];
    h.service.store().save_step(&two).unwrap();
    fake.state.lock().unwrap().asks.get_mut(&handle.ask_id).unwrap().settled = Some(AskPoll::Pending { progress: None,
        activity: None, tokens: 5, blocked: true, quota_reset_known: true,
    });
    let starts = fake.starts();
    let second = new_service(&h.dir, fake.clone(), None, Arc::new(Mutex::new(Vec::new())));
    fake.state.lock().unwrap().unavailable_polls = 1;
    second.recover();
    assert_eq!(second.store().run(&run.run_id).unwrap().unwrap().state, RunState::Running);
    assert!(fake.state.lock().unwrap().stopped.is_empty());
    second.tick();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if second.store().step(&run.run_id, &two.step_key).unwrap().unwrap().tokens == 5 {
            break;
        }
        assert!(Instant::now() < deadline, "the recovered driver did not poll the held step");
        std::thread::sleep(Duration::from_millis(10));
    }
    fake.state.lock().unwrap().asks.get_mut(&handle.ask_id).unwrap().settled = None;
    let recovered = loop {
        let current = second.store().run(&run.run_id).unwrap().unwrap();
        if current.state.is_terminal() {
            break current;
        }
        assert!(Instant::now() < deadline, "{current:?}");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(recovered.state, RunState::Completed, "{recovered:?}");
    assert_eq!(recovered.result, Some(json!(["r:one", "r:two"])));
    assert_eq!(fake.starts(), starts, "the finished step was not repeated, the live one re-attached");
    assert!(second.wait_idle(Duration::from_secs(5)));
}

#[test]
fn restart_with_a_lost_step_stops_the_run_as_interrupted() {
    let fake = Fake::new(|_, _| Some("done".into()));
    let h = harness(fake.clone());
    let run = h.service.submit(agent_request("return await agent('one')")).unwrap().run;
    approve(&h, &run);
    // Build the restart journal only after the original driver has exited (finished also waits idle).
    // Clearing the driver map did not stop its thread: it could see the missing ask, return null to
    // the script and overwrite recovery's Stopped(Interrupted) with Completed.
    let mut run = finished(&h, &run.run_id);
    let mut step = h.service.store().steps(&run.run_id).unwrap().remove(0);
    step.state = StepState::Running;
    step.result = None;
    step.ended_at = None;
    h.service.store().save_step(&step).unwrap();
    run.state = RunState::Running;
    run.result = None;
    run.ended_at = None;
    run.notified = false;
    run.counts = run_counts(std::slice::from_ref(&step));
    h.service.store().save_run(&mut run).unwrap();
    // The step's ask vanished with the restart.
    {
        let mut state = fake.state.lock().unwrap();
        state.asks.clear();
        state.notices.clear();
    }
    let starts = fake.starts();
    let second = new_service(&h.dir, fake.clone(), None, Arc::new(Mutex::new(Vec::new())));
    second.recover();
    let run = second.store().run(&run.run_id).unwrap().unwrap();
    assert_eq!(run.state, RunState::Stopped);
    assert_eq!(run.stop_reason, Some(StopReason::Interrupted));
    assert_eq!(run.error.as_ref().map(|error| error.code.as_str()), Some(STEP_OUTCOME_UNKNOWN));
    assert_eq!(second.store().steps(&run.run_id).unwrap()[0].error.as_ref().unwrap().code, STEP_OUTCOME_UNKNOWN);
    assert_eq!(fake.starts(), starts, "recovery must not start another step for the lost ask");
    assert!(fake.state.lock().unwrap().notices.iter().any(|(_, t)| t.contains("resume_from_run_id")));
}

#[test]
fn restart_recovers_the_ask_created_before_starting_step_was_linked() {
    for answered in [true, false] {
        let fake = Fake::new(|_, _| Some("done".into()));
        let mut h = harness(fake.clone());
        let body = "return await agent('one')";
        let started = h.service.submit(owner_request(body)).unwrap().run;
        let mut run = finished(&h, &started.run_id);
        let mut step = h.service.store().steps(&run.run_id).unwrap().remove(0);
        let ask_id = step.ask_id.take().unwrap();
        let session_id = step.session_id.take().unwrap();
        step.ask_ids.clear();
        step.state = StepState::Starting;
        step.result = None;
        step.ended_at = None;
        h.service.store().save_step(&step).unwrap();
        run.state = RunState::Running;
        run.result = None;
        run.ended_at = None;
        h.service.store().save_run(&mut run).unwrap();

        if !answered {
            fake.state.lock().unwrap().asks.get_mut(&ask_id).unwrap().settled = Some(AskPoll::Pending { progress: None,
                activity: None, tokens: 1, blocked: false, quota_reset_known: false,
            });
        }
        h.service = new_service(&h.dir, fake.clone(), Some(ApprovalStore::at(&h.approvals_path)), h.events.clone());
        h.service.recover();
        let old = h.service.store().step(&run.run_id, &step.step_key).unwrap().unwrap();
        assert_eq!(old.session_id.as_deref(), Some(session_id.as_str()));
        assert_eq!(old.ask_id.as_deref(), Some(ask_id.as_str()));
        assert_eq!(old.ask_ids, vec![ask_id.clone()]);
        assert_eq!(fake.starts(), 1);

        let resumed = h.service.resume(&run.run_id, true).unwrap().run;
        if answered {
            assert_eq!(old.state, StepState::Done);
            let resumed = finished(&h, &resumed.run_id);
            assert_eq!(resumed.result, Some(json!("done")));
            assert_eq!(resumed.counts.cached, 1);
            assert_eq!(fake.starts(), 1);
        } else {
            assert_eq!(old.error.unwrap().code, STEP_OUTCOME_UNKNOWN);
            assert!(fake.state.lock().unwrap().stopped.contains(&ask_id));
            assert_eq!(resumed.state, RunState::PendingApproval);
            assert_eq!(fake.starts(), 1);
        }
    }
}

#[test]
fn quota_retry_after_restart_reuses_completed_steps_and_requires_owner_for_unknown_outcome() {
    let blocked = Arc::new(AtomicBool::new(true));
    let flag = blocked.clone();
    let fake = Fake::new(move |prompt, _| {
        if prompt == "write" && flag.load(Ordering::SeqCst) {
            None
        } else {
            Some(format!("result:{prompt}"))
        }
    });
    let mut h = harness(fake.clone());
    let body = "const a = await agent('inspect'); const b = await agent('write'); return [a, b]";
    let run = h.service.submit(agent_request(body)).unwrap().run;
    approve(&h, &run);
    wait_for(&h, &run.run_id, |current| current.state == RunState::Running);
    let deadline = Instant::now() + Duration::from_secs(15);
    let ask_id = loop {
        if let Some(step) = h.service.store().steps(&run.run_id).unwrap()
            .into_iter().find(|step| step.prompt == "write" && step.state == StepState::Running)
        {
            break step.ask_id.unwrap();
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    };
    fake.state.lock().unwrap().asks.get_mut(&ask_id).unwrap().settled = Some(AskPoll::Pending { progress: None,
        activity: None, tokens: 5, blocked: true, quota_reset_known: true,
    });
    // A quota hold with a known reset survives a poll. Losing the receipt
    // instead of receiving the answer routes the retry to the owner.
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(h.service.store().run(&run.run_id).unwrap().unwrap().state, RunState::Running);
    fake.state.lock().unwrap().asks.remove(&ask_id);
    let stopped = finished(&h, &run.run_id);
    assert_eq!(stopped.error.as_ref().unwrap().code, STEP_OUTCOME_UNKNOWN);
    assert_eq!(stopped.counts.done, 1);

    let service = new_service(&h.dir, fake.clone(), Some(ApprovalStore::at(&h.approvals_path)), h.events.clone());
    service.recover();
    let mut request = agent_request(body);
    request.resume_from_run_id = Some(run.run_id);
    let retry = service.submit(request).unwrap();
    assert_eq!(retry.run.state, RunState::PendingApproval);
    assert_eq!(retry.approval.unwrap().details["unconfirmedSteps"], true);
    assert_eq!(fake.starts(), 2);

    // If the owner declines this retry, a new retry of the declined run
    // still needs confirmation and inherits the original completed step.
    ApprovalStore::at(&h.approvals_path).decide(retry.run.approval_id.as_ref().unwrap(), false, None, chrono::Utc::now()).unwrap();
    service.tick();
    assert_eq!(service.store().run(&retry.run.run_id).unwrap().unwrap().state, RunState::Rejected);
    let mut request = agent_request(body);
    request.resume_from_run_id = Some(retry.run.run_id);
    let retry = service.submit(request).unwrap().run;
    assert_eq!(retry.state, RunState::PendingApproval);
    assert_eq!(fake.starts(), 2);

    blocked.store(false, Ordering::SeqCst);
    h.service = service;
    approve(&h, &retry);
    let result = finished(&h, &retry.run_id);
    assert_eq!(result.result, Some(json!(["result:inspect", "result:write"])));
    assert_eq!(result.counts.cached, 1);
    assert_eq!(result.counts.done, 1);
    assert_eq!(fake.starts(), 3);
    let state = fake.state.lock().unwrap();
    assert_eq!(state.starts.iter().filter(|step| task_of(&step.brief) == "inspect").count(), 1);
}

#[test]
fn finished_runs_are_kept_past_the_old_30_day_limit() {
    let h = harness(Fake::new(|p, _| Some(format!("ok:{p}"))));
    let run = finished(&h, &h.service.submit(owner_request("return await agent('one')")).unwrap().run.run_id);
    assert_eq!(run.state, RunState::Completed, "{run:?}");
    let released = h.fake.state.lock().unwrap().released.len();
    // Owner decision 2026-10-23: no timed deletion by default.
    assert_eq!(FINISHED_RUN_RETENTION_DAYS, None);
    let much_later = chrono::Utc::now() + chrono::Duration::days(400);
    h.service.prune_finished_older_than(FINISHED_RUN_RETENTION_DAYS, much_later);
    h.service.prune();
    assert!(h.service.store().run(&run.run_id).unwrap().is_some(), "the run survives");
    assert_eq!(h.service.store().steps(&run.run_id).unwrap().len(), 1, "its steps too");
    assert_eq!(h.fake.state.lock().unwrap().released.len(), released, "no step session released by a prune");
    // An explicit retention (a future storage-page setting) still applies.
    h.service.prune_finished_older_than(Some(30), chrono::Utc::now());
    assert!(h.service.store().run(&run.run_id).unwrap().is_some(), "not old enough");
    h.service.prune_finished_older_than(Some(30), much_later);
    assert!(h.service.store().run(&run.run_id).unwrap().is_none());
}

#[test]
fn json_answers_are_found_bare_or_fenced() {
    assert_eq!(parse_json_answer("{\"a\":1}"), Some(json!({"a": 1})));
    assert_eq!(parse_json_answer("Sure:\n```json\n{\"a\": {\"b\": [1]}}\n```"), Some(json!({"a": {"b": [1]}})));
    assert_eq!(parse_json_answer("no {json here"), None);
    assert!(validate_schema(&json!({"type": "object", "properties": {"a": {}}, "required": ["a"]})).is_ok());
    assert!(validate_schema(&json!({"type": "array"})).is_err());
}

#[test]
fn settings_patch_strictly_and_view_ranges() {
    let base = WorkflowSettings::default();
    let next = base.patched(&json!({"defaultMaxAgents": 10, "requireApproval": false})).unwrap();
    assert_eq!(next.default_max_agents, 10);
    assert!(!next.require_approval);
    assert!(base.patched(&json!({"defaultMaxAgents": 0})).is_err());
    assert!(base.patched(&json!({"bogus": 1})).is_err());
    assert!(base.patched(&json!({"defaultMaxTokens": 30_000_000})).is_err(), "above the ceiling");
    let view = base.view();
    assert_eq!(view["workflowsDefault"]["autoResumeAfterRestart"], false);
    assert_eq!(view["workflows"]["autoResumeAfterRestart"], true);
    assert_eq!(view["workflows"]["defaultMaxAgents"], json!(30));
    assert_eq!(view["workflows"]["defaultMaxConcurrency"], json!(4));
    assert_eq!(view["workflows"]["defaultMaxTokens"], json!(2_000_000));
    assert_eq!(view["workflowsRange"]["maxConcurrentSteps"], json!([1, 64]));
    // Stored config: absent when default, round-trips otherwise.
    let config: crate::profiles::model::CodezConfig = serde_json::from_value(json!({"workflows": {"maxConcurrentSteps": 3}})).unwrap();
    assert_eq!(config.workflows.max_concurrent_steps, 3);
    assert!(serde_json::to_value(crate::profiles::model::CodezConfig::default()).unwrap().get("workflows").is_none());
}
