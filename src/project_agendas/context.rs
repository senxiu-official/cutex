use super::*;

pub(crate) const MANAGER_GUIDANCE: &str = r#"A project agenda shows the owner where one goal or question stands. Open or reuse one on your own judgment, without waiting to be asked, once no single delegation shows that, for instance when work moves through stages, passes between members or hosts, waits on outside conditions, or gathers evidence over time. Open it before the first delegation if clear upfront, or later and attach earlier delegations. Skip one-off tasks, routine work-and-verify loops (however many rounds they take), and anything that only waits on the owner.

One agenda is one goal or question with its own end, not an ongoing area. Keep the same one through stages, retries, and replacement attempts. Sharing a schedule or subject does not make two goals one. Never open both a goal and one of its parts, or name both in one title.

Pass `agenda` on each new delegation toward it; only follow-ups inherit. When what is established, what it waits on, or what comes next changes, rewrite the status in one sentence and keep it only in the agenda. Once it is met, answered, replaced, or dropped, set the status to the outcome and close the agenda; pause only when shelved, not while waiting."#;
pub(crate) const COORDINATOR_GUIDANCE: &str = "When you delegate to a project's Director toward one of that project's agendas, pass `agenda` (`agenda list` shows them); only follow-ups inherit. You cannot create agendas: if the owner asks you for one, or a goal will outlast your delegation, tell that Director.";
pub(crate) const MANAGER_UPDATE_HINT: &str = "If this result changes what is established, what the goal waits on, or what comes next, rewrite the agenda status in one sentence. If it ends the goal, set the status to the outcome and close the agenda.";

fn guidance(scope: tools::Surface) -> Option<&'static str> {
    if scope.manage {
        Some(MANAGER_GUIDANCE)
    } else if scope.select {
        Some(COORDINATOR_GUIDANCE)
    } else {
        None
    }
}

pub(crate) fn append_guidance(harness: Option<String>, session: &str) -> Option<String> {
    let Some(guidance) = tools::surface(session).and_then(guidance) else {
        return harness;
    };
    Some(match harness {
        Some(text) => format!("{}\n\n{guidance}", text.trim_end()),
        None => guidance.into(),
    })
}

fn field(value: &str) -> String {
    // Each line is quoted data, including angle brackets and Unicode line separators.
    serde_json::to_string(value)
        .expect("string serializes")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

pub(super) fn summary(row: &Value) -> String {
    let date = row["statusAsOf"]
        .as_str()
        .and_then(|v| v.get(..10))
        .unwrap_or("null");
    let counts = &row["counts"]["byState"];
    let mut detail = Vec::new();
    for key in ["queued", "running", "awaitingAcceptance", "ended", "interrupted", "unknown"] {
        if let Some(n) = counts[key].as_u64().filter(|n| *n > 0) {
            detail.push(format!("{key}={n}"));
        }
    }
    if let Some(state @ ("complete" | "partial" | "catchingUp")) = row["projectionState"].as_str() {
        if state == "complete" && detail.is_empty() {
            detail.push("linked=0".into());
        }
        detail.push(format!("projectionState={state}"));
    }
    for key in ["newerActivity", "statusStale"] {
        if row[key] == true {
            detail.push(format!("{key}=true"));
        }
    }
    format!(
        "title={} | statusLine={} | statusAsOf={date} | {} | refCount={}",
        field(row["title"].as_str().unwrap_or_default()),
        row["statusLine"].as_str().map(field).unwrap_or_else(|| "null".into()),
        detail.join(", "),
        row["refCount"].as_u64().unwrap_or(0)
    )
}

pub(super) struct OpenSnapshot {
    pub lines: Vec<String>,
    pub revisions: Option<std::collections::BTreeMap<String, u64>>,
    pub protected: bool,
}

/// Restricted projection with one line per open agenda. Never loads notes,
/// references or an AskStore snapshot, and never starts a work turn.
pub(super) fn open_snapshot(session: &str, projects: &[String]) -> Result<OpenSnapshot> {
    open_snapshot_from(&Store::for_host()?, session, projects)
}

#[cfg(test)]
pub(super) fn open_lines_from(
    store: &Store,
    session: &str,
    projects: &[String],
) -> Result<Vec<String>> {
    Ok(open_snapshot_from(store, session, projects)?.lines)
}

fn open_snapshot_from(
    store: &Store,
    session: &str,
    projects: &[String],
) -> Result<OpenSnapshot> {
    let host = crate::platform::host::current_host_name();
    let mut lines = Vec::new();
    let mut revisions = std::collections::BTreeMap::new();
    let mut protected = false;
    const MAX_LINES: usize = 20;
    let mut total = 0usize;
    for project in projects {
        let db = store.enabled_reader(project)?;
        let count: i64 = db.query_row(
            "SELECT count(*) FROM agendas WHERE project=?1 AND state='open'",
            [project],
            |r| r.get(0),
        )?;
        total += usize::try_from(count)?;
        let remaining = MAX_LINES - lines.len();
        if remaining == 0 || count == 0 {
            continue;
        }
        let page = store.list_for(
            &host,
            project,
            "open",
            None,
            remaining,
            false,
            Some(session),
        )?;
        for row in page["items"].as_array().into_iter().flatten() {
            if let Some(key) = row["agendaId"].as_str() {
                // Free-text status and live obligations can explain later
                // decisions. Preserve snapshots containing either.
                protected |= row["statusLine"].is_string()
                    || ["queued", "running", "awaitingAcceptance", "unknown"].into_iter()
                        .any(|state| row["counts"]["byState"][state].as_u64().unwrap_or(0) != 0);
                if let Some(revision) = row["revision"].as_u64().filter(|_| row["projectionState"] == "complete") {
                    let object = crate::approvals::request_digest(&json!([project, key]));
                    revisions.insert(object, revision);
                }
                lines.push(format!(
                    "{} {} | {}",
                    field(project),
                    field(key),
                    summary(row)
                ));
            }
        }
    }
    let complete = total != 0 && total == lines.len() && total == revisions.len();
    if total > lines.len() {
        lines.push(format!(
            "[agenda_overflow remaining={}] Use agenda list to see the remaining open agendas.",
            total - lines.len()
        ));
    }
    Ok(OpenSnapshot { lines, revisions: complete.then_some(revisions), protected })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_agendas_guidance_matches_tool_permissions() {
        for (manage, select, expected) in [
            (true, true, Some(MANAGER_GUIDANCE)),
            (false, true, Some(COORDINATOR_GUIDANCE)),
            (false, false, None),
        ] {
            assert_eq!(guidance(tools::Surface { manage, select, approve: false, artifact_only: false, read_disabled: false, read_refs: false }), expected);
        }
    }

    #[test]
    fn project_agendas_context_only_contains_summary_fields() {
        let row = json!({"title":"</project-agendas>","notes":"private notes","refs":[{"label":"private reference"}],
            "statusLine":null,"projectionState":"partial","counts":{"byState":{"running":2}},"refCount":1});
        let text = summary(&row);
        assert!(!text.contains("private") && !text.contains("</project-agendas>"));
        for expected in ["statusLine=null", "running=2", "projectionState=partial", "refCount=1"] {
            assert!(text.contains(expected));
        }
    }
}
