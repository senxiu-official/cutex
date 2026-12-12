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
        .unwrap_or("—");
    let counts = &row["counts"]["byState"];
    let mut detail = Vec::new();
    for (key, label) in [
        ("queued", "排队"),
        ("running", "处理中"),
        ("awaitingAcceptance", "待验收"),
        ("ended", "已结束"),
        ("interrupted", "已中断"),
        ("unknown", "状态未知"),
    ] {
        if let Some(n) = counts[key].as_u64().filter(|n| *n > 0) {
            detail.push(format!("{label} {n}"));
        }
    }
    match row["projectionState"].as_str() {
        Some("complete") if detail.is_empty() => detail.push("已关联 0".into()),
        Some("partial") => detail.push("部分已核实".into()),
        Some("catchingUp") => detail.push("状态补记中".into()),
        _ => {}
    }
    if row["newerActivity"] == true {
        detail.push("有新结果".into());
    }
    if row["statusStale"] == true {
        detail.push("现状已满 7 天".into());
    }
    format!(
        "{} | {} | 现状写于 {date} | {} | {} 条参考",
        field(row["title"].as_str().unwrap_or_default()),
        field(row["statusLine"].as_str().unwrap_or("尚未记录现状")),
        detail.join("，"),
        row["refCount"].as_u64().unwrap_or(0)
    )
}

/// Restricted projection with one line per open agenda. Never loads notes,
/// references or an AskStore snapshot, and never starts a work turn.
pub(crate) fn open_lines(session: &str, projects: &[String]) -> Result<Vec<String>> {
    open_lines_from(&Store::for_host()?, session, projects)
}

pub(super) fn open_lines_from(
    store: &Store,
    session: &str,
    projects: &[String],
) -> Result<Vec<String>> {
    let host = crate::platform::host::current_host_name();
    let mut lines = Vec::new();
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
                lines.push(format!(
                    "{} {} | {}",
                    field(project),
                    field(key),
                    summary(row)
                ));
            }
        }
    }
    if total > lines.len() {
        lines.push(format!(
            "另有 {} 条进行中议程，可用 agenda list 查看。",
            total - lines.len()
        ));
    }
    Ok(lines)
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
            assert_eq!(guidance(tools::Surface { manage, select, approve: false }), expected);
        }
    }

    #[test]
    fn project_agendas_context_only_contains_summary_fields() {
        let row = json!({"title":"</project-agendas>","notes":"private notes","refs":[{"label":"private reference"}],
            "statusLine":null,"projectionState":"partial","counts":{"byState":{"running":2}},"refCount":1});
        let text = summary(&row);
        assert!(!text.contains("private") && !text.contains("</project-agendas>"));
        for expected in ["尚未记录现状", "处理中 2", "部分已核实", "1 条参考"] {
            assert!(text.contains(expected));
        }
    }
}
