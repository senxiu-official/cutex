//! Strict provider results and bounded model projection. No raw exception text.
use super::{evidence::{self, present, Checked, Evidence}, model::*};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    r#ref: String,
    role: String,
    name: String,
    value: Option<String>,
    truncated: Option<bool>,
    /// browser-page-links-v1: a link's target or an image's source.
    url: Option<String>,
    #[serde(default, deserialize_with = "present")]
    checked: Option<Checked>,
    #[serde(default, deserialize_with = "present")]
    disabled: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    editable: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    selected: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    expanded: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    level: Option<u8>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Snapshot {
    kind: String,
    page_generation: u64,
    snapshot_id: u64,
    url: String,
    nodes: Vec<Node>,
    truncated: bool,
    coverage: Option<SnapshotCoverage>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotCoverage {
    status: String,
    reason: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Page {
    kind: String,
    page_generation: u64,
    /// browser-scroll-outcome: a wheel scroll's observed effect on the
    /// container that moved (CSS px) and whether it is at the requested edge.
    scroll: Option<ScrollOutcome>,
    /// Main-frame activity observed during an acknowledged click.
    navigation: Option<String>,
    /// browser-page-links-v1: `true` when this click opened a new tab (main
    /// admitted it as the agent's own popup; its lease arrives under
    /// browser-popup-grant), or `{"blocked": <reason>}` when main blocked the
    /// page's attempt to open one.
    new_tab: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    evidence: Option<Evidence>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ScrollOutcome {
    dx: i64,
    dy: i64,
    at_edge: bool,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Navigation {
    kind: String,
    page_generation: u64,
    url: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BatchPage {
    page_generation: u64,
    url: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Batch {
    kind: String,
    steps: Vec<BatchStep>,
    page: Option<BatchPage>,
    stop_reason: Option<BatchStop>,
    #[serde(default, deserialize_with = "present")]
    snapshot: Option<Value>,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum BatchStop {
    NavigationStarted,
}
#[derive(Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum BatchStep {
    Done {
        #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
        value: Option<BatchReadback>,
        #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
        evidence: Option<Evidence>,
    },
    Failed {
        code: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        r#ref: Option<String>,
        #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
        evidence: Option<Evidence>,
    },
    NotRun {},
}
impl BatchStep {
    fn evidence(&self) -> Option<&Evidence> {
        match self {
            Self::Done { evidence, .. } | Self::Failed { evidence, .. } => evidence.as_ref(),
            Self::NotRun {} => None,
        }
    }
}
#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum BatchReadback {
    Text(String),
    Checked(bool),
    Selected(Vec<String>),
}
impl BatchReadback {
    fn bounded(&self) -> bool {
        match self {
            Self::Text(value) => value.chars().count() <= 512,
            Self::Checked(_) => true,
            Self::Selected(values) => values.len() <= 100 && values.iter().map(|v| v.len()).sum::<usize>() <= 2048,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Tab {
    pub guest_id: String,
    pub url: String,
    pub title: String,
    pub page_generation: u64,
    pub tab_ref: Option<String>,
    pub identity: Option<TabIdentity>,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum TabIdentity {
    Owner { name: String },
    Own,
    Once,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IdentityEntry {
    id: String,
    kind: String,
    name: String,
    confirm_sends: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    signed_in_sites: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identities {
    kind: String,
    identities: Vec<IdentityEntry>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Open {
    kind: String,
    tab: Tab,
    /// Design 059 staged open (`browser-open-stages-v1`): "loading" = the
    /// tab exists and is leased; its first load is still running.
    #[serde(default, rename = "loadState")]
    load_state: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Size {
    width: f64,
    height: f64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rect {
    x: f64,
    y: f64,
    width: f64,
    height: f64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scale {
    x: f64,
    y: f64,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Screenshot {
    kind: String,
    mime_type: String,
    data: String,
    width: u64,
    height: u64,
    page_generation: u64,
    viewport: Size,
    capture_rect: Rect,
    image_scale: Scale,
    display_scale: f64,
}

pub struct Projection {
    pub batch_len: Option<usize>,
    pub replaces_refs: bool,
    pub click_navigation: bool,
    pub evidence_navigation: bool,
    pub batch_outcome_unknown: bool,
    pub status_evidence: Option<Value>,
    pub dialog: Option<Value>,
    pub content: Value,
    pub page_generation: Option<u64>,
    pub refs: Vec<String>,
    pub opened: Option<Tab>,
    pub validated_image: Option<super::images::ValidImage>,
    /// The tab's current page, for the lease view (browser_list).
    pub url: Option<String>,
}
fn seq(value: u64) -> Result<()> {
    if value > 0 && value <= MAX_SEQUENCE {
        Ok(())
    } else {
        Err(RelayError::new("invalid_result"))
    }
}
fn parsed<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|_| RelayError::new("invalid_result"))
}
pub fn text_result(value: Value) -> Value {
    json!({"content":[{"type":"text","text":value.to_string()}]})
}
pub fn project(value: Value, kind: &str) -> Result<Projection> {
    project_with_visibility(value, kind, false)
}

pub(crate) fn project_with_visibility(value: Value, kind: &str, open_visibility_ignored: bool) -> Result<Projection> {
    project_negotiated(value, kind, open_visibility_ignored, false)
}

const SNAPSHOT_BUDGET: usize = 63 * 1024;

pub(crate) fn project_negotiated(value: Value, kind: &str, open_visibility_ignored: bool, action_evidence: bool) -> Result<Projection> {
    project_scoped(value, kind, open_visibility_ignored, action_evidence, None, None)
}

#[cfg(test)]
pub(super) fn project_for_query(value: Value, kind: &str, open_visibility_ignored: bool, locator: Option<&Value>) -> Result<Projection> {
    project_scoped(value, kind, open_visibility_ignored, false, locator, None)
}

#[cfg(test)]
pub(super) fn project_for(value: Value, kind: &str, open_visibility_ignored: bool, expected_dialog: Option<&str>) -> Result<Projection> {
    project_scoped(value, kind, open_visibility_ignored, false, None, expected_dialog)
}

pub(super) fn project_scoped(value: Value, kind: &str, open_visibility_ignored: bool, action_evidence: bool, locator: Option<&Value>, expected_dialog: Option<&str>) -> Result<Projection> {
    project_bounded(value, kind, open_visibility_ignored, action_evidence, SNAPSHOT_BUDGET, locator, expected_dialog)
}

fn project_bounded(mut value: Value, kind: &str, open_visibility_ignored: bool, action_evidence: bool, snapshot_budget: usize, locator: Option<&Value>, expected_dialog: Option<&str>) -> Result<Projection> {
    let bad = || RelayError::new("invalid_result");
    if value["kind"] != kind {
        return Err(bad());
    }
    let mut projection = Projection {
        batch_len: None,
        replaces_refs: false,
        click_navigation: false,
        evidence_navigation: false,
        batch_outcome_unknown: false,
        status_evidence: None,
        dialog: super::click_dialog::take_receipt(&mut value, kind, expected_dialog)?,
        content: Value::Null,
        page_generation: None,
        refs: Vec::new(),
        opened: None,
        validated_image: None,
        url: None,
    };
    match kind {
        super::files::KIND => {
            // Command-bound validation (including task authorization) runs
            // before this projection. Files never change snapshot ownership.
            projection.content = text_result(value);
        }
        "tab.snapshot" | "tab.find" => {
            projection.replaces_refs = true;
            let evidence = if let Some(query) = locator {
                if kind != "tab.find" { return Err(bad()); }
                Some(super::locator::take_match(query, &mut value)?)
            } else { None };
            let snapshot: Snapshot = parsed(value)?;
            seq(snapshot.page_generation)?;
            seq(snapshot.snapshot_id)?;
            if snapshot.kind != kind
                || snapshot.nodes.len() > 20_000
                || safe_url(&snapshot.url).is_empty()
            {
                return Err(bad());
            }
            let mut out = json!({"kind":kind,"pageGeneration":snapshot.page_generation,"snapshotId":snapshot.snapshot_id,"url":safe_url(&snapshot.url),"nodes":[],"truncated":snapshot.truncated});
            if let Some(evidence) = evidence { out["match"] = evidence; }
            if let Some(coverage) = snapshot.coverage {
                if coverage.status != "partial" || coverage.reason != "embedded_frames" {
                    return Err(RelayError::new("invalid_result"));
                }
                out["coverage"] = json!({"status":"partial","reason":"embedded_frames",
                    "hint":"This read covers the main frame. If the required control is inside an embedded frame, keep this tab open and hand it to the owner."});
            }
            // JSON is nested as a string inside MCP text. Count each escaped
            // item once, reserving the hint/flag and commas, instead of cloning
            // and serializing the growing snapshot twice per node (quadratic).
            let mut escaped_bytes = serde_json::to_vec(&text_result(out.clone()))
                .map_err(|_| bad())?
                .len();
            let mut seen = std::collections::HashSet::new();
            let mut capped = false;
            for node in snapshot.nodes {
                if node.r#ref.is_empty()
                    || node.r#ref.len() > 256
                    || !seen.insert(node.r#ref.clone())
                    || node.role.chars().count() > 256
                    || node.name.chars().count() > 16384
                    || node
                        .value
                        .as_ref()
                        .is_some_and(|v| v.chars().count() > 16384)
                    || node.truncated == Some(false)
                    || node.url.as_ref().is_some_and(|url| url.len() > 8192)
                    || node.level.is_some_and(|level| !(1..=64).contains(&level))
                {
                    return Err(bad());
                }
                let state = [
                    ("checked", node.checked.map(|checked| json!(checked))),
                    ("disabled", node.disabled.map(Value::Bool)),
                    ("editable", node.editable.map(Value::Bool)),
                    ("selected", node.selected.map(Value::Bool)),
                    ("expanded", node.expanded.map(Value::Bool)),
                    ("level", node.level.map(|level| json!(level))),
                ];
                if !action_evidence && state.iter().any(|(_, value)| value.is_some()) {
                    return Err(bad());
                }
                if capped {
                    continue;
                }
                let mut item = json!({"ref":node.r#ref,"role":node.role,"name":node.name});
                for (field, value) in state {
                    if let Some(value) = value {
                        item[field] = value;
                    }
                }
                if let Some(value) = node.value {
                    item["value"] = json!(value);
                }
                if node.truncated == Some(true) {
                    item["truncated"] = json!(true);
                }
                if let Some(url) = node.url.as_deref() {
                    let url = link_url(url);
                    if !url.is_empty() {
                        item["url"] = json!(url);
                    }
                }
                let item_text = serde_json::to_string(&item).map_err(|_| bad())?;
                let added = serde_json::to_vec(&item_text).map_err(|_| bad())?.len() - 2
                    + usize::from(!projection.refs.is_empty());
                if escaped_bytes + added > snapshot_budget {
                    out["truncated"] = json!(true);
                    out["hint"] = json!("This read stops here; the page has more. Use browser_find for specific matches, or scroll down and read again (pages that load as you scroll add rows only then).");
                    if locator.is_some() {
                        out["match"]["matched"] = json!(false);
                        out["match"]["reason"] = json!("limit");
                        out["match"].as_object_mut().unwrap().remove("text");
                    }
                    capped = true;
                    continue;
                }
                escaped_bytes += added;
                out["nodes"].as_array_mut().unwrap().push(item);
                projection.refs.push(node.r#ref);
            }
            projection.page_generation = Some(snapshot.page_generation);
            projection.url = Some(safe_url(&snapshot.url));
            projection.content = text_result(out);
        }
        "tab.act" => {
            // Only omission is backward compatible. In particular, null is
            // not an observation, and a wheel result cannot also be a click.
            let has_navigation = value.get("navigation").is_some();
            if has_navigation && value.get("scroll").is_some() {
                return Err(bad());
            }
            let page: Page = parsed(value)?;
            seq(page.page_generation)?;
            projection.page_generation = Some(page.page_generation);
            let mut out = json!({"kind":page.kind,"pageGeneration":page.page_generation});
            if let Some(evidence) = &page.evidence {
                evidence.validate(action_evidence)?;
                projection.evidence_navigation = evidence.navigated();
                out["evidence"] = json!(evidence);
                projection.status_evidence = evidence::flags(&out["evidence"]).map(|flags| json!({"evidence":flags}));
            }
            if let Some(dialog) = &projection.dialog {
                out["dialog"] = dialog.clone();
            }
            if has_navigation {
                let navigation = page.navigation.as_deref().ok_or_else(bad)?;
                if !matches!(navigation, "started" | "same_document" | "committed") {
                    return Err(bad());
                }
                projection.click_navigation = true;
                out["navigation"] = json!(navigation);
            }
            if let Some(scroll) = page.scroll {
                const LIMIT: i64 = 1 << 53;
                if scroll.dx.unsigned_abs() >= LIMIT as u64 || scroll.dy.unsigned_abs() >= LIMIT as u64 {
                    return Err(bad());
                }
                out["scroll"] = json!({"dx":scroll.dx,"dy":scroll.dy,"atEdge":scroll.at_edge});
            }
            match page.new_tab {
                None => {}
                Some(Value::Bool(true)) => out["newTab"] = json!(true),
                Some(blocked) => {
                    let reason = blocked.as_object().filter(|o| o.len() == 1).and_then(|o| o.get("blocked")).and_then(Value::as_str);
                    let note = reason.and_then(blocked_popup_note).ok_or_else(bad)?;
                    out["newTab"] = json!({"blocked": reason, "note": note});
                }
            }
            projection.content = text_result(out);
        }
        "tab.actBatch" => {
            let batch: Batch = parsed(value)?;
            if !(1..=crate::agent_bus::mcp_browser::MAX_ACTION_BATCH).contains(&batch.steps.len()) {
                return Err(bad());
            }
            let mut failure_code = None;
            let mut skipped = false;
            for step in &batch.steps {
                if let Some(evidence) = step.evidence() {
                    evidence.validate(action_evidence)?;
                    projection.evidence_navigation |= evidence.navigated();
                }
                match step {
                    BatchStep::Done { value, evidence } if failure_code.is_none() && !skipped
                        && value.as_ref().is_none_or(BatchReadback::bounded)
                        && !(value.is_some() && evidence.as_ref().is_some_and(Evidence::redacted)) => {}
                    BatchStep::Failed { code, kind, r#ref, .. } if failure_code.is_none() && !skipped
                        && RelayError::provider(code).code == code
                        && kind.as_deref().is_none_or(identifier)
                        && r#ref.as_deref().is_none_or(identifier) => {
                        failure_code = Some(code.as_str());
                    }
                    BatchStep::NotRun {} if failure_code.is_some() || batch.stop_reason.is_some() => { skipped = true; }
                    _ => return Err(bad()),
                }
            }
            if batch.stop_reason.is_some() && !skipped {
                return Err(bad());
            }
            projection.batch_len = Some(batch.steps.len());
            let mut out = json!({"kind":batch.kind,"steps":batch.steps});
            if let Some(dialog) = &projection.dialog {
                out["steps"][batch.steps.len() - 1]["dialog"] = dialog.clone();
            }
            if let Some(page) = batch.page {
                seq(page.page_generation)?;
                let url = safe_url(&page.url);
                if url.is_empty() {
                    return Err(bad());
                }
                projection.page_generation = Some(page.page_generation);
                projection.url = Some(url.clone());
                out["page"] = json!({"pageGeneration":page.page_generation,"url":url});
            }
            if let Some(code) = failure_code {
                projection.batch_outcome_unknown = code == "outcome_unknown";
                let hint = if code == "outcome_unknown" {
                    "The failed step may also have taken effect. Observe the page before continuing; never replay the batch."
                } else if code == "approval_required" {
                    "The owner was asked to confirm the failed step. After approval, retry that action alone."
                } else {
                    "Completed steps may have changed the page. Continue from the reported step results."
                };
                out["error"] = json!({"code":code,"message":hint});
            }
            if batch.stop_reason.is_some() {
                out["stopReason"] = json!("navigation_started");
                out["note"] = json!("The main frame started navigating. The remaining steps did not run. Read the new page before continuing.");
            }
            // Leave space for MCP escaping, the batch wrapper and a possible
            // request id. Step observations take precedence over a long read.
            let envelope_size = |body: &Value| serde_json::to_vec(&text_result(body.clone()))
                .map_or(usize::MAX, |bytes| bytes.len());
            if envelope_size(&out) > SNAPSHOT_BUDGET - 1024 {
                for step in out["steps"].as_array_mut().unwrap() {
                    if let Some(value) = step.get_mut("evidence") {
                        evidence::omit_values(value);
                    }
                }
            }
            if envelope_size(&out) > SNAPSHOT_BUDGET - 1024 {
                for step in out["steps"].as_array_mut().unwrap() {
                    step.as_object_mut().unwrap().remove("value");
                }
            }
            projection.status_evidence = evidence::step_flags(&out["steps"]).map(|steps| json!({"steps":steps}));
            if let Some(snapshot) = batch.snapshot {
                let room = (SNAPSHOT_BUDGET - 1024).saturating_sub(envelope_size(&out));
                let observed = project_bounded(snapshot, "tab.snapshot", false, action_evidence, room, None, None)?;
                let text = observed.content["content"][0]["text"].as_str().ok_or_else(bad)?;
                out["snapshot"] = serde_json::from_str(text).map_err(|_| bad())?;
                if envelope_size(&out) <= SNAPSHOT_BUDGET {
                    projection.page_generation = observed.page_generation;
                    projection.url = observed.url;
                    projection.refs = observed.refs;
                    projection.replaces_refs = true;
                } else {
                    out.as_object_mut().unwrap().remove("snapshot");
                    out["note"] = json!("The batch snapshot exceeded the result budget. Read the page for fresh references.");
                }
            }
            projection.content = text_result(out);
            if failure_code.is_some() {
                projection.content["isError"] = json!(true);
            }
        }
        "tab.navigate" => {
            let page: Navigation = parsed(value)?;
            seq(page.page_generation)?;
            if safe_url(&page.url).is_empty() {
                return Err(bad());
            }
            projection.page_generation = Some(page.page_generation);
            projection.url = Some(safe_url(&page.url));
            projection.content = text_result(
                json!({"kind":page.kind,"pageGeneration":page.page_generation,"url":safe_url(&page.url)}),
            );
        }
        "tab.screenshot" => {
            let image: Screenshot = parsed(value)?;
            seq(image.page_generation)?;
            let positive = |v: f64| v.is_finite() && v > 0.;
            if image.kind != kind
                || ![
                    image.viewport.width,
                    image.viewport.height,
                    image.capture_rect.width,
                    image.capture_rect.height,
                    image.image_scale.x,
                    image.image_scale.y,
                    image.display_scale,
                ]
                .into_iter()
                .all(positive)
                || image.display_scale > 1.
                || image.capture_rect.x < 0.
                || image.capture_rect.y < 0.
                || !image.capture_rect.x.is_finite()
                || !image.capture_rect.y.is_finite()
                || image.capture_rect.x + image.capture_rect.width > image.viewport.width + 0.01
                || image.capture_rect.y + image.capture_rect.height > image.viewport.height + 0.01
                || (image.capture_rect.width * image.image_scale.x - image.width as f64).abs() > 1.
                || (image.capture_rect.height * image.image_scale.y - image.height as f64).abs()
                    > 1.
            {
                return Err(bad());
            }
            projection.validated_image = Some(super::images::decode(
                &image.data,
                &image.mime_type,
                image.width,
                image.height,
            )?);
            projection.page_generation = Some(image.page_generation);
            projection.content =
                json!({"content":[{"type":"image","mimeType":image.mime_type,"data":image.data}]});
        }
        "tabs.open" | "tabs.claim" => {
            let open: Open = parsed(value)?;
            seq(open.tab.page_generation)?;
            if open.kind != kind
                || !identifier(&open.tab.guest_id)
                || !display_text(&open.tab.title, 200)
                || safe_url(&open.tab.url).is_empty()
                || open.tab.tab_ref.as_ref().is_some_and(|v| !identifier(v))
                || open.load_state.as_deref().is_some_and(|state| !matches!(state, "loading" | "loaded"))
                || matches!(&open.tab.identity, Some(TabIdentity::Owner { name }) if !display_text(name, 40))
                || kind == "tabs.claim" && (open.load_state.is_some()
                    || !matches!(&open.tab.identity, Some(TabIdentity::Owner { .. })))
            {
                return Err(bad());
            }
            projection.page_generation = Some(open.tab.page_generation);
            let mut body = json!({"kind":kind,"tab":{"guestId":open.tab.guest_id,"url":safe_url(&open.tab.url),"title":open.tab.title,"pageGeneration":open.tab.page_generation}});
            if let Some(identity) = &open.tab.identity {
                body["tab"]["identity"] = json!(identity);
            }
            if let Some(state) = &open.load_state {
                body["loadState"] = json!(state);
                if state == "loading" {
                    body["note"] = json!("The page is still loading. Read it, or wait for load with act, before acting on it.");
                }
            }
            if kind == "tabs.open" && open_visibility_ignored {
                body["visibilityApplied"] = json!(false);
                let notice = "This desktop opened the tab using its usual placement because it does not support the requested visibility.";
                body["note"] = json!(match body["note"].as_str() {
                    Some(loading) => format!("{notice} {loading}"),
                    None => notice.to_owned(),
                });
            }
            projection.content = text_result(body);
            projection.opened = Some(open.tab);
        }
        "identities.list" => {
            let mut listing: Identities = parsed(value)?;
            let mut ids = std::collections::HashSet::new();
            if listing.identities.len() > 66 || listing.identities.iter().any(|item| {
                !identifier(&item.id) || !ids.insert(item.id.as_str()) || !display_text(&item.name, 40)
                    || match item.kind.as_str() {
                        "own" => item.id != "own" || item.confirm_sends,
                        "once" => item.id != "once" || item.confirm_sends || item.signed_in_sites.is_some(),
                        "owner" => matches!(item.id.as_str(), "own" | "once"),
                        _ => true,
                    }
                    || item.signed_in_sites.as_ref().is_some_and(|sites| sites.len() > 50 || sites.iter().any(|site| {
                        let domain = site.strip_prefix('.').unwrap_or(site);
                        site.len() > 253 || domain.is_empty()
                            || !domain.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
                    }))
            }) {
                return Err(bad());
            }
            let sites: Vec<_> = listing.identities.iter_mut().map(|item| item.signed_in_sites.take()).collect();
            let empty = text_result(json!({"kind":listing.kind,"identities":listing.identities}));
            let mut remaining = crate::agent_bus::mcp_browser::MAX_TEXT_BYTES
                .saturating_sub(serde_json::to_vec(&empty).map_err(|_| bad())?.len());
            for (item, domains) in listing.identities.iter_mut().zip(sites) {
                let Some(domains) = domains else { continue };
                // Account conservatively for the field and nested JSON quoting.
                // Keep every identity even when optional cookie domains do not fit.
                let Some(budget) = remaining.checked_sub(32) else { continue };
                remaining = budget;
                let mut kept = Vec::new();
                for domain in domains {
                    let Some(budget) = remaining.checked_sub(domain.len() + 5) else { break };
                    remaining = budget;
                    kept.push(domain);
                }
                item.signed_in_sites = Some(kept);
            }
            projection.content = text_result(json!({"kind":listing.kind,"identities":listing.identities}));
        }
        _ => return Err(RelayError::new("unsupported_operation")),
    }
    if serde_json::to_vec(&projection.content)
        .map_err(|_| bad())?
        .len()
        > MAX_MESSAGE_BYTES
    {
        return Err(bad());
    }
    Ok(projection)
}

/// The desktop's fixed reasons for a page popup it blocked after the agent's
/// click, each with what the agent can do next. Unknown reasons are invalid.
fn blocked_popup_note(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "late_page_popup" => "The page tried to open a tab after your click's input window (from script, typically after asking its server); the desktop blocks those like a popup blocker and shows the owner a popup-blocked notice. Nothing opened. Read this tab: if the target is a link, open it with browser_navigate; otherwise ask the owner to click it.",
        "rate_limited" => "The page tried to open more than one tab per second; the desktop blocked this one. Nothing opened.",
        "address_not_allowed" => "The page tried to open a tab at an address the desktop does not allow pages to open. Nothing opened.",
        "form_post" => "The page tried to send a form into a new tab; the desktop blocks that. Nothing opened; ask the owner to do this step.",
        "invalid_url" => "The page tried to open a tab with an invalid address. Nothing opened.",
        "unavailable" => "The page tried to open a tab, but the desktop could not open one right now. Nothing opened.",
        _ => return None,
    })
}
#[cfg(test)]
mod tests {
    #[test]
    fn batch_readback_and_observation_are_projected_with_fresh_refs() {
        let input = json!({"kind":"tab.actBatch","steps":[{"status":"done","value":"2"},
            {"status":"done","value":true},{"status":"failed","code":"stale_ref","kind":"fill","ref":"r3"}],
            "snapshot":{"kind":"tab.snapshot","pageGeneration":1,"snapshotId":2,"url":"https://example.test/?token=private",
              "nodes":[{"ref":"fresh","role":"textbox","name":"Name"}],"truncated":false}});
        let result = project(input.clone(), "tab.actBatch").unwrap();
        let body: Value = serde_json::from_str(result.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["steps"], input["steps"]);
        assert_eq!(body["snapshot"]["url"], "https://example.test/");
        assert!(result.replaces_refs);
        assert_eq!(result.refs, ["fresh"]);
    }
    #[test]
    fn batch_projects_navigation_stop_without_fabricating_a_failed_step() {
        let mut input = json!({"kind":"tab.actBatch","stopReason":"navigation_started",
            "steps":[{"status":"done"},{"status":"not_run"},{"status":"not_run"}]});
        let projected = project(input.clone(), "tab.actBatch").unwrap();
        let body: Value = serde_json::from_str(projected.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["steps"], input["steps"]);
        assert_eq!(body["stopReason"], "navigation_started");
        input["steps"][2] = json!({"status":"done"});
        assert!(project(input, "tab.actBatch").is_err());
    }
    #[test]
    fn batch_projection_preserves_partial_progress_and_flags_unknown_step() {
        let input = json!({"kind":"tab.actBatch","steps":[{"status":"done"},
            {"status":"failed","code":"outcome_unknown"},{"status":"not_run"}],
            "page":{"pageGeneration":2,"url":"https://example.test/form?token=private"}});
        let projected = project(input.clone(), "tab.actBatch").unwrap();
        assert_eq!(projected.batch_len, Some(3));
        assert_eq!(projected.content["isError"], true);
        let body: Value = serde_json::from_str(projected.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["steps"], input["steps"]);
        assert_eq!(body["error"]["code"], "outcome_unknown");
        assert!(!body.to_string().contains("token=private"));
        let mut bad = input;
        bad["steps"][2] = json!({"status":"done"});
        assert!(project(bad, "tab.actBatch").is_err());
    }
    use super::*;

    #[test]
    fn browser_identity_inventory_keeps_all_identity_ids_under_the_mcp_budget() {
        let sites: Vec<_> = (0..50).map(|index| format!("{index:02}.{}.fixture.test", "e".repeat(230))).collect();
        let mut entries = vec![
            json!({"id":"own","kind":"own","name":"own","confirmSends":false}),
            json!({"id":"once","kind":"once","name":"once","confirmSends":false}),
        ];
        entries.extend((0..64).map(|index| json!({"id":format!("id-{index}"),"kind":"owner",
            "name":format!("Private identity {index}"),"confirmSends":true,"signedInSites":sites})));
        let projected = project(json!({"kind":"identities.list","identities":entries}), "identities.list").unwrap();
        let valid = crate::agent_bus::mcp_browser::validate_result(projected.content).unwrap();
        let body: Value = serde_json::from_str(valid["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["identities"].as_array().unwrap().len(), 66);
        assert_eq!(body["identities"][65]["id"], "id-63");
    }
    #[test]
    fn browser_identity_inventory_rejects_duplicate_ids() {
        let identity = json!({"id":"shared","kind":"owner","name":"Shared","confirmSends":true});
        let listing = json!({"kind":"identities.list","identities":[identity, identity]});
        assert!(project(listing, "identities.list").is_err());
    }

    #[test]
    fn embedded_frame_coverage_explains_the_handoff_and_rejects_unknown_reasons() {
        let snapshot = |reason: &str| json!({"kind":"tab.snapshot","pageGeneration":1,"snapshotId":1,
            "url":"https://example.com/","nodes":[],"truncated":false,
            "coverage":{"status":"partial","reason":reason}});
        let out = project(snapshot("embedded_frames"), "tab.snapshot").unwrap();
        let body: Value = serde_json::from_str(out.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["coverage"]["status"], "partial");
        assert_eq!(body["coverage"]["reason"], "embedded_frames");
        assert!(body["coverage"]["hint"].as_str().unwrap().contains("keep this tab open"));
        assert!(project(snapshot("arbitrary detail"), "tab.snapshot").is_err());
    }

    /// browser-page-links-v1: links / images carry a redacted url; a click that
    /// opened a tab says so; reads and navigations report the page for the lease view.
    #[test]
    fn browser_page_links_new_tab_and_current_url() {
        let nodes = json!([{"ref":"a","role":"link","name":"订单详情","url":"https://trade.example.com/detail?id=5&token=secret"},
            {"ref":"b","role":"image","name":"","url":"https://img.example.com/sku-red.jpg"},
            {"ref":"c","role":"image","name":"","url":"javascript:alert(1)"}]);
        let out = project(json!({"kind":"tab.snapshot","pageGeneration":3,"snapshotId":1,"url":"https://trade.example.com/list","nodes":nodes,"truncated":false}), "tab.snapshot").unwrap();
        let text: Value = serde_json::from_str(out.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text["nodes"][0]["url"], "https://trade.example.com/detail?id=5");
        assert!(!text.to_string().contains("secret"));
        assert_eq!(text["nodes"][1]["url"], "https://img.example.com/sku-red.jpg");
        assert!(text["nodes"][2].get("url").is_none());
        assert_eq!(out.url.as_deref(), Some("https://trade.example.com/list"));
        let long = json!([{"ref":"a","role":"link","name":"x","url":format!("https://e.com/{}", "a".repeat(8200))}]);
        assert!(project(json!({"kind":"tab.snapshot","pageGeneration":3,"snapshotId":1,"url":"https://e.com/","nodes":long,"truncated":false}), "tab.snapshot").is_err());
        let act = project(json!({"kind":"tab.act","pageGeneration":3,"newTab":true}), "tab.act").unwrap();
        assert!(act.content.to_string().contains("newTab"));
        assert!(project(json!({"kind":"tab.act","pageGeneration":3,"newTab":false}), "tab.act").is_err());
        // A popup main blocked: the fixed reason and what to do next, never page data.
        let blocked = project(json!({"kind":"tab.act","pageGeneration":3,"newTab":{"blocked":"late_page_popup"}}), "tab.act").unwrap();
        let text = blocked.content.to_string();
        assert!(text.contains("late_page_popup") && text.contains("browser_navigate"), "{text}");
        for bad in [json!({"blocked":"<b>"}), json!({"blocked":"late_page_popup","url":"https://x/"}), json!({}), json!("late_page_popup")] {
            assert!(project(json!({"kind":"tab.act","pageGeneration":3,"newTab":bad}), "tab.act").is_err(), "{bad}");
        }
        let nav = project(json!({"kind":"tab.navigate","pageGeneration":4,"url":"https://trade.example.com/x"}), "tab.navigate").unwrap();
        assert_eq!(nav.url.as_deref(), Some("https://trade.example.com/x"));
    }
    #[test]
    fn browser_snapshot_budget_accounts_for_mcp_escaping_and_only_returns_actual_refs() {
        let nodes: Vec<_> = (0..100)
            .map(|i| json!({"ref":format!("r{i}"),"role":"text","name":"\\\"".repeat(1500)}))
            .collect();
        let out=project(json!({"kind":"tab.snapshot","pageGeneration":1,"snapshotId":1,"url":"http://localhost/?token=secret","nodes":nodes,"truncated":false}),"tab.snapshot").unwrap();
        assert!(serde_json::to_vec(&out.content).unwrap().len() <= 65536);
        let snapshot: Value =
            serde_json::from_str(out.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(snapshot["truncated"], true);
        assert_eq!(snapshot["nodes"].as_array().unwrap().len(), out.refs.len());
        assert_eq!(snapshot["url"], "http://localhost/");
    }
    #[test]
    fn browser_open_load_state_is_optional_strict_and_reaches_the_model() {
        let tab = json!({"guestId":"g1","url":"https://example.com/?token=secret","title":"Example","pageGeneration":1});
        let old = project(json!({"kind":"tabs.open","tab":tab}), "tabs.open").unwrap();
        let text: Value = serde_json::from_str(old.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert!(text.get("loadState").is_none(), "a desktop without stages: unchanged");
        assert!(text.get("visibilityApplied").is_none());
        let fallback = project_with_visibility(json!({"kind":"tabs.open","tab":tab,"loadState":"loading"}), "tabs.open", true).unwrap();
        let fallback: Value = serde_json::from_str(fallback.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(fallback["visibilityApplied"], false);
        assert!(fallback["note"].as_str().unwrap().contains("requested visibility"));
        assert!(fallback["note"].as_str().unwrap().contains("still loading"));
        let staged = project(json!({"kind":"tabs.open","tab":tab,"loadState":"loading"}), "tabs.open").unwrap();
        let text: Value = serde_json::from_str(staged.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text["loadState"], "loading");
        assert!(text["note"].as_str().unwrap().contains("still loading"));
        assert_eq!(text["tab"]["url"], "https://example.com/");
        assert!(staged.opened.is_some());
        assert!(project(json!({"kind":"tabs.open","tab":tab,"loadState":"loaded"}), "tabs.open").is_ok());
        for bad in [json!("complete"), json!(1)] {
            assert!(project(json!({"kind":"tabs.open","tab":tab,"loadState":bad}), "tabs.open").is_err(), "{bad}");
        }
    }
    #[test]
    fn browser_results_reject_extra_authority_or_wrong_kind() {
        assert!(project(
            json!({"kind":"tab.act","pageGeneration":1,"leaseId":"x"}),
            "tab.act"
        )
        .is_err());
        assert!(project(json!({"kind":"tab.act","pageGeneration":1}), "tab.navigate").is_err());
        assert!(project(json!({"kind":"tab.act","pageGeneration":0}), "tab.act").is_err());
    }
    #[test]
    fn browser_act_scroll_outcome_is_strict_and_reaches_the_model() {
        let out = project(
            json!({"kind":"tab.act","pageGeneration":3,"scroll":{"dx":0,"dy":812,"atEdge":true}}),
            "tab.act",
        )
        .unwrap();
        let text: Value =
            serde_json::from_str(out.content["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(
            text,
            json!({"kind":"tab.act","pageGeneration":3,"scroll":{"dx":0,"dy":812,"atEdge":true}})
        );
        assert_eq!(out.page_generation, Some(3));
        for bad in [
            json!({"dx":0,"dy":1.5,"atEdge":true}),
            json!({"dx":0,"dy":1,"atEdge":true,"x":1}),
            json!({"dx":0,"dy":1}),
            json!({"dx":0,"dy":9007199254740993i64,"atEdge":false}),
        ] {
            assert!(project(
                json!({"kind":"tab.act","pageGeneration":1,"scroll":bad}),
                "tab.act"
            )
            .is_err());
        }
    }
    #[test]
    fn browser_snapshot_incremental_budget_matches_nested_json_escaping() {
        for name in ["ordinary", "\n\t\\\"", "中文🙂", "\\\"\n🙂"] {
            let nodes: Vec<_> = (0..20_000)
                .map(|i| json!({"ref":format!("r{i}"),"role":"text","name":name}))
                .collect();
            let out = project(json!({"kind":"tab.snapshot","pageGeneration":1,"snapshotId":1,"url":"http://localhost/","nodes":nodes,"truncated":false}),"tab.snapshot").unwrap();
            assert!(serde_json::to_vec(&out.content).unwrap().len() <= 65536);
            let body: Value =
                serde_json::from_str(out.content["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(body["nodes"].as_array().unwrap().len(), out.refs.len());
            assert_eq!(body["truncated"], true);
            assert!(out.refs.len() > 100);
        }
    }
}
