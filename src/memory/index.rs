use std::collections::{BTreeMap, BTreeSet};

use chrono::{NaiveDate, Utc};
use serde::Deserialize;

use super::*;
use crate::config::atomic::{
    copy_private_file_atomic, write_private_bytes_atomic, write_private_pretty_json_atomic,
};

const HEADER: &str = "_index-header.md";
const HEADER_LINES: usize = 5;
const HEADER_BYTES: usize = 4096;
const VOCABULARY: &str = "_areas.json";
const VOCABULARY_BYTES: usize = 32 * 1024;
const ORDER: &str = ".memory-index-v2.json";
pub(super) fn topic_date(dir: &Path, name: &str) -> anyhow::Result<Option<String>> {
    let Some(file) = open_regular(&dir.join(ORDER))? else { return Ok(None) };
    let order: BTreeMap<String, NaiveDate> = serde_json::from_reader(io::BufReader::new(file))?;
    Ok(order.get(name).map(ToString::to_string))
}

pub(super) fn set_topic_date(dir: &Path, name: &str, date: &str) -> anyhow::Result<()> {
    let path = dir.join(ORDER);
    let mut order: BTreeMap<String, NaiveDate> = match open_regular(&path)? {
        Some(file) => serde_json::from_reader(io::BufReader::new(file))?,
        None => BTreeMap::new(),
    };
    order.insert(name.to_owned(), date.parse()?);
    write_private_pretty_json_atomic(&path, &order, "project memory creation dates")
}
pub(super) const BACKUP: &str = ".memory-index-v2-original.md";
pub(crate) fn is_index_companion(name: &str) -> bool {
    matches!(name, HEADER | VOCABULARY | ORDER)
}

const SUGGESTED_DESCRIPTION_CHARS: usize = 120;
const SUGGESTED_BODY_BYTES: usize = 4096;
const SUGGESTED_INDEX_LINES: usize = 150;
const SUGGESTED_INDEX_BYTES: usize = 18 * 1024;

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct MemoryProblem {
    code: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    actual: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<u64>,
}

impl MemoryProblem {
    fn new(code: &'static str) -> Self {
        Self {
            code,
            value: None,
            actual: None,
            limit: None,
        }
    }

    fn value(code: &'static str, value: String) -> Self {
        Self {
            value: Some(value),
            ..Self::new(code)
        }
    }

    fn size(code: &'static str, actual: u64, limit: usize) -> Self {
        Self {
            actual: Some(actual),
            limit: Some(limit as u64),
            ..Self::new(code)
        }
    }
}

#[derive(Default)]
pub struct MemoryIndexView {
    pub index: Option<MemoryDocument>,
    pub entries: Vec<MemoryEntry>,
    pub area_vocabulary: Vec<String>,
    pub area_labels: BTreeMap<String, String>,
    pub index_problems: Vec<MemoryProblem>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Area {
    Slug(String),
    Labeled { slug: String, label: String },
}

#[derive(Default)]
struct AreaVocabulary {
    slugs: Vec<String>,
    labels: BTreeMap<String, String>,
}

impl AreaVocabulary {
    fn parse(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > VOCABULARY_BYTES {
            return None;
        }
        let mut vocabulary = Self::default();
        for area in serde_json::from_slice::<Vec<Area>>(bytes).ok()? {
            let (slug, label) = match area {
                Area::Slug(slug) => (slug, None),
                Area::Labeled { slug, label } => (slug, Some(label)),
            };
            if !is_kebab_slug(&slug) || vocabulary.slugs.contains(&slug) {
                return None;
            }
            if let Some(label) = label {
                if label.trim().is_empty()
                    || label.chars().count() > 64
                    || label.chars().any(char::is_control)
                {
                    return None;
                }
                vocabulary.labels.insert(slug.clone(), label);
            }
            vocabulary.slugs.push(slug);
        }
        Some(vocabulary)
    }
}

/// Open only regular project-local files. Private state and configuration
/// must never follow a symlink outside the memory directory.
fn open_regular(path: &Path) -> anyhow::Result<Option<fs::File>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => anyhow::ensure!(
            metadata.is_file(),
            "{} is not a regular file",
            path.display()
        ),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    match open_without_following_links(path) {
        Ok(file) => {
            anyhow::ensure!(
                is_regular(&file.metadata()?),
                "{} is not a regular file",
                path.display()
            );
            Ok(Some(file))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn read_config(path: &Path, limit: usize) -> anyhow::Result<Option<Vec<u8>>> {
    let Some(file) = open_regular(path)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}

impl MemoryStore {
    pub fn index_view(&self) -> Result<MemoryIndexView, MemoryError> {
        self.index_view_with_diagnostics(true)
    }

    pub(super) fn index_view_with_diagnostics(
        &self,
        diagnose: bool,
    ) -> Result<MemoryIndexView, MemoryError> {
        if history::rewind::blocked(self.dir()) {
            let mut view=MemoryIndexView::default();
            view.index_problems.push(MemoryProblem::new("memory_rewind_busy"));
            return Ok(view);
        }
        let result = match fs::metadata(self.dir()) {
            Ok(_) => self
                .write_lock()
                .map_err(MemoryError::from)
                .and_then(|_guard| self.reconcile_index_locked(diagnose).map(|(view, _)| view)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(MemoryIndexView::default());
            }
            Err(error) => Err(anyhow::Error::from(error).into()),
        };
        match result {
            Ok(view) => Ok(view),
            Err(error) => {
                let mut view = MemoryIndexView::default();
                report_reconcile_failure(&mut view, &error);
                if history::History::stale_index(self){return Ok(view);}
                view.index = self.read_existing_index().unwrap_or_else(|error| {
                    eprintln!("memory index fallback could not be read: {error}");
                    None
                });
                Ok(view)
            }
        }
    }

    fn read_existing_index(&self) -> Result<Option<MemoryDocument>, MemoryError> {
        let file = MemoryFileName::Index;
        Ok(self
            .read_raw(&file)?
            .filter(|(bytes, _)| bytes.len() <= MAX_MEMORY_INDEX_BYTES)
            .map(|(bytes, metadata)| Self::document(&file, bytes, &metadata)))
    }

    pub(super) fn reconcile_index_locked(
        &self,
        diagnose: bool,
    ) -> Result<(MemoryIndexView, bool), MemoryError> {
        let mut view = MemoryIndexView::default();
        let mut vocabulary = None;
        let mut header = String::new();
        if let Some(bytes) = read_config(&self.dir().join(VOCABULARY), VOCABULARY_BYTES)? {
            vocabulary = AreaVocabulary::parse(&bytes);
            if vocabulary.is_none() {
                view.index_problems
                    .push(MemoryProblem::new("invalid_area_vocabulary"));
            }
        }
        if let Some(bytes) = read_config(&self.dir().join(HEADER), HEADER_BYTES)? {
            let text = String::from_utf8_lossy(&bytes);
            let lines = text.lines().count();
            if bytes.len() > HEADER_BYTES || lines > HEADER_LINES {
                let (actual, limit) = if bytes.len() > HEADER_BYTES {
                    (bytes.len(), HEADER_BYTES)
                } else {
                    (lines, HEADER_LINES)
                };
                view.index_problems.push(MemoryProblem::size(
                    "index_header_too_long",
                    actual as u64,
                    limit,
                ));
            }
            for line in text
                .trim_start_matches('\u{feff}')
                .lines()
                .take(HEADER_LINES)
            {
                if header.len() + line.len() + 1 > HEADER_BYTES {
                    break;
                }
                header.push_str(line);
                header.push('\n');
            }
        }

        let index_path = self.path(&MemoryFileName::Index);
        let state_path = self.dir().join(ORDER);
        let order = match open_regular(&state_path)? {
            None => None,
            Some(file) => {
                match serde_json::from_reader::<_, BTreeMap<String, NaiveDate>>(io::BufReader::new(
                    file,
                )) {
                    Ok(order) => Some(order),
                    Err(error) if error.is_io() => {
                        return Err(anyhow::Error::new(error)
                            .context("read project memory creation dates")
                            .into())
                    }
                    Err(_) => {
                        eprintln!("invalid project memory creation dates; rebuilding from the topic files");
                        view.index_problems
                            .push(MemoryProblem::new("invalid_creation_dates"));
                        None
                    }
                }
            }
        };

        let today = Utc::now().date_naive();
        let mut next_order = BTreeMap::new();
        for item in fs::read_dir(self.dir()).context("list project memory directory")? {
            let item = item.context("read project memory directory entry")?;
            let Some(name) = item.file_name().into_string().ok() else {
                continue;
            };
            let Ok(file @ MemoryFileName::Entry(_)) = MemoryFileName::parse(&name) else {
                continue;
            };
            let Some((bytes, metadata)) = self.read_raw(&file)? else {
                continue;
            };
            let size = metadata.len().max(bytes.len() as u64);
            let exceeds_file_limit = bytes.len() > MAX_MEMORY_FILE_BYTES;
            let content = String::from_utf8_lossy(&bytes);
            let frontmatter = parse_frontmatter(&content);
            let created = order
                .as_ref()
                .and_then(|order| order.get(&name))
                .copied()
                .unwrap_or(today);
            let problems = entry_problems(
                &name,
                &content,
                size,
                frontmatter.as_ref(),
                vocabulary.as_ref(),
                today,
                diagnose,
            );
            let fm = frontmatter.unwrap_or_default();
            let revision = if exceeds_file_limit && diagnose {
                let Some(revision) = self.entry_revision(&file)? else {
                    continue;
                };
                revision
            } else {
                content_revision(&bytes)
            };
            next_order.insert(name.clone(), created);
            view.entries.push(MemoryEntry {
                file: name,
                name: fm.name,
                description: fm.description,
                memory_type: fm.memory_type,
                bytes: size,
                updated_at: modified_rfc3339(&metadata),
                revision,
                areas: fm.areas,
                review: fm.review,
                created_at: created.to_string(),
                problems,
            });
        }

        let old = read_config(&index_path, MAX_MEMORY_INDEX_BYTES)?;
        let (index, index_problems) = render_index(header, &view.entries);
        view.index_problems.extend(index_problems);
        let updated = match persist_index(
            self.dir(),
            &index_path,
            &state_path,
            &index,
            old.as_deref(),
            order.as_ref(),
            &next_order,
        ) {
            Ok(updated) => updated,
            Err(error) => {
                report_reconcile_failure(&mut view, &error);
                false
            }
        };
        view.index = self.read_existing_index()?;
        if !is_current(&view) && history::History::stale_index(self){
            view.index=None;
        }
        if let Err(error) = history::History::reconcile(self, &view.entries,is_current(&view)) {
            eprintln!("project memory history unavailable: {error}");
            view.index_problems.push(MemoryProblem::new("history_unavailable"));
        }
        view.entries
            .sort_by(|left, right| left.file.cmp(&right.file));
        if let Some(vocabulary) = vocabulary {
            view.area_vocabulary = vocabulary.slugs;
            view.area_labels = vocabulary.labels;
        }
        Ok((view, updated))
    }
}
pub(super) fn is_current(view: &MemoryIndexView) -> bool {
    !view.index_problems.iter().any(|p| matches!(p.code, "index_reconcile_failed" | "history_unavailable" | "index_disk_limit"))
}

fn report_reconcile_failure(view: &mut MemoryIndexView, error: &impl std::fmt::Display) {
    eprintln!("memory index refresh failed: {error}");
    view.index_problems
        .push(MemoryProblem::new("index_reconcile_failed"));
}

fn persist_index(
    dir: &Path,
    index_path: &Path,
    state_path: &Path,
    index: &str,
    old: Option<&[u8]>,
    order: Option<&BTreeMap<String, NaiveDate>>,
    next_order: &BTreeMap<String, NaiveDate>,
) -> anyhow::Result<bool> {
    if index.is_empty() && old.is_none() && next_order.is_empty() {
        return Ok(false);
    }
    // The old index must be backed up before publishing either generated file.
    if order.is_none() && old.is_some() {
        let backup_path = dir.join(BACKUP);
        if open_regular(&backup_path)?.is_none() {
            if let Some(mut old) = open_regular(index_path)? {
                copy_private_file_atomic(&backup_path, &mut old)?;
            }
        }
    }
    if order != Some(next_order) {
        write_private_pretty_json_atomic(state_path, next_order, "project memory creation dates")?;
    }
    let updated = old.map_or(!index.is_empty(), |old| old != index.as_bytes());
    if updated {
        write_private_bytes_atomic(index_path, index.as_bytes())?;
    }
    Ok(updated)
}

fn entry_problems(
    file: &str,
    content: &str,
    bytes: u64,
    frontmatter: Option<&MemoryFrontmatter>,
    vocabulary: Option<&AreaVocabulary>,
    today: NaiveDate,
    diagnose: bool,
) -> Vec<MemoryProblem> {
    let mut problems = Vec::new();
    if !diagnose {
        return problems;
    }
    let body = body_after_frontmatter(content).unwrap_or(content);
    let body_bytes = bytes.saturating_sub((content.len() - body.len()) as u64);
    if body_bytes > SUGGESTED_BODY_BYTES as u64 {
        problems.push(MemoryProblem::size(
            "body_too_large",
            body_bytes,
            SUGGESTED_BODY_BYTES,
        ));
    }
    for path in missing_local_paths(body) {
        problems.push(MemoryProblem::value("missing_local_path", path));
    }
    let fm = frontmatter.cloned().unwrap_or_default();
    if !fm.name.as_deref().is_some_and(is_kebab_slug)
        || !fm
            .memory_type
            .as_deref()
            .is_some_and(|kind| MEMORY_TYPES.contains(&kind))
    {
        problems.push(MemoryProblem::new("invalid_frontmatter"));
    }
    if fm
        .name
        .as_deref()
        .is_some_and(|name| Some(name) != file.strip_suffix(".md"))
    {
        problems.push(MemoryProblem::new("name_mismatch"));
    }
    match fm
        .description
        .as_deref()
        .filter(|description| !description.trim().is_empty())
    {
        None => problems.push(MemoryProblem::new("missing_description")),
        Some(description) if description.chars().count() > SUGGESTED_DESCRIPTION_CHARS => {
            problems.push(MemoryProblem::size(
                "description_too_long",
                description.chars().count() as u64,
                SUGGESTED_DESCRIPTION_CHARS,
            ));
        }
        _ => {}
    }
    if fm.invalid_areas {
        problems.push(MemoryProblem::new("invalid_areas"));
    }
    if let Some(vocabulary) = vocabulary {
        for area in &fm.areas {
            if !vocabulary.slugs.contains(area) {
                problems.push(MemoryProblem::value("unknown_area", area.clone()));
            }
        }
    }
    if fm.invalid_review {
        problems.push(MemoryProblem::new("invalid_review"));
    }
    if let Some(review) = fm.review.as_deref() {
        if review <= today.to_string().as_str() {
            problems.push(MemoryProblem::value("review_due", review.into()));
        }
    }
    problems
}

fn body_after_frontmatter(content: &str) -> Option<&str> {
    let content = content.trim_start_matches('\u{feff}');
    let mut lines = content.split_inclusive('\n');
    let opening = lines.next()?;
    if opening.trim_end() != "---" {
        return None;
    }
    let mut offset = opening.len();
    for line in lines {
        offset += line.len();
        if matches!(line.trim_end(), "---" | "...") {
            return Some(&content[offset..]);
        }
    }
    None
}

fn local_path(value: &str) -> Option<&Path> {
    let value = value.trim().trim_start_matches('<').trim_end_matches('>');
    let value = value
        .rsplit_once(':')
        .filter(|(_, line)| !line.is_empty() && line.bytes().all(|byte| byte.is_ascii_digit()))
        .map_or(value, |(path, _)| path);
    let path = Path::new(value);

    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        if !matches!(path.components().next(), Some(Component::Prefix(prefix)) if matches!(prefix.kind(), Prefix::Disk(_)))
        {
            return None;
        }
        // Refuse device names and NTFS streams. Only ordinary drive paths.
        if value.get(2..)?.contains(':') {
            return None;
        }
    }
    if !path.is_absolute() || value.starts_with("//") || value.len() > 1024 {
        return None;
    }
    Some(path)
}

/// Explicitly delimited Markdown references on this host only. A path
/// that the service cannot inspect is distinct from a missing path.
fn missing_local_paths(body: &str) -> Vec<String> {
    const MAX_PATH_CHECKS: usize = 16;
    let mut checked = BTreeSet::new();
    let mut missing = Vec::new();
    for line in body.lines() {
        let code_spans = line.split('\u{60}').skip(1).step_by(2);
        let destinations = line
            .split("](")
            .skip(1)
            .filter_map(|rest| rest.split_once(')').map(|(path, _)| path));
        for path in code_spans.chain(destinations).filter_map(local_path) {
            if checked.insert(path) {
                if matches!(path.try_exists(), Ok(false)) {
                    missing.push(path.display().to_string());
                }
                if checked.len() == MAX_PATH_CHECKS {
                    return missing;
                }
            }
        }
    }
    missing
}

fn sort_group(entry: &MemoryEntry) -> u8 {
    match (entry.areas.is_empty(), entry.memory_type.as_deref()) {
        (true, Some("user")) => 0,
        (true, Some("feedback")) => 1,
        _ => 2,
    }
}

fn index_row(entry: &MemoryEntry) -> String {
    let title = entry
        .name
        .as_deref()
        .filter(|name| is_kebab_slug(name))
        .unwrap_or(&entry.file);
    let mut line = format!("- [{title}]({})", entry.file);
    let description = entry
        .description
        .as_deref()
        .filter(|description| !description.trim().is_empty());
    line.push_str(" — ");
    if let Some(description) = description {
        for character in description.chars().take(MAX_MEMORY_DESCRIPTION_CHARS) {
            if matches!(
                character,
                '\\' | '\u{60}' | '*' | '_' | '[' | ']' | '<' | '>' | '|'
            ) {
                line.push('\\');
            }
            line.push(if character.is_control() {
                ' '
            } else {
                character
            });
        }
    } else {
        line.push_str("[missing description]");
    }
    if !entry.name.as_deref().is_some_and(is_kebab_slug)
        || !entry
            .memory_type
            .as_deref()
            .is_some_and(|kind| MEMORY_TYPES.contains(&kind))
    {
        line.push_str(" [invalid frontmatter]");
    }
    for area in &entry.areas {
        line.push_str(" #");
        line.push_str(area);
    }
    line.push('\n');
    line
}

fn render_index(mut index: String, entries: &[MemoryEntry]) -> (String, Vec<MemoryProblem>) {
    let mut ordered: Vec<_> = entries.iter().collect();
    ordered.sort_by(|a, b| {
        sort_group(a)
            .cmp(&sort_group(b))
            .then_with(|| b.created_at.cmp(&a.created_at))
            .then_with(|| a.file.cmp(&b.file))
    });

    const OVERFLOW_NOTE: &str =
        "\n[This index reached its disk limit. Use the project memory list for all entries.]\n";
    let lines = index.lines().count() + ordered.len();
    let mut bytes = index.len();
    let mut rows = Vec::new();
    for entry in ordered {
        let row = index_row(entry);
        bytes += row.len();
        if bytes <= MAX_MEMORY_INDEX_BYTES {
            rows.push(index.len());
            index.push_str(&row);
        }
    }
    let mut problems = Vec::new();
    if bytes > MAX_MEMORY_INDEX_BYTES {
        while index.len() + OVERFLOW_NOTE.len() > MAX_MEMORY_INDEX_BYTES {
            index.truncate(rows.pop().expect("the header fits within the disk limit"));
        }
        index.push_str(OVERFLOW_NOTE);
        problems.push(MemoryProblem::size(
            "index_disk_limit",
            bytes as u64,
            MAX_MEMORY_INDEX_BYTES,
        ));
    }
    if lines > SUGGESTED_INDEX_LINES {
        problems.push(MemoryProblem::size(
            "index_lines_near_limit",
            lines as u64,
            SUGGESTED_INDEX_LINES,
        ));
    }
    if bytes > SUGGESTED_INDEX_BYTES {
        problems.push(MemoryProblem::size(
            "index_bytes_near_limit",
            bytes as u64,
            SUGGESTED_INDEX_BYTES,
        ));
    }
    (index, problems)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(name: &str, kind: &str, description: &str, metadata: &str, body: &str) -> String {
        format!(
            "---\nname: {name}\ndescription: {description}\nmetadata:\n  type: {kind}\n{metadata}---\n{body}"
        )
    }

    #[test]
    fn generated_index_migrates_and_keeps_body_only_edits_byte_stable() {
        let store = super::super::tests::temp_store();
        store.ensure_dir().unwrap();
        let dir = store.dir();
        let original = b"Old manual heading\r\n- [Old title](report.md)\r\n";
        fs::write(dir.join(MEMORY_INDEX_FILE), original).unwrap();
        fs::write(dir.join(HEADER), "Private header\r\n").unwrap();
        fs::write(
            dir.join(VOCABULARY),
            r#"["testing",{"slug":"browser","label":"Browser"}]"#,
        )
        .unwrap();
        fs::write(
            dir.join("report.md"),
            topic(
                "report",
                "reference",
                "Report",
                "  areas: [browser, testing]\n  review: 2000-01-01\n  source: retained\n",
                "before",
            ),
        )
        .unwrap();
        fs::write(
            dir.join("z-rule.md"),
            topic("z-rule", "user", "Owner", "", ""),
        )
        .unwrap();
        fs::write(dir.join("broken.md"), "Missing header").unwrap();
        let first = store.index_view().unwrap();
        let index = first.index.unwrap();
        assert_eq!(fs::read(dir.join(BACKUP)).unwrap(), original);
        assert!(index
            .content
            .starts_with("Private header\n- [z-rule](z-rule.md)"));
        assert!(index
            .content
            .contains("[broken.md](broken.md) — [missing description] [invalid frontmatter]"));
        assert!(index.content.contains("Report #browser #testing"));
        assert_eq!(first.area_vocabulary, ["testing", "browser"]);
        assert_eq!(first.area_labels["browser"], "Browser");
        assert!(first.entries[0]
            .problems
            .iter()
            .any(|p| p.code == "missing_description"));
        assert!(first.entries[1]
            .problems
            .iter()
            .any(|p| p.code == "review_due"));

        let file = MemoryFileName::parse("report.md").unwrap();
        let report = store.read(&file).unwrap();
        let write = store
            .write(
                &file,
                &report.content.replace("before", "after"),
                &ExpectedRevision::Exact(report.revision),
                false,
            )
            .unwrap();
        assert!(!write.index_updated);
        assert!(write.document.content.contains("  source: retained"));
        fs::write(
            dir.join(MEMORY_INDEX_FILE),
            "an old agent edited the generated index",
        )
        .unwrap();
        assert_eq!(
            store.read_index().unwrap().unwrap().revision,
            index.revision
        );
        assert_eq!(fs::read(dir.join(BACKUP)).unwrap(), original);
        fs::remove_dir_all(dir.parent().unwrap()).unwrap();
    }

    #[test]
    fn index_order_uses_creation_dates_and_full_ties_are_stable() {
        let store = super::super::tests::temp_store();
        store.ensure_dir().unwrap();
        let dir = store.dir();
        fs::write(dir.join(ORDER), r#"{"a-old.md":"2026-01-01","z-new.md":"2026-01-03","b-new.md":"2026-01-03","r-rule.md":"2025-12-31"}"#).unwrap();
        for name in ["a-old", "r-rule", "z-new", "b-new"] {
            let kind = if name == "r-rule" {
                "feedback"
            } else {
                "reference"
            };
            fs::write(
                dir.join(format!("{name}.md")),
                topic(name, kind, "Summary", "", ""),
            )
            .unwrap();
        }
        let first = store.index_view().unwrap();
        let index = first.index.unwrap();
        assert_eq!(
            index
                .content
                .lines()
                .map(|line| line.split(']').next().unwrap())
                .collect::<Vec<_>>(),
            ["- [r-rule", "- [b-new", "- [z-new", "- [a-old"]
        );
        assert_eq!(first.entries[0].created_at, "2026-01-01");
        fs::write(
            dir.join("a-old.md"),
            topic("a-old", "reference", "Summary", "", "Revision"),
        )
        .unwrap();
        assert_eq!(
            store.read_index().unwrap().unwrap().revision,
            index.revision
        );
        fs::remove_dir_all(dir.parent().unwrap()).unwrap();
    }

    #[test]
    fn direct_write_reports_topic_issues_without_hiding_the_topic() {
        let store = super::super::tests::temp_store();
        store.ensure_dir().unwrap();
        let dir = store.dir();
        fs::write(dir.join(VOCABULARY), r#"["testing"]"#).unwrap();
        let absent = dir.join("missing.txt");
        let body = format!("[missing](<{}:12>)\n{}", absent.display(), "x".repeat(4200));
        let metadata =
            "  areas:\n    - testing\n    - unknown\n    - invalid#slug\n  review: 2027-02-30\n";
        fs::write(
            dir.join("actual.md"),
            topic("different", "project", &"简".repeat(121), metadata, &body),
        )
        .unwrap();
        let view = store.index_view().unwrap();
        let [entry] = view.entries.as_slice() else {
            panic!("expected single entry")
        };
        assert_eq!(entry.areas, ["testing", "unknown"]);
        assert_eq!(entry.review, None);
        for code in [
            "missing_local_path",
            "body_too_large",
            "description_too_long",
            "name_mismatch",
            "unknown_area",
            "invalid_areas",
            "invalid_review",
        ] {
            assert!(
                entry.problems.iter().any(|problem| problem.code == code),
                "missing {code}: {:?}",
                entry.problems
            );
        }
        assert!(view.index.unwrap().content.contains("(actual.md)"));
        fs::remove_dir_all(dir.parent().unwrap()).unwrap();
    }
    #[test]
    fn disk_and_injection_budgets_keep_whole_rows() {
        let day = "2026-01-01";
        let entries: Vec<_> = (0..400)
            .map(|index| {
                let name = format!("topic-{index:03}");
                MemoryEntry {
                    file: format!("{name}.md"),
                    name: Some(name),
                    description: Some("例".repeat(MAX_MEMORY_DESCRIPTION_CHARS)),
                    memory_type: Some("reference".into()),
                    bytes: 1024,
                    updated_at: None,
                    revision: String::new(),
                    areas: vec![],
                    review: None,
                    created_at: day.into(),
                    problems: vec![],
                }
            })
            .collect();
        let (index, problems) = render_index("Private heading\n".into(), &entries);
        assert!(index.len() <= MAX_MEMORY_INDEX_BYTES);
        assert!(index.contains("This index reached its disk limit"));
        assert!(index
            .lines()
            .filter(|line| line.starts_with("- "))
            .all(|line| line.ends_with('例')));
        for code in [
            "index_disk_limit",
            "index_lines_near_limit",
            "index_bytes_near_limit",
        ] {
            assert!(problems.iter().any(|problem| problem.code == code));
        }
        let (injected, truncated) = crate::memory::truncate_memory_index(&index);
        assert!(truncated);
        assert!(injected.len() <= crate::memory::MEMORY_INDEX_MAX_BYTES);
        assert!(injected
            .lines()
            .filter(|line| line.starts_with("- "))
            .all(|line| line.ends_with('例')));
    }
}
