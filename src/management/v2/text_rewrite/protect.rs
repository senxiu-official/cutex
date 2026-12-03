use std::{
    collections::{HashMap, HashSet, VecDeque},
    ops::Range,
};

use unicode_segmentation::UnicodeSegmentation;

pub(super) struct Draft<'a> {
    pub masked: String,
    pub protect_chinese: bool,
    prefix: String,
    fragments: Vec<&'a str>,
    supplements: Vec<Option<String>>,
    protection: HashSet<String>,
    owner_references: HashSet<String>,
    spans: Vec<(Range<usize>, usize)>,
}

impl<'a> Draft<'a> {
    pub fn new(text: &'a str) -> Self {
        Self::with_protection(text, false, HashSet::new())
    }

    pub fn correcting(text: &'a str) -> Self {
        Self::with_protection(text, true, HashSet::new())
    }

    pub fn with_protection(
        text: &'a str,
        protect_chinese: bool,
        protection: HashSet<String>,
    ) -> Self {
        let prefix = format!("CUTEX_KEEP_{}_", uuid::Uuid::new_v4().simple());
        let ranges = protected_ranges(text, &protection, protect_chinese, None);
        let mut draft = Self {
            masked: String::new(),
            protect_chinese,
            prefix,
            fragments: Vec::new(),
            supplements: Vec::new(),
            protection,
            owner_references: HashSet::new(),
            spans: Vec::new(),
        };
        let mut cursor = 0;
        for range in ranges {
            draft.masked.push_str(&text[cursor..range.start]);
            let fragment = &text[range.clone()];
            let marker = draft.marker(draft.fragments.len());
            let start = draft.masked.len();
            draft.masked.push_str(&marker);
            draft.fragments.push(fragment);
            draft.protection.insert(fragment.into());
            draft.spans.push((start..draft.masked.len(), range.end));
            cursor = range.end;
        }
        draft.masked.push_str(&text[cursor..]);
        draft
    }

    fn marker(&self, id: usize) -> String {
        format!("{}{id}__", self.prefix)
    }

    fn supplement(&mut self, fragment: &str, restorable: bool) -> String {
        let id = self.fragments.len() + self.supplements.len();
        self.supplements
            .push(restorable.then(|| fragment.to_owned()));
        self.protection.insert(fragment.into());
        self.marker(id)
    }

    pub fn protection(&self) -> &HashSet<String> {
        &self.protection
    }

    pub fn owner_references(&self) -> &HashSet<String> {
        &self.owner_references
    }

    pub fn mask_supplement(
        &mut self,
        text: &str,
        owner_answer: bool,
        protect_chinese: bool,
    ) -> String {
        let mut masked = String::new();
        let mut cursor = 0;
        for range in protected_ranges(text, &self.protection, protect_chinese, None) {
            masked.push_str(&text[cursor..range.start]);
            let fragment = &text[range.clone()];
            if owner_answer {
                self.owner_references.insert(fragment.into());
            }
            masked.push_str(&self.supplement(fragment, owner_answer));
            cursor = range.end;
        }
        masked.push_str(&text[cursor..]);
        masked
    }

    pub fn word_boundaries(&self) -> HashSet<usize> {
        let mut start = 0;
        let end_of_draft = self.masked.len();
        self.spans
            .iter()
            .map(|(span, _)| (span.start, span.end))
            .chain(std::iter::once((end_of_draft, end_of_draft)))
            .flat_map(|(end, next)| {
                let segment = std::mem::replace(&mut start, next);
                self.masked[segment..end]
                    .split_word_bound_indices()
                    .map(move |(offset, _)| segment + offset)
                    .chain(std::iter::once(end))
            })
            .collect()
    }

    pub fn mask_previous(
        &mut self,
        text: &str,
        protect_chinese: bool,
        carried: &HashSet<String>,
    ) -> (String, Vec<String>) {
        let mut original_ids: HashMap<String, VecDeque<usize>> = HashMap::new();
        for (index, &fragment) in self.fragments.iter().enumerate() {
            original_ids
                .entry(fragment.into())
                .or_default()
                .push_back(index);
        }
        let mut anchors: HashSet<_> = original_ids.keys().cloned().collect();
        if !protect_chinese {
            anchors.extend(carried.iter().cloned());
        }
        let mut masked = String::new();
        let mut retained = Vec::new();
        let mut cursor = 0;
        for range in protected_ranges(text, &self.protection, protect_chinese, Some(&anchors)) {
            let fragment = &text[range.clone()];
            masked.push_str(&text[cursor..range.start]);
            let marker =
                if let Some(id) = original_ids.get_mut(fragment).and_then(VecDeque::pop_front) {
                    self.marker(id)
                } else {
                    let restorable = !protect_chinese && carried.contains(fragment);
                    let marker = self.supplement(fragment, restorable);
                    if restorable {
                        retained.push(marker.clone());
                    }
                    marker
                };
            masked.push_str(&marker);
            cursor = range.end;
        }
        masked.push_str(&text[cursor..]);
        (masked, retained)
    }

    pub fn contains_marker(&self, text: &str) -> bool {
        text.contains(&self.prefix)
    }

    /// Translate a matched masked span only when it does not touch a marker.
    pub fn original_span(&self, range: Range<usize>) -> Option<Range<usize>> {
        let (mut source_end, mut masked_end) = (0, 0);
        for (masked, source) in &self.spans {
            if masked.start >= range.end {
                break;
            }
            if masked.end > range.start {
                return None;
            }
            (source_end, masked_end) = (*source, masked.end);
        }
        Some((source_end + range.start - masked_end)..(source_end + range.end - masked_end))
    }

    pub fn restore(&self, text: &str) -> Option<String> {
        let mut value = String::new();
        let mut rest = text;
        let mut original = 0;
        let mut used_supplements = HashSet::new();
        while let Some((left, right)) = rest.split_once(&self.prefix) {
            let (number, tail) = right.split_once("__")?;
            let id = number.parse::<usize>().ok()?;
            if number != id.to_string() {
                return None;
            }
            let literal = if id < self.fragments.len() {
                if id != original {
                    return None;
                }
                original += 1;
                self.fragments[id]
            } else {
                let id = id - self.fragments.len();
                if !used_supplements.insert(id) {
                    return None;
                }
                self.supplements.get(id)?.as_deref()?
            };
            rest = tail;
            value.push_str(left);
            value.push_str(literal);
        }
        if original != self.fragments.len() {
            return None;
        }
        value.push_str(rest);
        Some(value)
    }
}

fn protected_ranges(
    text: &str,
    literals: &HashSet<String>,
    protect_chinese: bool,
    anchors: Option<&HashSet<String>>,
) -> Vec<Range<usize>> {
    let known = known_spans(text, literals.iter().map(String::as_str));
    let mut detected = Vec::new();
    let mut detect = |input: &str| {
        let mut offset = 0;
        scan(input, protect_chinese, |fragment, protected| {
            let end = offset + fragment.len();
            if protected {
                detected.push(offset..end);
            }
            offset = end;
        });
    };
    // The raw view retains complete tokens, including extensions of known URLs.
    detect(text);
    if known.is_empty() {
        return detected;
    }
    // Hide known literals without changing byte positions before interpreting
    // model-added delimiters around them.
    let mut view = text.as_bytes().to_vec();
    for range in &known {
        view[range.clone()].fill(b'x');
    }
    detect(std::str::from_utf8(&view).unwrap());
    detected.extend(known);
    detected.sort_unstable_by_key(|range| range.start);
    let merged = merge_overlaps(detected);
    let Some(anchors) = anchors else {
        return merged;
    };
    // Preserve restorable spans even when context-only text overlaps them.
    // The rest of each detected range stays masked independently.
    let anchors = known_spans(text, anchors.iter().map(String::as_str));
    let mut extra = merged.into_iter().peekable();
    let mut spans = Vec::new();
    let mut cursor = 0;
    for range in anchors
        .into_iter()
        .chain(std::iter::once(text.len()..text.len()))
    {
        while let Some(candidate) = extra
            .peek()
            .filter(|candidate| candidate.start < range.start)
        {
            let start = candidate.start.max(cursor);
            let end = candidate.end.min(range.start);
            if start < end {
                spans.push(start..end);
                cursor = end;
            }
            if candidate.end > range.start {
                break;
            }
            extra.next();
        }
        if !range.is_empty() {
            spans.push(range.clone());
        }
        cursor = range.end;
    }
    spans
}

fn known_spans<'a>(text: &str, literals: impl Iterator<Item = &'a str>) -> Vec<Range<usize>> {
    let mut ends = vec![0; text.len()];
    for literal in literals {
        let step = literal.chars().next().unwrap().len_utf8();
        let mut cursor = 0;
        while let Some(relative) = text[cursor..].find(literal) {
            let start = cursor + relative;
            ends[start] = ends[start].max(start + literal.len());
            // A later instance can share the last delimiter of this one.
            cursor = start + step;
        }
    }
    merge_overlaps(
        ends.into_iter()
            .enumerate()
            .filter(|&(_, end)| end != 0)
            .map(|(start, end)| start..end),
    )
}

fn merge_overlaps(ordered: impl IntoIterator<Item = Range<usize>>) -> Vec<Range<usize>> {
    let mut spans: Vec<Range<usize>> = Vec::new();
    for range in ordered {
        if let Some(last) = spans.last_mut().filter(|last| last.end > range.start) {
            last.end = last.end.max(range.end);
        } else {
            spans.push(range);
        }
    }
    spans
}

fn scan<'a>(mut rest: &'a str, protect_chinese: bool, mut write: impl FnMut(&'a str, bool)) {
    while !rest.is_empty() {
        let mut length = protected_len(rest);
        if length == 0 && protect_chinese {
            length = rest
                .chars()
                .take_while(|&c| chinese(c))
                .map(char::len_utf8)
                .sum();
        }
        let protected = length > 0;
        if !protected {
            let run = rest
                .as_bytes()
                .iter()
                .take_while(|c| c.is_ascii_alphanumeric())
                .count();
            length = run.max(rest.chars().next().unwrap().len_utf8());
        }
        write(&rest[..length], protected);
        rest = &rest[length..];
    }
}

/// Han text, its common punctuation and phonetic characters are protected.
pub(super) fn chinese(c: char) -> bool {
    matches!(c,
        '\u{3000}'..='\u{303f}' | '\u{3100}'..='\u{312f}' | '\u{31a0}'..='\u{31bf}' |
        '\u{3400}'..='\u{4dbf}' | '\u{4e00}'..='\u{9fff}' | '\u{f900}'..='\u{faff}' |
        '\u{20000}'..='\u{2fa1f}' | '\u{30000}'..='\u{323af}' |
        '，' | '；' | '：' | '！' | '？' | '（' | '）')
}

const URL_SCHEMES: &[&str] = &["https://", "http://", "file://", "mailto:", "cutex:"];

fn starts_url(text: &str) -> bool {
    URL_SCHEMES.iter().any(|scheme| text.starts_with(scheme))
}

fn url_len(text: &str, single_quoted: bool) -> usize {
    let end = text
        .find(|c: char| c.is_whitespace() || matches!(c, '<' | '>' | '"' | '`'))
        .unwrap_or(text.len());
    let token = &text[..end];
    let mut balance = [0i32; 3];
    for byte in token.bytes() {
        match byte {
            b'(' => balance[0] += 1,
            b')' => balance[0] -= 1,
            b'[' => balance[1] += 1,
            b']' => balance[1] -= 1,
            b'{' => balance[2] += 1,
            b'}' => balance[2] -= 1,
            _ => {}
        }
    }
    let mut end = end;
    for c in token.chars().rev() {
        match c {
            ')' if balance[0] < 0 => balance[0] += 1,
            ']' if balance[1] < 0 => balance[1] += 1,
            '}' if balance[2] < 0 => balance[2] += 1,
            '\'' if single_quoted => {}
            '.' | ',' | ';' | ':' | '!' | '?' | '。' | '，' | '；' | '：' | '！' | '？' => {}
            _ => break,
        }
        end -= c.len_utf8();
    }
    end
}

fn protected_len(text: &str) -> usize {
    if text.starts_with('`') || text.starts_with("~~~") {
        let delimiter = if text.starts_with('~') { '~' } else { '`' };
        let width = text.bytes().take_while(|c| *c == delimiter as u8).count();
        let mut offset = width;
        while let Some(next) = text[offset..].find(delimiter) {
            offset += next;
            let n = text[offset..]
                .bytes()
                .take_while(|c| *c == delimiter as u8)
                .count();
            offset += n;
            if n == width || (width >= 3 && n >= width) {
                return offset;
            }
        }
        return text.len();
    }
    if text.starts_with("<@") {
        return text.find('>').map_or(0, |end| end + 1);
    }
    if text.starts_with("@[") {
        return text.find(']').map_or(0, |end| end + 1);
    }
    if let Some(link) = markdown_link_len(text) {
        return link;
    }
    if let Some(url) = text.strip_prefix('\'').filter(|url| starts_url(url)) {
        let len = url_len(url, true);
        return 1 + len + usize::from(url[len..].starts_with('\''));
    }
    if starts_url(text) {
        return url_len(text, false);
    }
    if let Some(quote) = text.chars().next().filter(|c| matches!(c, '\'' | '"')) {
        let closing = text[1..].match_indices(quote).find(|(end, _)| {
            quote == '"'
                || text[end + 2..].chars().next().is_none_or(|c| {
                    c.is_whitespace()
                        || matches!(c, ')' | ']' | '}' | '.' | ',' | ';' | '。' | '，' | '；')
                })
        });
        if let Some((end, _)) = closing {
            let reference = &text[1..end + 1];
            if reference.contains('/') || reference.contains('\\') {
                return end + 2;
            }
        }
    }
    let first = text.as_bytes()[0];
    if !text.starts_with(|c: char| c.is_alphanumeric())
        && !matches!(first, b'@' | b'/' | b'~' | b'.' | b'\\')
    {
        return 0;
    }
    let end = text
        .find(|c: char| {
            c.is_whitespace()
                || matches!(
                    c,
                    '<' | '>' | '"' | '\'' | '`' | '(' | ')' | '[' | ']' | '。' | '，' | '；'
                )
        })
        .unwrap_or(text.len());
    let token = &text[..end];
    if let Some(offset) = URL_SCHEMES
        .iter()
        .filter_map(|scheme| token.find(scheme))
        .min()
    {
        return offset + url_len(&text[offset..], false);
    }
    let path = token.starts_with('/')
        || token.starts_with("~/")
        || token.starts_with("./")
        || token.starts_with("../")
        || token.starts_with("\\\\")
        || token.contains('/')
        || token.contains('\\');
    let mention = token
        .strip_prefix('@')
        .is_some_and(|value| value.starts_with(|c: char| c.is_alphanumeric() || c == '_'));
    if path || mention {
        end
    } else {
        0
    }
}

fn markdown_link_len(text: &str) -> Option<usize> {
    let label = text.strip_prefix('[')?;
    let mut escaped = false;
    for (i, c) in label.char_indices() {
        match c {
            '\n' | '\r' => return None,
            ']' if !escaped => {
                let destination = label[i + 1..].strip_prefix('(')?;
                let mut depth = 1;
                for (j, c) in destination.char_indices() {
                    match c {
                        '(' => depth += 1,
                        ')' => {
                            depth -= 1;
                            if depth == 0 {
                                return Some(i + j + 4);
                            }
                        }
                        '\n' | '\r' => return None,
                        _ => {}
                    }
                }
                return None;
            }
            '\\' if !escaped => {
                escaped = true;
                continue;
            }
            _ => {}
        }
        escaped = false;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_code_links_paths_and_mentions_exactly() {
        let original = "用 `let x = 1;` 查看 D:\\repo\\x.rs 和 src/y.rs，链接 https://example.test/p 提醒 <@id>。\n~~~rs\nlet x = 2;\n~~~";
        let d = Draft::new(original);
        assert_eq!(d.fragments.len(), 6);
        assert!(d.masked.contains("用"));
        assert!(!d.masked.contains("example.test"));
        assert_eq!(d.restore(&d.masked).as_deref(), Some(original));
    }

    #[test]
    fn rejects_missing_duplicate_or_reordered_markers() {
        let d = Draft::new("use `x` and @agent");
        assert!(d.restore("missing").is_none());
        assert!(d
            .restore(&format!("{}1__{}0__", d.prefix, d.prefix))
            .is_none());
        assert!(d
            .restore(&format!("{} {}0__", d.masked, d.prefix))
            .is_none());
    }

    #[test]
    fn preserves_composer_mentions_by_their_complete_wire_form() {
        let mention = "[@A\\] B@host](cutex:agent/cutex.ag-example@host)";
        let input = format!("Ask {mention} and read [one](https://example.test/Page_(part)).");
        let draft = Draft::new(&input);
        assert_eq!(draft.fragments.len(), 2);
        assert_eq!(draft.fragments[0], mention);
        assert_eq!(
            draft.restore(&draft.masked).as_deref(),
            Some(input.as_str())
        );
    }

    #[test]
    fn previous_mask_preserves_original_identity_across_changed_code_delimiters() {
        let literal = "`PRIVATE_CODE`";
        let mut draft = Draft::new("Use `PRIVATE_CODE` then open src/private/old.rs");
        let code_id = format!("{}0__", draft.prefix);
        let path_id = format!("{}1__", draft.prefix);
        let wrapper = [
            format!("`keep {code_id} here`"),
            format!("``{code_id}``suffix"),
            format!("```text\nkeep {code_id} NEW_FENCED_PRIVATE\n```"),
        ];
        for phrase in wrapper {
            let first_answer = format!("Use {phrase} then open {path_id}");
            let previous_text = draft.restore(&first_answer).unwrap();
            assert!(previous_text.contains(literal));
            let previous_masked = draft
                .mask_previous(&previous_text, false, &HashSet::new())
                .0;
            assert!(!previous_masked.contains("PRIVATE_CODE"), "{phrase}");
            assert!(!previous_masked.contains("src/private/old.rs"));
            assert!(!previous_masked.contains("NEW_FENCED_PRIVATE"));
            assert_eq!(previous_masked.matches(&code_id).count(), 1);
            assert_eq!(previous_masked.matches(&path_id).count(), 1);
            assert_eq!(
                draft
                    .restore(&draft.masked)
                    .unwrap()
                    .matches(literal)
                    .count(),
                1
            );
        }
    }

    #[test]
    fn previous_mask_covers_overlapping_literals_and_duplicate_occurrences() {
        let mut draft = Draft::new("`inside` then `inside`");
        let overlap = draft
            .mask_previous("`inside`inside`", false, &HashSet::new())
            .0;
        assert_eq!(overlap, format!("{}2__", draft.prefix));

        let mut draft = Draft::new("`inside` then `inside`");
        let repeated = draft
            .mask_previous("`inside` `inside` `inside`", false, &HashSet::new())
            .0;
        let expected = (0..3)
            .map(|id| format!("{}{id}__", draft.prefix))
            .collect::<Vec<_>>();
        assert_eq!(repeated, expected.join(" "));
        assert!(draft.restore(&repeated).is_none());
    }

    #[test]
    fn previous_mask_covers_url_extensions_without_changing_the_original_marker() {
        let url = "https://example.test/report";
        let original = format!("Open {url} now");
        for extension in ["?token=TEST_ONLY", "/TEST_ONLY", "#TEST_ONLY"] {
            let previous = format!("Open {url}{extension} now");
            let mut draft = Draft::new(&original);
            let masked = draft.mask_previous(&previous, false, &HashSet::new()).0;
            assert_eq!(masked, format!("Open {0}0__{0}1__ now", draft.prefix));
            assert!(draft.restore(&masked).is_none());
            assert_eq!(
                draft.restore(&draft.masked).as_deref(),
                Some(original.as_str())
            );
        }
    }

    #[test]
    fn overlapping_context_does_not_hide_an_owner_reference_from_restoration() {
        let owner_ref = "`PRIVATE_OLD_CODE`";
        let mut draft = Draft::with_protection(
            "Draft",
            false,
            [owner_ref.into(), "here`".into()].into_iter().collect(),
        );
        let (masked, retained) = draft.mask_previous(
            "Please add it here`PRIVATE_OLD_CODE`",
            false,
            &[owner_ref.to_owned()].into_iter().collect(),
        );
        assert!(!masked.contains("PRIVATE_OLD_CODE"));
        assert_eq!(retained.len(), 1);
        assert_eq!(draft.restore(&retained[0]).as_deref(), Some(owner_ref));
    }
}
