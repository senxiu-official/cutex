//! Static guards that force stores onto the manifest and stop whole-state
//! access from growing (design 058 §2 "新存储的强制入口").
//!
//! These scans are tripwires, not proof of safety: the counters in
//! `store::metrics` and the scale gates prove the work per operation.
//!
//! 1. Every non-test file using a persistent-write primitive is the owner of
//!    a manifest store, or is listed in `NON_STORE_WRITERS` with a reason.
//! 2. `rusqlite` is used only by manifest owners, `src/store/**` and listed files.
//! 3. Whole-state access sites are counted per (file, pattern). A count above
//!    `ratchet_allowlist::ALLOWED` fails (a new site); a count below fails too
//!    until the allowlist is lowered, so the list only shrinks. Owner files of
//!    an `Access::Keyed` store may only keep entries whose note says why:
//!    `allow:` (tripwire false positive, or a migration/repair/export/owner
//!    trigger), `caller:` (a call into another store's whole-state API, retired
//!    with that store) or `debt:<slice>` (a known full read, owned by a slice).
//!
//! Regenerate the counts with
//! `CUTEX_STORE_RATCHET_PRINT=1 cargo test --lib store::ratchet -- --nocapture`
//! and review every changed line.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use super::manifest::{self, Access, MANIFEST};

#[path = "ratchet_allowlist.rs"]
mod ratchet_allowlist;
use ratchet_allowlist::{ALLOWED, NON_STORE_WRITERS, SQL_USERS};

const WRITE_PRIMITIVES: &[&str] = &[
    "Connection::open",
    "json_atomic(",
    "bytes_atomic(",
    ".append(true)",
    "hot_store::commit(",
    "hot_store::load_or_migrate(",
];

/// (name, needle, only in manifest owner files)
const WHOLE_STATE: &[(&str, &[&str], bool)] = &[
    ("control_draft", &[".with_control_authority(", ".with_routing_authority("], false),
    ("with_state", &["fn with_state", ".with_state(", ".with_owner_pause("], false),
    ("load_all", &["load_all(", "read_all_at(", "load_store(", "load_cutex_session_store"], false),
    ("verified_rows", &["verified_rows("], false),
    ("owned_snapshot", &["fn snapshot(&self)"], true),
    (
        "full_file_parse",
        &[
            "from_slice(&std::fs::read(",
            "from_slice(&fs::read(",
            "from_str(&std::fs::read_to_string(",
            "from_str(&fs::read_to_string(",
        ],
        true,
    ),
];

const KEYED_NOTE_PREFIXES: &[&str] = &["allow:", "caller:", "debt:"];

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn is_test_file(relative: &str) -> bool {
    relative.ends_with("tests.rs")
        || relative.ends_with("_test.rs")
        || relative.contains("/tests/")
        || relative.contains("_tests/")
        || relative.contains("/test_support")
        || relative.starts_with("src/store/")
}

/// Drop only inline `#[cfg(test)]` modules. Preserve source spelling (including
/// multiline SQL) outside the module. Keep scanning compound cfg expressions,
/// standalone helpers, imports and out-of-line module declarations as before.
fn production_source(text: &str) -> String {
    use syn::visit::Visit;

    #[derive(Default)]
    struct TestModules(Vec<std::ops::Range<usize>>);

    impl<'ast> Visit<'ast> for TestModules {
        fn visit_item_mod(&mut self, module: &'ast syn::ItemMod) {
            let Some((braces, _)) = &module.content else { return };
            if module.attrs.iter().any(|attr| {
                attr.path().is_ident("cfg")
                    && attr.parse_args::<syn::Ident>().is_ok_and(|name| name == "test")
            }) {
                let start = module.attrs[0].pound_token.span.byte_range().start;
                self.0.push(start..braces.span.close().byte_range().end);
            } else {
                syn::visit::visit_item_mod(self, module);
            }
        }
    }

    if !(text.contains("cfg") && text.contains("test") && text.contains("mod")) {
        return text.to_owned();
    }
    let mut modules = TestModules::default();
    // parse_file strips the BOM. Do it here so the offsets still refer to text.
    let text = text.trim_start_matches('\u{feff}');
    let file = syn::parse_file(text).expect("cannot determine production module boundaries");
    modules.visit_file(&file);
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for range in modules.0 {
        out.push_str(&text[cursor..range.start]);
        out.push('\n');
        cursor = range.end;
    }
    out.push_str(&text[cursor..]);
    out
}

fn rust_files(root: &Path, dir: &Path, out: &mut Vec<(String, String)>) {
    // The scan walks disk, including optional code absent from this build's manifest.
    #[cfg(not(feature = "external-subagents"))]
    if dir == root.join("src/external_subagents") {
        return;
    }
    let mut entries: Vec<_> = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path()).collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            rust_files(root, &path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            if is_test_file(&relative) {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            let production = production_source(&text);
            out.push((relative, production));
        }
    }
}

fn sources() -> &'static [(String, String)] {
    // All three guards should inspect the same snapshot and parse each file once.
    static SOURCES: std::sync::OnceLock<Vec<(String, String)>> = std::sync::OnceLock::new();
    SOURCES.get_or_init(|| {
        let root = repo_root();
        let mut out = Vec::new();
        rust_files(&root, &root.join("src"), &mut out);
        out
    })
}

fn owners() -> BTreeSet<&'static str> {
    MANIFEST.iter().flat_map(|spec| spec.owner.iter().copied()).collect()
}

fn count(text: &str, needles: &[&str]) -> usize {
    text.lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .map(|line| needles.iter().map(|needle| line.matches(needle).count()).sum::<usize>())
        .sum()
}

// A nullable parameter can disable the entire filter. A tautology or
// SQLite's negative LIMIT also gives no row bound, even with an OFFSET.
fn has_bound(sql: &str, next: &str) -> bool {
    let clause = if let Some((before, limit)) = sql.split_once("LIMIT ") {
        let limit = limit.trim_start_matches([' ', '\t', '(']);
        if !limit.is_empty() && !limit.starts_with('-') {
            return true;
        }
        // A DELETE's outer WHERE cannot constrain an inner retention scan.
        before.rsplit_once("SELECT ").map_or(before, |(_, select)| select)
    } else {
        sql
    };
    let Some((_, predicate)) = clause.split_once("WHERE") else { return false };
    let predicate = predicate.trim_start_matches([' ', '\t', '(']);
    let predicate = if predicate.is_empty() {
        next.trim_start_matches([' ', '\t', '('])
    } else {
        predicate
    };
    let mut words = predicate.split_ascii_whitespace();
    let Some(first) = words.next() else { return false };
    if first.starts_with(['?', ':', '$', '@'])
        && words.next().is_some_and(|word| word.eq_ignore_ascii_case("IS"))
        && words.next().is_some_and(|word| word.eq_ignore_ascii_case("NULL"))
    {
        return false;
    }
    let literal = first.trim_end_matches(|c: char| !c.is_ascii_alphanumeric());
    !(literal == "1" || literal.starts_with("1=") || literal.eq_ignore_ascii_case("TRUE"))
}

// Keep this conservative. Only join an immediately following WHERE/LIMIT to a
// simple, still-open FROM clause. Never borrow a predicate from a second query.
fn continues_select(line: &str, next: &str) -> bool {
    let Some((prefix, source)) = line.split_once(" FROM ") else { return false };
    let ident = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_');
    let mut words = source.split_ascii_whitespace();
    if !words.next().is_some_and(ident) || prefix.matches("SELECT ").count() != 1 {
        return false;
    }
    if let Some(word) = words.next() {
        if word != "INDEXED" || words.next() != Some("BY") || !words.next().is_some_and(ident) || words.next().is_some() {
            return false;
        }
    }
    let next = next.trim_start().to_ascii_uppercase();
    (next.starts_with("WHERE ") || next.starts_with("LIMIT ")) && has_bound(&next, "")
}

// A membership list supplied by a bound JSON parameter, optionally with a
// constant blob sentinel. A table join, a column or an outer SELECT still counts.
fn parameter_membership(line: &str) -> bool {
    let Some((prefix, rest)) = line.split_once("IN (SELECT VALUE FROM JSON_EACH(?") else { return false };
    let Some((number, tail)) = rest.split_once(')') else { return false };
    // Do not exempt a FROM/JOIN line just because its outer SELECT was
    // on the preceding line. Only admit the observed simple operands.
    if !prefix.is_empty() {
        let Some(operand) = prefix.strip_prefix("AND ").or_else(|| prefix.strip_prefix("OR ")) else {
            return false;
        };
        let Some(operand) = operand.strip_suffix(' ') else { return false };
        if operand != "JSON_EXTRACT(ANCHOR,'$.TURNID')"
            && !operand.split('.').all(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
        {
            return false;
        }
    }
    !number.is_empty()
        && number.bytes().all(|c| c.is_ascii_digit())
        && (tail == " UNION ALL SELECT X'00')" || (!tail.is_empty() && tail.bytes().all(|c| c == b')')))
}

fn unbounded_selects(text: &str) -> usize {
    let mut lines = text.lines().peekable();
    let mut found = 0;
    while let Some(line) = lines.next() {
        if line.trim_start().starts_with("//") {
            continue;
        }
        let upper = line.to_ascii_uppercase();
        if upper.contains("SELECT ")
            && upper.contains(" FROM ")
            && !has_bound(&upper, lines.peek().copied().unwrap_or_default())
            && !["COUNT(", "EXISTS", "SQLITE_", "MAX(", "MIN(", "PRAGMA"]
                .iter()
                .any(|bounded| upper.contains(bounded))
            && !parameter_membership(upper.trim())
            && !continues_select(&upper, lines.peek().copied().unwrap_or_default())
        {
            found += 1;
        }
    }
    found
}

#[test]
fn select_guard_distinguishes_continuations_and_parameter_lists_from_table_scans() {
    assert_eq!(unbounded_selects("SELECT a FROM t INDEXED BY idx\n where k=?1"), 0);
    assert_eq!(unbounded_selects("SELECT a FROM t\n LIMIT ?2"), 0);
    assert_eq!(unbounded_selects("IN (SELECT value FROM json_each(?2) UNION ALL SELECT X'00')"), 0);
    assert_eq!(unbounded_selects("AND id IN (SELECT value FROM json_each(?3))"), 0);
    for scan in [
        "SELECT a FROM t;\nWHERE x=1",
        "SELECT a FROM t\"\nWHERE x=1",
        "SELECT a FROM t\nSELECT a FROM b WHERE k=?1",
        "SELECT a FROM t UNION SELECT b FROM u\nWHERE k=?1",
        "SELECT a FROM t AS u\nWHERE u.k=?1",
        "SELECT a FROM t\nORDER BY a LIMIT 20",
        "SELECT a FROM t\nJOIN u USING(k)",
        "IN (SELECT id FROM big_table)",
        "SELECT a FROM t, json_each(t.body)",
        "IN (SELECT value FROM json_each(t.body))",
        "IN (SELECT value FROM json_each(?1) JOIN t)",
        "SELECT a FROM t JOIN b ON a IN (SELECT value FROM json_each(?1))",
    ] {
        assert_eq!(unbounded_selects(scan), 1, "{scan}");
    }
}

#[test]
fn only_standalone_or_boolean_membership_lists_are_exempt() {
    for list in [
        "IN (SELECT value FROM json_each(?2))",
        "OR t.id IN (SELECT value FROM json_each(?4)))",
        "AND json_extract(anchor,'$.turnId') IN (SELECT value FROM json_each(?2)))",
    ] {
        assert_eq!(unbounded_selects(list), 0, "{list}");
    }
    for scan in [
        "SELECT t.id, u.name\n FROM t LEFT JOIN u ON u.id IN (SELECT value FROM json_each(?1))\n ORDER BY t.id",
        "SELECT t.id\n FROM t JOIN u ON u.id IN (SELECT value FROM json_each(?1))",
        "ON u.id IN (SELECT value FROM json_each(?1))",
        "id IN (SELECT value FROM json_each(?1))",
        "AND id IN (SELECT value FROM json_each(?1)) ORDER BY id",
        "AND t JOIN u ON u.id IN (SELECT value FROM json_each(?1))",
        "IN (SELECT value FROM json_each(?1) UNION ALL SELECT id FROM t)",
    ] {
        assert_eq!(unbounded_selects(scan), 1, "{scan}");
    }
}

#[test]
fn optional_filters_and_negative_limits_do_not_bound_a_scan() {
    for clause in [
        "WHERE (?1 IS NULL OR author_session=?1) AND (?2 IS NULL OR project_id=?2)",
        "where :id is null or id=:id",
        "WHERE 1",
        "WHERE (1=1)",
        "WHERE true",
        "LIMIT -1",
        "LIMIT -1 OFFSET 512",
    ] {
        for separator in [" ", "\n  "] {
            let scan = format!("SELECT data FROM workflow_run{separator}{clause}");
            assert_eq!(unbounded_selects(&scan), 1, "{scan}");
        }
    }
    assert_eq!(unbounded_selects("SELECT a FROM t WHERE\n (?1 IS NULL OR id=?1)"), 1);
    assert_eq!(unbounded_selects("SELECT a FROM t\n WHERE (?1 IS NULL OR id=?1) LIMIT 50"), 0);
    assert_eq!(unbounded_selects("SELECT a FROM t WHERE id=?1 LIMIT -1"), 0);
}

fn current_counts() -> BTreeMap<(String, &'static str), usize> {
    let owners = owners();
    let mut counts = BTreeMap::new();
    for (file, text) in sources() {
        let owned = owners.contains(file.as_str());
        for (name, needles, owner_only) in WHOLE_STATE {
            if *owner_only && !owned {
                continue;
            }
            let found = count(text, needles);
            if found > 0 {
                counts.insert((file.clone(), *name), found);
            }
        }
        let selects = unbounded_selects(text);
        if selects > 0 {
            counts.insert((file.clone(), "unbounded_select"), selects);
        }
    }
    counts
}

fn label(file: &str) -> String {
    let stores: Vec<_> = manifest::owned_by(file).map(|spec| spec.id).collect();
    if stores.is_empty() {
        "caller".into()
    } else {
        stores.join(",")
    }
}

#[test]
fn print_ratchet_tables_on_request() {
    if crate::config::env::var_os("CUTEX_STORE_RATCHET_PRINT").is_none() {
        return;
    }
    println!("pub(super) const ALLOWED: &[(&str, &str, usize, &str)] = &[");
    for ((file, name), found) in current_counts() {
        let note = ALLOWED
            .iter()
            .find(|(f, n, _, _)| *f == file && *n == name)
            .map(|(_, _, _, note)| note.to_string())
            .unwrap_or_else(|| label(&file));
        println!("    ({file:?}, {name:?}, {found}, {note:?}),");
    }
    println!("];");
}

#[test]
fn persistent_writers_are_registered() {
    let owners = owners();
    let listed: BTreeSet<&str> = NON_STORE_WRITERS.iter().map(|(file, _)| *file).collect();
    let mut problems = Vec::new();
    let mut writers = BTreeSet::new();
    for (file, text) in sources() {
        if count(text, WRITE_PRIMITIVES) == 0 {
            continue;
        }
        writers.insert(file.clone());
        if !owners.contains(file.as_str()) && !listed.contains(file.as_str()) {
            problems.push(format!(
                "{file}: writes persistent state but owns no store in store::manifest \
                 (register the store, or list a non-store reason in NON_STORE_WRITERS)"
            ));
        }
    }
    for (file, _) in NON_STORE_WRITERS {
        if owners.contains(file) {
            problems.push(format!("{file}: in NON_STORE_WRITERS but owns a manifest store; remove it"));
        } else if !writers.contains(*file) {
            problems.push(format!("{file}: in NON_STORE_WRITERS but writes nothing now; remove it"));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn rusqlite_is_used_only_by_repositories() {
    let owners = owners();
    let listed: BTreeSet<&str> = SQL_USERS
        .iter()
        .map(|(file, _)| *file)
        .chain(NON_STORE_WRITERS.iter().map(|(file, _)| *file))
        .collect();
    let mut problems = Vec::new();
    let mut users = BTreeSet::new();
    for (file, text) in sources() {
        if count(text, &["rusqlite"]) == 0 {
            continue;
        }
        users.insert(file.clone());
        if !owners.contains(file.as_str()) && !listed.contains(file.as_str()) {
            problems.push(format!("{file}: uses rusqlite but is not a store repository (manifest owner)"));
        }
    }
    for (file, _) in SQL_USERS {
        if owners.contains(file) || !users.contains(*file) {
            problems.push(format!("{file}: stale SQL_USERS entry; remove it"));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn whole_state_sites_do_not_grow() {
    let counts = current_counts();
    let mut problems = Vec::new();
    let allowed: BTreeMap<(&str, &str), (usize, &str)> = ALLOWED
        .iter()
        .map(|(file, name, count, note)| ((*file, *name), (*count, *note)))
        .collect();
    for ((file, name), found) in &counts {
        match allowed.get(&(file.as_str(), *name)) {
            None => problems.push(format!("{file}: new whole-state site ({name} x{found}); use a keyed accessor")),
            Some((limit, _)) if found > limit => {
                problems.push(format!("{file}: {name} grew from {limit} to {found}; use a keyed accessor"))
            }
            Some((limit, _)) if found < limit => problems.push(format!(
                "{file}: {name} fell from {limit} to {found}; lower ratchet_allowlist::ALLOWED"
            )),
            Some(_) => {}
        }
    }
    for ((file, name), _) in &allowed {
        if !counts.contains_key(&(file.to_string(), *name)) {
            problems.push(format!("{file}: {name} is gone; remove it from ratchet_allowlist::ALLOWED"));
        }
    }
    for spec in MANIFEST.iter().filter(|spec| spec.access == Access::Keyed) {
        for owner in spec.owner {
            for ((file, name), (_, note)) in &allowed {
                if file == owner && !KEYED_NOTE_PREFIXES.iter().any(|prefix| note.starts_with(prefix)) {
                    problems.push(format!(
                        "{file}: {} is Access::Keyed but keeps {name} without an `allow:` / `caller:` / `debt:<slice>` note",
                        spec.id
                    ));
                }
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn production_source_cuts_only_test_modules() {
    let text = "fn a() {}\n#[cfg(test)]\nmod helpers;\nfn b() {}\n#[cfg(test)]\nmod tests {\nfn c() {}\n}\n";
    let production = production_source(text);
    assert!(production.contains("fn b()"));
    assert!(!production.contains("fn c()"));
    assert_eq!(unbounded_selects("\"SELECT a FROM t\"\n\"SELECT a FROM t WHERE k = ?1\"\n"), 1);
}


#[test]
fn production_source_excludes_trailing_visible_tests_but_keeps_imports_and_helpers() {
    for visibility in ["pub(crate) ", "pub(super) ", "pub "] {
        let text = format!("fn a() {{}}\n#[cfg(test)]\nuse crate::fixture;\nfn b() {{}}\n#[cfg(test)]\n{visibility}mod tests {{\nfn c() {{}}\n}}\n");
        let production = production_source(&text);
        assert!(production.contains("fn a()") && production.contains("fn b()"));
        assert!(!production.contains("fn c()"));
    }
    let helpers = "#[cfg(test)]\npub(crate) mod helpers;\nfn production_after_helper() {}\n";
    assert!(production_source(helpers).contains("fn production_after_helper()"));
}

#[test]
fn production_source_resumes_inside_and_after_nested_modules() {
    let source = r###"
        const TEXT: &str = "保留 #[cfg(test)] mod not_a_module {";
        mod platform {
            #[cfg(test)]
            pub(super) mod fixtures {
                fn hidden() {
                    let _ = ('}', "{", r#"} {"#);
                    /* } /* } */ } */
                    if true { Connection::open("hidden"); }
                }
            }
            fn retained() { json_atomic(); }
        }
        #[cfg(test)] mod more { fn hidden_again() { load_all(); } }
        fn outside() { load_all(); }
        #[cfg(test)] mod last { fn hidden_sql() { query("SELECT id FROM fixture"); } }
        fn tail() { rusqlite::Connection::open("real"); query("SELECT id FROM real"); }
    "###;
    let production = production_source(source);
    assert!(production.contains("not_a_module"));
    assert!(!production.contains("hidden"));
    assert_eq!(count(&production, WRITE_PRIMITIVES), 2);
    assert_eq!(count(&production, &["load_all(", "rusqlite"]), 2);
    assert_eq!(unbounded_selects(&production), 1);
}
