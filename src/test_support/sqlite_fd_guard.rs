//! A second Unix fd (even read-only, even on an error path) can release
//! process-wide SQLite record locks on close. Follow path arguments to fd
//! producers instead of looking for drop(), particular lines or helper names.
//! Complements platform::sqlite_lock_tests. No macro expansion, type/name
//! resolution, arbitrary heap/field tracking or filesystem alias detection.
//! Without receiver types, method calls only follow local or unique methods.
//! Ambiguous free-function wrappers are checked conservatively.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use syn::{
    visit::{self, Visit},
    Attribute, Expr, Pat, Stmt, UseTree,
};

fn production(attrs: &[Attribute]) -> bool {
    !attrs.iter().any(|a| {
        a.path().is_ident("test")
            || a.path().is_ident("cfg")
                && a.parse_args::<syn::Meta>()
                    .is_ok_and(|m| enabled(&m) == Some(false))
    })
}

// Leave unknown features / Unix targets enabled, including in any(...).
fn enabled(m: &syn::Meta) -> Option<bool> {
    if m.path().is_ident("test") || m.path().is_ident("windows") {
        return Some(false);
    }
    if m.path().is_ident("unix") {
        return Some(true);
    }
    let syn::Meta::List(list) = m else {
        return None;
    };
    let items = list
        .parse_args_with(syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated)
        .ok()?;
    if list.path.is_ident("not") {
        return enabled(items.first()?).map(|v| !v);
    }
    let any = list.path.is_ident("any");
    if !any && !list.path.is_ident("all") {
        return None;
    }
    if items.iter().any(|m| enabled(m) == Some(any)) {
        Some(any)
    } else if items.iter().all(|m| enabled(m) == Some(!any)) {
        Some(!any)
    } else {
        None
    }
}

// One bit per explicit argument. Propagate only the argument a helper opens,
// e.g. audit(lock_path, db_path) can legitimately open its first argument.
type Flow = u64;
const DB: Flow = 1 << 63;
fn bit(i: usize) -> Flow {
    assert!(i < 63);
    1 << i
}
fn database(s: &str) -> bool {
    let s = s
        .strip_suffix("-wal")
        .or_else(|| s.strip_suffix("-shm"))
        .unwrap_or(s);
    [".sqlite3", ".sqlite", ".db"]
        .iter()
        .any(|ext| s.ends_with(*ext))
}

type Aliases = HashMap<String, String>;
fn imports(tree: &UseTree, prefix: &str, names: &mut Aliases) {
    match tree {
        UseTree::Path(p) => imports(&p.tree, &format!("{prefix}{}::", p.ident), names),
        UseTree::Group(g) => {
            for child in &g.items {
                imports(child, prefix, names)
            }
        }
        UseTree::Rename(r) => {
            names.insert(r.rename.to_string(), format!("{prefix}{}", r.ident));
        }
        UseTree::Name(n) => {
            names.insert(n.ident.to_string(), format!("{prefix}{}", n.ident));
        }
        UseTree::Glob(_) => {}
    }
}

fn label(p: &syn::Path, names: &Aliases) -> String {
    let mut iter = p.segments.iter();
    let first = iter.next().unwrap().ident.to_string();
    let mut name = names.get(&first).cloned().unwrap_or(first);
    for s in iter {
        name.push_str("::");
        name.push_str(&s.ident.to_string());
    }
    name
}

fn bind(p: &Pat) -> Option<String> {
    match p {
        Pat::Ident(i) => Some(i.ident.to_string()),
        Pat::Type(t) => bind(&t.pat),
        Pat::Reference(r) => bind(&r.pat),
        _ => None,
    }
}

fn literal(e: &Expr) -> Option<String> {
    if let Expr::Lit(syn::ExprLit {
        lit: syn::Lit::Str(s),
        ..
    }) = e
    {
        Some(s.value())
    } else {
        None
    }
}

#[derive(Default, Clone)]
struct Env {
    paths: HashMap<String, Flow>,
    aliases: Aliases,
    // Unroll mixed literal loops (storage.sqlite3, consent.lock, ...).
    literals: HashMap<String, String>,
    predicates: HashMap<String, bool>,
}

impl Env {
    fn predicate(&self, e: &Expr) -> Option<bool> {
        match e {
            Expr::Path(p) => self
                .predicates
                .get(&p.path.get_ident()?.to_string())
                .copied(),
            Expr::Binary(b) if matches!(b.op, syn::BinOp::Eq(_) | syn::BinOp::Ne(_)) => {
                let Expr::Path(p) = &*b.left else { return None };
                let value = self.literals.get(&p.path.get_ident()?.to_string())?;
                Some((value == &literal(&b.right)?) == matches!(b.op, syn::BinOp::Eq(_)))
            }
            _ => None,
        }
    }

    fn flow(&self, e: &Expr) -> Flow {
        match e {
            Expr::Path(p) => self
                .paths
                .get(&p.path.segments.last().unwrap().ident.to_string())
                .copied()
                .unwrap_or(0),
            Expr::Field(f) if matches!(&f.member,syn::Member::Named(k) if k=="db_path" || k=="sqlite_path") => {
                DB
            }
            Expr::Lit(_) if literal(e).is_some_and(|v| database(&v)) => DB,
            Expr::Reference(r) => self.flow(&r.expr),
            Expr::Try(t) => self.flow(&t.expr),
            Expr::Paren(p) => self.flow(&p.expr),
            Expr::Cast(c) => self.flow(&c.expr),
            Expr::Unary(u) => self.flow(&u.expr),
            Expr::Array(a) => a.elems.iter().fold(0, |v, e| v | self.flow(e)),
            Expr::Call(c) => {
                let Expr::Path(p) = &*c.func else { return 0 };
                let name = p.path.segments.last().unwrap().ident.to_string();
                match name.as_str() {
                    "new" | "from" | "from_os_str" | "Ok" | "Some" | "name" => {
                        c.args.first().map_or(0, |e| self.flow(e))
                    }
                    _ => self.paths.get(&format!("{name}()")).copied().unwrap_or(0),
                }
            }
            Expr::MethodCall(m) => {
                let name = m.method.to_string();
                match name.as_str() {
                    "join" | "with_file_name" => m.args.first().map_or(0, |e| self.flow(e)),
                    "as_ref" | "as_path" | "display" | "as_os_str" | "to_os_string"
                    | "to_string" | "to_string_lossy" | "to_path_buf" | "to_owned" | "clone"
                    | "into" | "as_ptr" | "as_bytes" | "file_name" | "unwrap" | "expect"
                    | "canonicalize" => self.flow(&m.receiver),
                    _ => self.paths.get(&format!("{name}()")).copied().unwrap_or(0),
                }
            }
            Expr::Macro(m) if m.mac.path.is_ident("format") => {
                let Some(proc_macro2::TokenTree::Literal(l)) =
                    m.mac.tokens.clone().into_iter().next()
                else {
                    return 0;
                };
                let s = l.to_string();
                let s = s.trim_matches('"');
                if database(s) || s.ends_with("-wal") || s.ends_with("-shm") {
                    DB
                } else {
                    0
                }
            }
            _ => 0,
        }
    }
}

type Site = (String, String);

// The source walker uses paths relative to src/. Both a/b.rs and
// a/b/mod.rs define a::b. Inline modules and re-exports can still obscure
// the owner, so unresolved names must not silently discard collisions.
fn module(file: &str) -> &str {
    match file {
        "main.rs" | "lib.rs" | "mod.rs" => "",
        _ => file
            .strip_suffix("/mod.rs")
            .or_else(|| file.strip_suffix(".rs"))
            .unwrap_or(file),
    }
}

fn targets<'a, 'g>(caller: &str, callee: &str, candidates: &'a [&'g Site]) -> &'a [&'g Site] {
    let local = candidates
        .iter()
        .find(|s| s.0 == caller)
        .map(std::slice::from_ref);
    // An untyped receiver is not a free-function import. In particular
    // map.get(db_path) does not pass a database to every get in the crate.
    if callee.starts_with('.') {
        return local.unwrap_or(if candidates.len() == 1 {
            candidates
        } else {
            &[]
        });
    }
    let Some((prefix, _)) = callee.rsplit_once("::") else {
        if callee == "drop" && local.is_none() {
            return &[];
        }
        return local.unwrap_or(candidates);
    };
    if matches!(
        prefix.split("::").next(),
        Some("std" | "core" | "libc" | "rusqlite" | "fs")
    ) {
        return &[];
    }
    // A type-qualified call belongs to its declaring module. Never fan
    // Self::read or LedgerStamp::read out to unrelated read functions.
    let associated = prefix
        .rsplit("::")
        .next()
        .and_then(|s| s.chars().next())
        .is_some_and(char::is_uppercase);
    let prefix = if associated {
        let Some((owner, _)) = prefix.rsplit_once("::") else {
            return local.unwrap_or(&[]);
        };
        owner
    } else {
        prefix
    };
    let mut path = module(caller).to_owned();
    for part in prefix.split("::") {
        match part {
            "crate" => path.clear(),
            "self" => (),
            "super" => path.truncate(path.rfind('/').unwrap_or(0)),
            part => {
                if !path.is_empty() {
                    path.push('/');
                }
                path.push_str(part);
            }
        }
    }
    for expected in [path, prefix.replace("::", "/")] {
        let mut matches = candidates.iter().filter(|s| module(&s.0) == expected);
        if let Some(site) = matches.next() {
            if matches.next().is_some() {
                return candidates;
            }
            return std::slice::from_ref(site);
        }
    }

    // Inline modules such as unix::snapshot are indexed in the same file.
    // Ambiguous free wrappers (including re-exports) still get checked.
    local.unwrap_or(if associated { &[] } else { candidates })
}

#[derive(Default)]
struct Graph {
    // (file, function) -> calls carrying a database or parameter path.
    calls: BTreeMap<Site, Vec<(String, Vec<Flow>)>>,
}

fn raw_args(name: &str) -> Flow {
    let last = name.rsplit("::").next().unwrap().trim_start_matches('.');
    match last {
        "open_private"
        | "open_private_file_path"
        | "read_file"
        | "create_file"
        | "openat"
        | "openat64" => {
            if matches!(last, "openat" | "openat64") {
                bit(1)
            } else {
                bit(0)
            }
        }
        "open_file" => bit(1),
        _ if name == ".open"
            || [
                "File::open",
                "File::create",
                "File::create_new",
                "fs::read",
                "fs::read_to_string",
                "fs::write",
                "libc::open",
                "libc::open64",
                "fs::open",
            ]
            .iter()
            .any(|end| name.ends_with(*end)) =>
        {
            bit(0)
        }
        _ if name.ends_with("fs::copy") => bit(0) | bit(1),
        _ if name.ends_with("OpenOptions::open") => bit(1),
        _ => 0,
    }
}

struct Body<'a> {
    env: Env,
    calls: &'a mut Vec<(String, Vec<Flow>)>,
}

impl Body<'_> {
    fn call(&mut self, name: String, args: &syn::punctuated::Punctuated<Expr, syn::Token![,]>) {
        let flows: Vec<_> = args.iter().map(|e| self.env.flow(e)).collect();
        if flows.iter().any(|s| *s != 0) {
            self.calls.push((name, flows));
        }
    }
}

impl<'ast> Visit<'ast> for Body<'_> {
    fn visit_item(&mut self, _: &'ast syn::Item) {} // separately indexed
    fn visit_stmt(&mut self, s: &'ast Stmt) {
        match s {
            Stmt::Local(l) if !production(&l.attrs) => return,
            Stmt::Item(syn::Item::Use(u)) if production(&u.attrs) => {
                imports(&u.tree, "", &mut self.env.aliases)
            }
            Stmt::Expr(Expr::Block(b), _) if !production(&b.attrs) => return,
            Stmt::Expr(Expr::Try(t), _) if !production(&t.attrs) => return,
            _ => {}
        }
        visit::visit_stmt(self, s)
    }
    fn visit_local(&mut self, l: &'ast syn::Local) {
        visit::visit_local(self, l);
        let Some(i) = &l.init else { return };
        let e = &*i.expr;
        if let Some(k) = bind(&l.pat) {
            let value = self.env.flow(e);
            self.env.paths.insert(k.clone(), value);
            if let Some(b) = self.env.predicate(e) {
                self.env.predicates.insert(k.clone(), b);
            }
            if let Expr::Path(p) = e {
                let target = label(&p.path, &self.env.aliases);
                self.env.aliases.insert(k, target);
            }
        } else if let Pat::Tuple(t) = &l.pat {
            // cleanup's parent(root, relative, ...) returns (dir, basename).
            let e = if let Expr::Try(t) = e { &*t.expr } else { e };
            if let Expr::Call(c) = e {
                if matches!(&*c.func, Expr::Path(p) if p.path.is_ident("parent")) {
                    if let (Some(k), Some(p)) = (t.elems.get(1).and_then(bind), c.args.get(1)) {
                        self.env.paths.insert(k, self.env.flow(p));
                    }
                }
            }
        }
    }
    fn visit_expr_if(&mut self, i: &'ast syn::ExprIf) {
        if !production(&i.attrs) {
            return;
        }
        let cond = self.env.predicate(&i.cond);
        self.visit_expr(&i.cond);
        if cond != Some(false) {
            self.visit_block(&i.then_branch);
        }
        if cond != Some(true) {
            if let Some((_, e)) = &i.else_branch {
                self.visit_expr(e);
            }
        }
    }
    fn visit_expr_for_loop(&mut self, f: &'ast syn::ExprForLoop) {
        if !production(&f.attrs) {
            return;
        }
        let Some(k) = bind(&f.pat) else {
            return visit::visit_expr_for_loop(self, f);
        };
        self.visit_expr(&f.expr);
        let old = self.env.clone();
        let mut run = |e: &Expr| {
            let v = self.env.flow(e);
            self.env.paths.insert(k.clone(), v);
            if let Some(s) = literal(e) {
                self.env.literals.insert(k.clone(), s);
            }
            self.visit_block(&f.body);
            self.env = old.clone();
        };
        if let Expr::Array(a) = &*f.expr {
            for e in &a.elems {
                run(e)
            }
        } else {
            run(&f.expr)
        }
    }
    fn visit_expr_call(&mut self, c: &'ast syn::ExprCall) {
        if !production(&c.attrs) {
            return;
        }
        if let Expr::Path(p) = &*c.func {
            self.call(label(&p.path, &self.env.aliases), &c.args);
        }
        visit::visit_expr_call(self, c)
    }
    fn visit_expr_method_call(&mut self, c: &'ast syn::ExprMethodCall) {
        if !production(&c.attrs) {
            return;
        }
        self.call(format!(".{}", c.method), &c.args);
        visit::visit_expr_method_call(self, c)
    }
}

struct Index<'a> {
    file: &'a str,
    graph: &'a mut Graph,
    env: Env,
}

impl Index<'_> {
    fn function(&mut self, sig: &syn::Signature, block: &syn::Block) {
        let name = sig.ident.to_string();
        let mut env = self.env.clone();
        let args = sig.inputs.iter().filter_map(|a| match a {
            syn::FnArg::Typed(t) => Some(&t.pat),
            _ => None,
        });
        for (i, p) in args.enumerate() {
            if let Some(k) = bind(p) {
                let db = match (self.file, name.as_str()) {
                    ("management/v2/storage_cleanup_vacuum.rs", "compact" | "reclaimable") => {
                        i == 1
                    }
                    ("management/v2/storage_cleanup_fs.rs", "pin_regular") => i == 1,
                    ("platform/sqlite_file.rs", "publish_empty" | "require_private" | "secure") => {
                        i == 0
                    }
                    ("notes/store.rs" | "owner_pins/store.rs", "secure_file") => i == 0,
                    _ => false,
                };
                env.paths.insert(k, bit(i) | if db { DB } else { 0 });
            }
        }
        // Keep methods out of the free-function index even when the
        // receiver type cannot be inferred from this syntax tree.
        let symbol = if sig.receiver().is_some() {
            format!(".{name}")
        } else {
            name.clone()
        };
        let calls = self
            .graph
            .calls
            .entry((self.file.into(), symbol))
            .or_default();
        let mut body = Body { env, calls };
        body.visit_block(block);
        if let Some(Stmt::Expr(e, None)) = block.stmts.last() {
            if body.env.flow(e) & DB != 0 {
                self.env.paths.insert(format!("{name}()"), DB);
            }
        }
    }
}

impl<'ast> Visit<'ast> for Index<'_> {
    fn visit_item_mod(&mut self, m: &'ast syn::ItemMod) {
        if production(&m.attrs) {
            visit::visit_item_mod(self, m);
        }
    }
    fn visit_item_impl(&mut self, i: &'ast syn::ItemImpl) {
        if production(&i.attrs) {
            visit::visit_item_impl(self, i);
        }
    }
    fn visit_item_use(&mut self, u: &'ast syn::ItemUse) {
        if production(&u.attrs) {
            imports(&u.tree, "", &mut self.env.aliases);
        }
    }
    fn visit_item_const(&mut self, c: &'ast syn::ItemConst) {
        if production(&c.attrs) && self.env.flow(&c.expr) & DB != 0 {
            self.env.paths.insert(c.ident.to_string(), DB);
        }
    }
    fn visit_item_fn(&mut self, f: &'ast syn::ItemFn) {
        if production(&f.attrs) {
            self.function(&f.sig, &f.block);
            self.visit_block(&f.block);
        }
    }
    fn visit_impl_item_fn(&mut self, f: &'ast syn::ImplItemFn) {
        if production(&f.attrs) {
            self.function(&f.sig, &f.block);
            self.visit_block(&f.block);
        }
    }
    fn visit_stmt(&mut self, s: &'ast Stmt) {
        if let Stmt::Item(syn::Item::Fn(f)) = s {
            self.visit_item_fn(f);
        }
    }
}

impl Graph {
    fn add(&mut self, file: &str, source: &str) {
        let tree = syn::parse_file(source).unwrap_or_else(|e| panic!("{file}: {e}"));
        if !production(&tree.attrs) {
            return;
        }
        let mut index = Index {
            file,
            graph: self,
            env: Env::default(),
        };
        index.visit_file(&tree);
    }

    fn violations(&self) -> BTreeSet<String> {
        let mut hits = BTreeSet::new();
        let mut known: BTreeMap<&Site, Flow> = BTreeMap::new();
        let mut by_name: BTreeMap<&str, Vec<&Site>> = BTreeMap::new();
        for (key, calls) in &self.calls {
            // A database argument may have no literal name in this crate.
            // Account for both orders: open_private(p) before or after open(p).
            for (callee, flows) in calls {
                let path = if callee.ends_with("Connection::open")
                    || callee.ends_with("Connection::open_with_flags")
                    || callee.ends_with("Connection::open_with_flags_and_vfs")
                {
                    flows.first()
                } else if callee.ends_with("StoreDb::open_at") {
                    flows.get(1)
                } else {
                    None
                };
                if let Some(&flow) = path {
                    *known.entry(key).or_default() |= flow;
                }
            }
            by_name.entry(key.1.as_str()).or_default().push(key);
        }
        loop {
            let mut changed = false;
            for (site, calls) in &self.calls {
                let live = DB | known.get(site).copied().unwrap_or(0);
                for (callee, flows) in calls {
                    let mut passed = 0;
                    for (i, flow) in flows.iter().enumerate() {
                        if *flow & live != 0 {
                            passed |= bit(i);
                        }
                    }
                    if passed == 0 {
                        continue;
                    }
                    if raw_args(callee) & passed != 0 {
                        hits.insert(format!(
                            "{}::{} -> {callee}",
                            site.0,
                            site.1.trim_start_matches('.')
                        ));
                        continue;
                    }
                    let name = callee.rsplit("::").next().unwrap();
                    if let Some(candidates) = by_name.get(name) {
                        for &target in targets(&site.0, callee, candidates) {
                            let entry = known.entry(target).or_default();
                            changed |= passed & !*entry != 0;
                            *entry |= passed;
                        }
                    }
                }
            }
            if !changed {
                return hits;
            }
        }
    }
}

// Fixed coverage independent of lexical prefilters. Include the shared
// permission and cleanup implementations even if a store moves its constants.
const AUDITED: &[&str] = &[
    "notes/store.rs",
    "owner_pins/store.rs",
    "pan/repository.rs",
    "pan/store.rs",
    "management/v2/integration_event_ledger.rs",
    "member_requests.rs",
    "project_agendas/mod.rs",
    "work_mode/store.rs",
    "memory/history.rs",
    "management/v2/request_idempotency.rs",
    "management/v2/storage_cleanup_fs.rs",
    "management/v2/storage_cleanup_vacuum.rs",
    "management/v2/storage_cleanup_state.rs",
    "platform/sqlite_file.rs",
    "platform/mod.rs",
];

fn sources(root: &Path, dir: &Path, g: &mut Graph) {
    for f in std::fs::read_dir(dir).unwrap() {
        let f = f.unwrap();
        let path = f.path();
        let file = path
            .strip_prefix(root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if f.file_type().unwrap().is_dir() {
            if !matches!(f.file_name().to_str(), Some("test_support" | "tests"))
                && !file.ends_with("_tests")
            {
                sources(root, &path, g);
            }
        } else if file.ends_with(".rs")
            && !file.ends_with("_tests.rs")
            && !file.ends_with("_test.rs")
            && !file.ends_with("/tests.rs")
        {
            // Out-of-process / offline copies, external native catalogs and
            // immutable previews have their own quiescence requirements.
            if file.starts_with("upgrade/")
                || matches!(
                    file.as_str(),
                    "agent_management/migration.rs"
                        | "agent_management/migration_files.rs"
                        | "session/fork_preview_size.rs"
                        | "management/v2/usage/external_zcode.rs"
                )
            {
                continue;
            }
            let src = std::fs::read_to_string(&path).unwrap();
            if AUDITED.contains(&file.as_str())
                || [
                    ".sqlite",
                    ".db-",
                    "Connection::open",
                    "StoreDb::open_at",
                    "db_path",
                    "sqlite_path",
                    ".db\"",
                    "secure_file",
                    "open_private",
                    "File::",
                    "OpenOptions",
                    "::fs::",
                    "fs::read(",
                    "fs::write(",
                    "openat",
                    "read_file(",
                    "create_file(",
                ]
                .iter()
                .any(|s| src.contains(*s))
            {
                g.add(&file, &src);
            }
        }
    }
}

#[test]
fn no_extra_unix_sqlite_descriptors() {
    // Parsing deeply nested Rust expressions can exceed libtest's default stack.
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(scan_sources)
        .unwrap()
        .join()
        .unwrap();
}

fn scan_sources() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut graph = Graph::default();
    sources(&root, &root, &mut graph);
    for &file in AUDITED {
        assert!(
            graph.calls.keys().any(|(f, _)| f == file),
            "missing SQLite guard coverage for {file}"
        );
    }
    let hits = graph.violations();
    assert!(
        hits.is_empty(),
        "non-SQLite fd on a database or sidecar (POSIX locks lost on close):\n{}",
        hits.into_iter().collect::<Vec<_>>().join("\n")
    );
}

fn check(file: &str, source: &str) -> BTreeSet<String> {
    let mut g = Graph::default();
    g.add(file, source);
    g.violations()
}

#[test]
fn rejects_historical_stores_and_new_aliases() {
    for (file, source) in [
        (
            "member_requests.rs",
            r#"fn path()->PathBuf{Ok(dir.join("requests.sqlite3"))} fn open(){let p=path()?;drop(open_private(&p,true)?);}"#,
        ),
        (
            "project_agendas/mod.rs",
            r#"impl S{fn file(&self)->PathBuf{self.root.join("agendas.sqlite3")} fn writer(&self){let p=self.file(); drop(file_lock::open_private(&p,true)?);}}"#,
        ),
        (
            "work_mode/store.rs",
            r#"use crate::platform::file_lock as lock; fn init(){lock::open_private(&root.join("policy.sqlite3"),true);}"#,
        ),
        (
            "memory/history.rs",
            r#"use file_lock::{open_private as check}; fn db(){let path=dir.join("topics.sqlite3"); if !path.exists(){check(&path,true)?;}}"#,
        ),
        (
            "management/v2/request_idempotency.rs",
            r#"const DB:&str="request-idempotency.sqlite3"; fn init(){private(&root.join(DB))} fn private(p:&Path){let mut o=OpenOptions::new();o.open(p)?;}"#,
        ),
        (
            "notes/store.rs",
            r#"fn secure_file(p:&Path,create:bool){#[cfg(unix)] {OpenOptions::new().read(true).open(p)?;}}"#,
        ),
        (
            "owner_pins/store.rs",
            r#"fn secure_file(p:&Path,create:bool){use std::fs::File as F; let f=F::open; f(p)?;}"#,
        ),
        (
            "management/v2/storage_cleanup_fs.rs",
            r#"fn pin_storage_files(){for n in ["worker.lock","storage.sqlite3"]{d.create_file(OsStr::new(n))?;}}"#,
        ),
        (
            "management/v2/storage_cleanup_fs.rs",
            r#"fn pin_regular(root:&Path,path:&Path){let (d,n)=parent(root,path,false)?; d.read_file(&n)?;}"#,
        ),
        (
            "management/v2/storage_cleanup_vacuum.rs",
            r#"fn compact(root:&Path,p:&Path){fs::read(root.join(p))?;}"#,
        ),
        ("new.rs", r#"fn check(){fs::read("fresh.sqlite3-wal")?;}"#),
        (
            "new.rs",
            r#"use rusqlite::Connection as Sql; fn connect(p:&Path){let alias=p; scrub(alias); Sql::open(p)?;} fn scrub(path:&Path){File::open(path)?;}"#,
        ),
        (
            "new.rs",
            r#"fn connect(p:&Path){StoreDb::open_at(&STORE,p)?; open_private(p,true)?;}"#,
        ),
        (
            "new.rs",
            r#"impl Store {fn prepare(&self){let alias=&self.db_path; fs::read(alias)?;}}"#,
        ),
        (
            "new.rs",
            r#"fn check(){let p=format!("{DB}-shm"); std::fs::File::open(p)?;}"#,
        ),
        (
            "new.rs",
            r#"fn check(){for p in ["s.db-wal","s.db-shm"]{let a=p;unsafe{libc::openat(dir,a.as_ptr(),0)};}}"#,
        ),
    ] {
        assert!(!check(file, source).is_empty(), "missed {file}: {source}");
    }
}

#[test]
fn follows_wrapper_argument_across_modules() {
    let mut graph = Graph::default();
    graph.add(
        "helper.rs",
        r#"
        use std::fs::{File as F};
        fn probe(lock:&Path,db:&Path){ forward(db,lock) }
        fn forward(first:&Path,second:&Path){ let path=first; F::open(path)?; }
    "#,
    );
    graph.add(
        "store.rs",
        r#"
        use crate::helper::probe as inspect;
        fn create(){let path=dir.join("index.sqlite3"); inspect("a.lock", &path);}
    "#,
    );
    assert_eq!(graph.violations().len(), 1);
}

#[test]
fn allows_sqlite_apis_metadata_unpublished_files_and_unrelated_locks() {
    let hits = check(
        "new.rs",
        r#"
        use rusqlite::Connection as C;
        #[cfg(all(unix,test))] mod cases {fn fixture(){fs::write("f.sqlite3",bytes);}}
        fn save(){
            let path=dir.join("x.sqlite3");
            let tmp=path.with_file_name("fresh.tmp");
            OpenOptions::new().create_new(true).open(&tmp)?;
            fs::hard_link(tmp,&path)?;
            check(&path,dir.join("consent.lock"));
            #[cfg(windows)] { open_private(&path,true)?; }
            #[cfg(not(unix))] let _file=File::open(path)?;
            C::open(&path)?;
            StoreDb::open_at(&STORE,&path)?;
        }
        fn check(db:&Path,lock:&Path){fs::symlink_metadata(db)?; open_private(lock,true)?;}
        fn cleanup(){for name in ["storage.sqlite3","worker.lock"]{
            let sqlite=name=="storage.sqlite3";
            if sqlite {snapshot(&dir,OsStr::new(name))?;} else {dir.read_file(OsStr::new(name))?;}
        }}
        // File::open("notes.sqlite3") should not flag a comment.
    "#,
    );
    assert!(hits.is_empty(), "{hits:?}");
    assert!(!check(
        "new.rs",
        r#"#[cfg(test)] mod tests{} fn real(){File::open("real.db")?;}"#
    )
    .is_empty());
}

#[test]
fn resolves_same_named_helpers_before_falling_back_to_all_candidates() {
    fn hits(caller: &str) -> BTreeSet<String> {
        let mut g = Graph::default();
        g.add(
            "pan/store.rs",
            r#"
            fn create_private(path: &Path) {
                OpenOptions::new().create_new(true).open(path)?;
            }
        "#,
        );
        g.add(
            "other/store/mod.rs",
            r#"
            fn create_private(path: &Path) { std::fs::symlink_metadata(path)?; }
        "#,
        );
        g.add("pan/repository.rs", caller);
        g.violations()
    }

    let expected = BTreeSet::from(["pan/store.rs::create_private -> .open".to_owned()]);
    assert_eq!(
        hits(
            r#"use super::store::create_private;
        fn init(){ create_private(&dir.join("pan.sqlite"))?; }"#
        ),
        expected
    );
    assert_eq!(
        hits(
            r#"use crate::pan::store::create_private as publish;
        fn init(){ publish("pan.sqlite-shm")?; }"#
        ),
        expected
    );
    assert_eq!(
        hits(
            r#"use crate::unknown_reexport::create_private;
        fn init(){ create_private("pan.sqlite-wal")?; }"#
        ),
        expected
    );
    assert_eq!(
        hits(
            r#"use super::store::*;
        fn init(){ create_private("pan.sqlite-wal")?; }"#
        ),
        expected
    );
    assert!(hits(
        r#"use crate::other::store::create_private;
        fn init(){ create_private("pan.sqlite")?; }"#
    )
    .is_empty());
}

#[test]
fn database_arguments_do_not_spread_to_unrelated_get_or_read_functions() {
    let mut g = Graph::default();
    g.add(
        "cache.rs",
        r#"
        struct Stamp;
        impl Stamp {
            fn read(p:&Path) { std::fs::metadata(p)?; }
            fn check(p:&Path) { Self::read(p); }
        }
        fn inspect(){
            let p = root.join("index.sqlite3");
            cache.get(&p);
            Stamp::read(&p);
            Stamp::check(&p);
            crate::cache::Stamp::read(&p);
        }
    "#,
    );
    for f in ["first.rs", "second.rs"] {
        g.add(
            f,
            r#"
            fn read(path:&Path){ std::fs::read(path)?; }
            impl Storage {
                fn get(&self,path:&Path){ File::open(path)?; }
            }
        "#,
        );
    }
    assert!(g.violations().is_empty(), "{:?}", g.violations());
    // Do keep the path going to a uniquely identifiable method.
    g.add(
        "sink.rs",
        r#"impl Storage { fn reopen(&self,p:&Path) { File::open(p)?; } }"#,
    );
    g.add(
        "source.rs",
        r#"fn verify(){ store.reopen("index.sqlite3"); }"#,
    );
    assert_eq!(
        g.violations(),
        BTreeSet::from(["sink.rs::reopen -> File::open".to_owned()])
    );
}
