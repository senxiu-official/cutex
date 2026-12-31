//! Static check of a workflow script before approval (design §2.2).
//!
//! A script is plain JavaScript in the Claude Code dialect: it begins with
//! `export const meta = {...}` (a pure literal with `name` and `description`),
//! then a body that may use top-level `await` and `return`. The check:
//! - finds the `meta` literal, refuses anything that is not a pure literal
//!   (calls, spreads, template interpolation, variables) and reads it as JSON;
//! - compiles the body once inside QuickJS without running it (syntax errors);
//! - warns when a `meta.phases` title never appears as a literal in the body;
//! - collects literal `account:` / `model:` options for the approval card.
//!
//! Diagnostics read `{path}:L{line}:C{col} {message}` so an agent can edit its
//! draft and resubmit.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Upper bound for a script (inline or draft).
pub const MAX_SCRIPT_BYTES: usize = 256 * 1024;
/// The body is wrapped in an async function so `await` / `return` work at top
/// level. The prefix shares line 1 with the script so line numbers stay exact.
pub const BODY_PREFIX: &str = "(async function(){";
pub const BODY_SUFFIX: &str = "\n})";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PhaseMeta {
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptMeta {
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when_to_use: Option<String>,
    #[serde(default)]
    pub phases: Vec<PhaseMeta>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub line: u32,
    pub col: u32,
    pub message: String,
}

impl Diagnostic {
    pub fn render(&self, path: &str) -> String {
        format!("{path}:L{}:C{} {}", self.line, self.col, self.message)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CheckedScript {
    pub meta: ScriptMeta,
    /// The wrapped body handed to the exec child (`export` blanked out).
    pub body: String,
    /// Literal `account` values (including legacy `profile`) in agent() options.
    pub profiles: Vec<String>,
    /// Literal `model: "…"` values in agent() options and meta phases.
    pub models: Vec<String>,
    pub warnings: Vec<Diagnostic>,
}

/// Byte offset → 1-based (line, column in chars).
fn position(source: &str, offset: usize) -> (u32, u32) {
    let before = &source[..offset.min(source.len())];
    let line = before.matches('\n').count() as u32 + 1;
    let col = before.rsplit('\n').next().map(|s| s.chars().count()).unwrap_or(0) as u32 + 1;
    (line, col)
}

fn diag(source: &str, offset: usize, message: impl Into<String>) -> Diagnostic {
    let (line, col) = position(source, offset);
    Diagnostic { line, col, message: message.into() }
}

#[derive(Debug, PartialEq)]
enum Tok<'a> {
    Punct(char),
    Ident(&'a str),
    Str(String),
    Template { interpolated: bool, text: String },
    Number(&'a str),
    Spread,
    Other(char),
}

/// A tiny JS tokenizer, good enough for a literal and for skipping comments.
struct Lexer<'a> {
    src: &'a str,
    at: usize,
}

impl<'a> Lexer<'a> {
    fn new(src: &'a str, at: usize) -> Self {
        Self { src, at }
    }

    fn skip_trivia(&mut self) -> Result<(), usize> {
        let bytes = self.src.as_bytes();
        loop {
            while self.at < bytes.len() && (bytes[self.at] as char).is_whitespace() {
                self.at += 1;
            }
            if self.src[self.at..].starts_with("//") {
                match self.src[self.at..].find('\n') {
                    Some(n) => self.at += n + 1,
                    None => self.at = bytes.len(),
                }
            } else if self.src[self.at..].starts_with("/*") {
                match self.src[self.at + 2..].find("*/") {
                    Some(n) => self.at += n + 4,
                    None => return Err(self.at),
                }
            } else if self.src[self.at..].starts_with('\u{feff}') {
                self.at += '\u{feff}'.len_utf8();
            } else {
                return Ok(());
            }
        }
    }

    /// Next token and its start offset; `Ok(None)` at the end.
    fn next(&mut self) -> Result<Option<(usize, Tok<'a>)>, (usize, &'static str)> {
        self.skip_trivia().map_err(|at| (at, "unterminated comment"))?;
        let start = self.at;
        let rest = &self.src[self.at..];
        let Some(c) = rest.chars().next() else { return Ok(None) };
        if rest.starts_with("...") {
            self.at += 3;
            return Ok(Some((start, Tok::Spread)));
        }
        if c == '\'' || c == '"' {
            let mut out = String::new();
            let mut chars = rest.char_indices().skip(1);
            while let Some((i, ch)) = chars.next() {
                if ch == c {
                    self.at += i + 1;
                    return Ok(Some((start, Tok::Str(out))));
                }
                if ch == '\n' {
                    break;
                }
                if ch == '\\' {
                    match chars.next() {
                        Some((_, 'n')) => out.push('\n'),
                        Some((_, 't')) => out.push('\t'),
                        Some((_, other)) => out.push(other),
                        None => break,
                    }
                } else {
                    out.push(ch);
                }
            }
            return Err((start, "unterminated string"));
        }
        if c == '`' {
            let mut out = String::new();
            let mut interpolated = false;
            let mut chars = rest.char_indices().skip(1).peekable();
            while let Some((i, ch)) = chars.next() {
                if ch == '`' {
                    self.at += i + 1;
                    return Ok(Some((start, Tok::Template { interpolated, text: out })));
                }
                if ch == '\\' {
                    if let Some((_, other)) = chars.next() {
                        out.push(other);
                    }
                    continue;
                }
                if ch == '$' && chars.peek().map(|(_, n)| *n) == Some('{') {
                    interpolated = true;
                }
                out.push(ch);
            }
            return Err((start, "unterminated template"));
        }
        if c.is_ascii_digit() || (c == '.' && rest[1..].starts_with(|d: char| d.is_ascii_digit())) {
            let len = rest
                .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '.' || ch == '_'))
                .unwrap_or(rest.len());
            self.at += len;
            return Ok(Some((start, Tok::Number(&rest[..len]))));
        }
        if c.is_alphabetic() || c == '_' || c == '$' {
            let len = rest
                .find(|ch: char| !(ch.is_alphanumeric() || ch == '_' || ch == '$'))
                .unwrap_or(rest.len());
            self.at += len;
            return Ok(Some((start, Tok::Ident(&rest[..len]))));
        }
        self.at += c.len_utf8();
        if "{}[],:".contains(c) {
            Ok(Some((start, Tok::Punct(c))))
        } else {
            Ok(Some((start, Tok::Other(c))))
        }
    }
}

/// Where `export const meta = {` … `}` is: (export start, literal start, literal end).
fn locate_meta(source: &str) -> Result<(usize, usize, usize), Diagnostic> {
    let mut lexer = Lexer::new(source, 0);
    let expect = |lexer: &mut Lexer, want: &str| -> Result<usize, Diagnostic> {
        match lexer.next() {
            Ok(Some((at, Tok::Ident(word)))) if word == want => Ok(at),
            Ok(Some((at, Tok::Other('=')))) if want == "=" => Ok(at),
            Ok(Some((at, _))) => Err(diag(source, at, "a workflow script must begin with `export const meta = {...}`")),
            Ok(None) => Err(diag(source, source.len(), "a workflow script must begin with `export const meta = {...}`")),
            Err((at, message)) => Err(diag(source, at, message)),
        }
    };
    let export_at = expect(&mut lexer, "export")?;
    expect(&mut lexer, "const")?;
    expect(&mut lexer, "meta")?;
    expect(&mut lexer, "=")?;
    let open = match lexer.next() {
        Ok(Some((at, Tok::Punct('{')))) => at,
        Ok(Some((at, _))) => return Err(diag(source, at, "meta must be an object literal")),
        Ok(None) => return Err(diag(source, source.len(), "meta must be an object literal")),
        Err((at, message)) => return Err(diag(source, at, message)),
    };
    // Walk the literal: only keys, strings, numbers, true/false/null, nesting.
    let mut depth = 1usize;
    let mut previous: Option<Tok> = Some(Tok::Punct('{'));
    loop {
        let (at, tok) = match lexer.next() {
            Ok(Some(found)) => found,
            Ok(None) => return Err(diag(source, open, "meta literal is not closed")),
            Err((at, message)) => return Err(diag(source, at, message)),
        };
        let impure = |what: &str| diag(source, at, format!("meta must be a pure literal ({what} is not allowed)"));
        match &tok {
            Tok::Punct('{') | Tok::Punct('[') => depth += 1,
            Tok::Punct('}') | Tok::Punct(']') => {
                depth -= 1;
                if depth == 0 {
                    return Ok((export_at, open, at + 1));
                }
            }
            Tok::Punct(_) | Tok::Str(_) | Tok::Number(_) => {}
            Tok::Template { interpolated: true, .. } => return Err(impure("template interpolation")),
            Tok::Template { .. } => {}
            Tok::Spread => return Err(impure("a spread")),
            Tok::Other('-') | Tok::Other('+') => {}
            Tok::Other('(') => return Err(impure("a call or expression")),
            Tok::Other(c) => return Err(impure(&format!("`{c}`"))),
            Tok::Ident(word) => {
                let key_position = matches!(previous, Some(Tok::Punct('{')) | Some(Tok::Punct(',')));
                let value_word = matches!(*word, "true" | "false" | "null");
                if !key_position && !value_word {
                    return Err(impure(&format!("the name `{word}`")));
                }
                if key_position {
                    // A shorthand `{name}` is a variable reference.
                    let mut peek = Lexer::new(source, lexer.at);
                    if !matches!(peek.next(), Ok(Some((_, Tok::Punct(':'))))) {
                        return Err(impure(&format!("the shorthand `{word}`")));
                    }
                }
            }
        }
        previous = Some(tok);
    }
}

fn string_field(meta: &Value, key: &str) -> Option<String> {
    meta.get(key).and_then(Value::as_str).map(str::to_string)
}

fn parse_meta(source: &str, open: usize, value: Value) -> Result<ScriptMeta, Diagnostic> {
    let bad = |message: &str| diag(source, open, message.to_string());
    if !value.is_object() {
        return Err(bad("meta must be an object"));
    }
    let name = string_field(&value, "name").filter(|s| !s.trim().is_empty()).ok_or_else(|| bad("meta.name is required (a non-empty string)"))?;
    if name.chars().count() > 120 {
        return Err(bad("meta.name is longer than 120 characters"));
    }
    let description = string_field(&value, "description")
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| bad("meta.description is required (a non-empty string)"))?;
    let mut phases = Vec::new();
    match value.get("phases") {
        None | Some(Value::Null) => {}
        Some(Value::Array(items)) => {
            for item in items {
                let title = string_field(item, "title").filter(|s| !s.trim().is_empty()).ok_or_else(|| bad("every meta.phases entry needs a title"))?;
                phases.push(PhaseMeta { title, detail: string_field(item, "detail"), model: string_field(item, "model") });
            }
        }
        Some(_) => return Err(bad("meta.phases must be an array")),
    }
    Ok(ScriptMeta { name, description, when_to_use: string_field(&value, "whenToUse"), phases })
}

#[derive(Default)]
struct PlanOptions {
    profiles: Vec<String>,
    models: Vec<String>,
    dynamic: bool,
}

/// Hints for the initial plan only. QuickJS has checked syntax, but this
/// scanner deliberately does not try to interpret arbitrary JS expressions.
/// A call outside the plan must wait for a decision on its actual account.
fn literal_options(body: &str) -> PlanOptions {
    let unknown = PlanOptions { dynamic: true, ..Default::default() };
    // Index matching delimiters once so a prompt expression, a schema or a
    // nested call can be skipped as a unit when splitting arguments and fields.
    let mut lexer = Lexer::new(body, 0);
    let mut tokens = Vec::new();
    let mut stack = Vec::new();
    let mut close = Vec::new();
    loop {
        let (start, mut tok) = match lexer.next() {
            Ok(Some(pair)) => pair,
            Ok(None) => break,
            Err(_) => return unknown,
        };
        match tok {
            // A slash can be a regexp or division. Neither a regexp body
            // nor a template substitution can safely be tokenized here.
            Tok::Other('/' | '\\') | Tok::Template { .. } => return unknown,
            Tok::Str(_) if body[start..lexer.at].contains('\\') => tok = Tok::Other('\\'),
            _ => {}
        }
        let i = tokens.len();
        close.push(i);
        match tok {
            Tok::Other('(') | Tok::Punct('{' | '[') => stack.push(i),
            Tok::Other(')') | Tok::Punct('}' | ']') => {
                let Some(open) = stack.pop() else { return unknown };
                close[open] = i;
            }
            _ => {}
        }
        tokens.push(tok);
    }
    if !stack.is_empty() {
        return unknown;
    }
    let (tokens, close) = (tokens.as_slice(), close.as_slice());
    let entries = |open: usize| {
        let mut pos = open + 1;
        let end = close[open];
        std::iter::from_fn(move || {
            if pos >= end {
                return None;
            }
            let start = pos;
            while pos < end && tokens[pos] != Tok::Punct(',') {
                pos = close[pos] + 1;
            }
            let entry = start..pos;
            pos += 1;
            Some(entry)
        })
    };
    let mut plan = PlanOptions::default();
    for (i, pair) in tokens.windows(2).enumerate() {
        if !matches!(pair, [Tok::Ident("agent"), Tok::Other('(')])
            || (i > 0 && matches!(tokens[i - 1], Tok::Other('.') | Tok::Ident("new")))
        {
            continue;
        }
        let mut args = entries(i + 1);
        let Some(prompt) = args.next() else { continue };
        if matches!(tokens.get(prompt.start), Some(Tok::Spread)) {
            plan.dynamic = true;
            continue;
        }
        let Some(mut opts) = args.next() else { continue };
        while !opts.is_empty() && tokens[opts.start] == Tok::Other('(') && close[opts.start] + 1 == opts.end {
            opts = opts.start + 1..opts.end - 1;
        }
        if opts.is_empty() || tokens[opts.start] != Tok::Punct('{') || close[opts.start] + 1 != opts.end {
            plan.dynamic = true;
            continue;
        }
        let (mut account, mut model) = (None, None);
        let mut dynamic = false;
        for field in entries(opts.start) {
            // A spread, computed key or shorthand can change the final value.
            let [key, Tok::Punct(':'), value @ ..] = &tokens[field] else {
                dynamic = true;
                break;
            };
            let key = match key {
                Tok::Ident(name) => *name,
                Tok::Str(name) => name.as_str(),
                _ => {
                    dynamic = true;
                    break;
                }
            };
            let target = match key {
                "account" | "profile" => &mut account,
                "model" => &mut model,
                _ => continue,
            };
            let [Tok::Str(text)] = value else {
                dynamic = true;
                break;
            };
            if target.replace(text).is_some() {
                dynamic = true;
                break;
            }
        }
        if dynamic {
            plan.dynamic = true;
            continue;
        }
        for (value, out) in [(account, &mut plan.profiles), (model, &mut plan.models)] {
            if let Some(name) = value {
                if !out.contains(name) {
                    out.push(name.clone());
                }
            }
        }
    }
    plan
}

fn body_mentions(body: &str, title: &str) -> bool {
    let mut lexer = Lexer::new(body, 0);
    while let Ok(Some((_, tok))) = lexer.next() {
        match tok {
            Tok::Str(text) | Tok::Template { text, .. } if text == title => return true,
            _ => {}
        }
    }
    false
}

/// Parse `file:line:col` out of a QuickJS stack / message.
fn quickjs_position(text: &str, file: &str) -> Option<(u32, u32)> {
    let at = text.find(&format!("{file}:"))?;
    let mut parts = text[at + file.len() + 1..].split(|c: char| !c.is_ascii_digit());
    let line = parts.next()?.parse().ok()?;
    let col = parts.next()?.parse().ok()?;
    Some((line, col))
}

/// Run the static check. `path` labels diagnostics (draft path or `<inline>`).
pub fn check(source: &str) -> Result<CheckedScript, Vec<Diagnostic>> {
    if source.len() > MAX_SCRIPT_BYTES {
        return Err(vec![Diagnostic { line: 1, col: 1, message: format!("script is larger than {} KiB", MAX_SCRIPT_BYTES / 1024) }]);
    }
    let (export_at, open, close) = locate_meta(source).map_err(|d| vec![d])?;
    let literal = &source[open..close];
    let meta_value = super::exec::eval_literal(literal).map_err(|message| vec![diag(source, open, format!("meta: {message}"))])?;
    let meta = parse_meta(source, open, meta_value).map_err(|d| vec![d])?;
    // Blank `export` (same length keeps columns); the body keeps `const meta`.
    let mut body_source = String::with_capacity(source.len());
    body_source.push_str(&source[..export_at]);
    body_source.push_str("      ");
    body_source.push_str(&source[export_at + "export".len()..]);
    let body = format!("{BODY_PREFIX}{body_source}{BODY_SUFFIX}");
    if let Err(message) = super::exec::compile_only(&body, super::exec::SCRIPT_FILE) {
        let (line, mut col) = quickjs_position(&message, super::exec::SCRIPT_FILE).unwrap_or((1, 1));
        if line == 1 {
            col = col.saturating_sub(BODY_PREFIX.chars().count() as u32).max(1);
        }
        let first = message.lines().next().unwrap_or("syntax error").trim_start_matches("SyntaxError: ").to_string();
        return Err(vec![Diagnostic { line, col, message: first }]);
    }
    let after_meta = &source[close..];
    let mut warnings = Vec::new();
    for phase in &meta.phases {
        if !body_mentions(after_meta, &phase.title) {
            warnings.push(diag(source, open, format!("meta phase \"{}\" never appears in a phase() call or {{phase:}} option", phase.title)));
        }
    }
    let PlanOptions { profiles, mut models, dynamic } = literal_options(after_meta);
    if dynamic {
        warnings.push(diag(source, close, "Some step options could not be determined before execution. Each additional account requires approval before use."));
    }
    for phase in &meta.phases {
        if let Some(model) = &phase.model {
            if !models.contains(model) {
                models.push(model.clone());
            }
        }
    }
    Ok(CheckedScript { meta, body, profiles, models, warnings })
}

#[cfg(test)]
pub(super) const OPTION_CASES: &[(usize, &str, &[&str], &[&str], bool)] = &[
    (1, r#"return {account:'invoice-001'}"#, &[], &[], false),
    (2, r#"agent('x', {account:'A'})"#, &["A"], &[], false),
    (3, r#"agent('x', {'account':'A'})"#, &["A"], &[], false),
    (4, r#"agent('x', {"profile":'B'})"#, &["B"], &[], false),
    (5, r#"agent(foo(1,2), {schema:{account:'C'}, profile:'B',model:'M'})"#, &["B"], &["M"], false),
    (6, r#"const opts={profile:'B'}; return await agent('x',opts)"#, &[], &[], true),
    (7, r#"const opts={profile:'B'}; return await agent('x',{...opts})"#, &[], &[], true),
    (8, r#"const opts={account:'A'}; return await agent('x',{...opts,account:'C'})"#, &[], &[], true),
    (9, r#"agent('x',{...{profile:'B'}})"#, &[], &[], true),
    (10, r#"/*agent('x',{account:'A'})*/ //profile:'B'
 return 1"#, &[], &[], false),
    (11, r#"agent(/*,*/ foo(1,2), (({ /*foo*/account: /*bar*/'A', /* profile:'B' */})))"#, &["A"], &[], false),
    (12, r#"data.agent('x',{account:'A'})"#, &[], &[], false),
    (13, r#"return await agent('x',{account:'A'+'B'})"#, &[], &[], true),
    (14, r#"return await agent('x',{account:`A`})"#, &[], &[], true),
    (15, r#"return await agent('x',{account:`A${42}`})"#, &[], &[], true),
    (16, r#"return await agent('x',{account:('A')})"#, &[], &[], true),
    (17, r#"const x=/agent('x',{account:'A'})/; return true"#, &[], &[], true),
    (18, r#"return await agent('x'.replace(/[,)]/g,''),{profile:'B'})"#, &[], &[], true),
    (19, r#"return await agent('x',{account:'A',profile:'B'})"#, &[], &[], true),
    (20, r#"const account='A'; return await agent('x',{account})"#, &[], &[], true),
    (21, r#"return agent('x', {account:'A',schema:{properties:{model:'MM'}}})"#, &["A"], &[], false),
    (22, r#"const opts={profile:'B'};return await agent('x',{...opts,model:'M'})"#, &[], &[], true),
    (23, r#"return await agent('x', {profile:'B', label:'ok'})"#, &["B"], &[], false),
    (24, r#"return {data: {account:'invoice', model:'order'}}"#, &[], &[], false),
    (25, r#"return await agent('x', {account: 'A', ...{account:'B'}})"#, &[], &[], true),
    (26, r#"return await agent('x'.replace(/[,)]/g,''),{account:'B'})"#, &[], &[], true),
    (27, "return agent(String(6 / 2), {account:'A'})", &[], &[], true),
    (28, "return `text ${await agent('x', {account:'A'})}`", &[], &[], true),
    (29, "return `agent('x', {account:'A'})`", &[], &[], true),
];

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: &str = "// leading comment\nexport const meta = {\n  name: 'review',\n  description: \"Review things\",\n  phases: [{ title: 'Find', detail: 'look' }, { title: 'Judge' }],\n}\nphase('Find')\nconst r = await agent('find bugs', { profile: 'kimi', model: 'k2' })\nreturn r\n";

    #[test]
    fn good_script_passes_with_meta_and_literals() {
        let checked = check(GOOD).unwrap();
        assert_eq!(checked.meta.name, "review");
        assert_eq!(checked.meta.phases.len(), 2);
        assert_eq!(checked.profiles, vec!["kimi".to_string()]);
        assert_eq!(checked.models, vec!["k2".to_string()]);
        assert_eq!(checked.warnings.len(), 1, "{:?}", checked.warnings);
        assert!(checked.warnings[0].message.contains("Judge"));
        assert!(checked.body.starts_with(BODY_PREFIX));
        assert!(!checked.body.contains("export const"));
    }

    #[test]
    fn only_top_level_options_of_agent_calls_go_on_the_approval_card() {
        let checked = check(r#"
            export const meta = { name: "facts", description: "facts" }
            const invoice = {account: 'invoice-001', model: 'item'}
            other.agent('ignore', {account: 'customer'})
            // agent('ignored', {profile: 'comment'})
            await agent(format(invoice, [1, 2]), {
                schema: {properties: {account: 'data', profile: 'data', model: 'data'}},
                'account': 'A', "model": 'm',
            })
            await agent('second', ({"profile": 'B'}))
            await agent('dynamic', {account: 'prefix' + args.suffix})
            return {profile: 'customer', account: 'invoice-002'}
        "#).unwrap();
        assert_eq!(checked.profiles, ["A", "B"]);
        assert_eq!(checked.models, ["m"]);
    }

    #[test]
    fn javascript_option_syntax_and_business_data() {
        for &(id, body, accounts, models, dynamic) in OPTION_CASES {
            let script = format!("export const meta = {{name:'probe',description:'probe'}}\n{body}");
            let checked = check(&script).unwrap();
            assert_eq!(literal_options(body).dynamic, dynamic, "case {id}: {body}");
            assert_eq!(checked.profiles, accounts, "case {id}: {body}");
            assert_eq!(checked.models, models, "case {id}: {body}");
        }
    }

    #[test]
    fn meta_must_come_first_and_be_pure() {
        let missing = check("const x = 1\n").unwrap_err();
        assert!(missing[0].message.contains("must begin with"), "{missing:?}");
        let call = check("export const meta = { name: String(1), description: 'd' }\n").unwrap_err();
        assert!(call[0].message.contains("pure literal"), "{call:?}");
        let spread = check("export const meta = { ...base, description: 'd' }\n").unwrap_err();
        assert!(spread[0].message.contains("spread"), "{spread:?}");
        let template = check("export const meta = { name: `a${b}`, description: 'd' }\n").unwrap_err();
        assert!(template[0].message.contains("template"), "{template:?}");
        let shorthand = check("export const meta = { name, description: 'd' }\n").unwrap_err();
        assert!(shorthand[0].message.contains("shorthand"), "{shorthand:?}");
        let no_desc = check("export const meta = { name: 'a' }\n").unwrap_err();
        assert!(no_desc[0].message.contains("description"), "{no_desc:?}");
    }

    #[test]
    fn syntax_errors_carry_line_and_column() {
        let errors = check("export const meta = { name: 'a', description: 'd' }\nconst x = 1\nlet y = ;\n").unwrap_err();
        assert_eq!(errors[0].line, 3, "{errors:?}");
        assert!(errors[0].render("draft.js").starts_with("draft.js:L3:C"), "{}", errors[0].render("draft.js"));
        // TypeScript annotations are not JavaScript.
        let ts = check("export const meta = { name: 'a', description: 'd' }\nconst xs: string[] = []\n").unwrap_err();
        assert_eq!(ts[0].line, 2, "{ts:?}");
    }
}
