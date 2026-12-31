use std::{
    collections::{BTreeMap, HashSet},
    fs::{File, OpenOptions},
    io::{self, Read},
    net::TcpStream,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::http::server::{SimpleHttpRequest, write_json_response};

pub(super) const PATH: &str = "/v2/text-rewrite/templates";
const GLOBAL_ROUTE_PATH: &str = "/v2/text-rewrite/route";
pub(super) const FILE: &str = "text-rewrite-templates.json";
pub(super) const GRAMMAR_CORRECTION: &str = "grammar-correction-v1";
const LEGACY_CORRECTION: &str = "grammar-learning-v1";
const LEGACY_IDS: [&str; 2] = [super::TEMPLATE, LEGACY_CORRECTION];
const CATALOG_VERSION: u8 = 2;
const MAX_CUSTOM: usize = 32;
const MAX_NAME: usize = 64;
const LEGACY_MAX_NAME: usize = 80;
const MAX_PROMPT: usize = 16 * 1024;
const MAX_STORE: u64 = 2 * 1024 * 1024;
const MAX_BODY: usize = 128 * 1024;

const GRAMMAR_PROMPT: &str = r#"Correct the text. Fix grammar, spelling, typos, punctuation and clearly wrong or unnatural wording.
Keep each part in its original language, including foreign terms, names and jargon. Never translate.
Make the smallest necessary edits. Leave correct passages as they are. Preserve meaning, tone, formality, order and formatting. Add or remove no information.
Leave protected spans unchanged, including code, commands, paths, links, identifiers and quoted text.
Keep the writer's spelling and punctuation conventions. Leave intentional fragments, emoji and casual language alone. If unsure, leave it.
Return the corrections and no suggestions. If nothing needs fixing, return no changes."#;

const LEGACY_ENHANCE_PROMPT: &str = r#"Turn the draft into a clear prompt another AI agent can act on, while preserving its intent and scope.
Keep each part in its original language and keep the language mix. Never translate.
Keep requests as requests. Do not answer them or add work the owner did not ask for.
Keep the result about as short as the draft allows. Add no role-play preamble. Use headings or lists only when the draft has several parts.
Never invent facts such as names, paths, hosts, versions, numbers or deadlines.
Use the owner's follow-up answers as facts and write them in the draft's language.
Offer at most five suggestions. Do not repeat what the draft already says.
- needsInput=true for a fact or choice only the owner can supply, including risky choices such as deleting data. Phrase it as a short question.
- needsInput=false for an addition you can write yourself, such as output format, acceptance criteria or constraints implied by the draft. Phrase it as the addition itself."#;

const LEGACY_CORRECTION_PROMPT: &str = r#"The owner is learning the non-Chinese languages in this draft. Correct each non-Chinese passage in its own language, including when French and English are mixed.
Make only fixes required by grammar or spelling. Keep the author's words, tone, register and sentence structure. Do not polish style. Leave acceptable informal usage alone, including a missing final period, lowercase chat style, contractions, colloquial elision such as "j'sais pas", or a dropped "ne".
Check each sentence for:
- verb tense and mood, including conditional versus imperfect for a hypothetical, si + imparfait for an unreal present condition, and the subjunctive after avant que, bien que, pour que or il faut que;
- subject–verb and adjective agreement, past participle agreement with être or with a preceding direct object where required, and the gender of articles and determiners (cet/cette), including with borrowed English nouns;
- accents, elision and contractions (même, à/a, où/ou, qu'il, du/au);
- in English: subject–verb agreement, articles, verb forms, and prepositions such as since versus for.
Check grammar as well as spelling.
When the right form depends on meaning, apply the most likely reading and explain when another one fits. An alternative may equal the original, meaning "keep it if …". Offer a wider span only where the alternate reading requires changing other words.
For example, "je pense que je pouvais apprendre" with no past-time cue → "pourrais" (mood). Offer "pouvais" when the author means a real past ability.
Explain each fix in a single sentence in the UI language. Name the rule and give the specific reason in this sentence. Quote foreign word forms unchanged.
Leave foreign words embedded in a Chinese sentence alone unless the word itself is misspelled. They follow the Chinese sentence's grammar.
Never change code, identifiers, commands, file names, versions or product names, even when unquoted (snake_case, camelCase, --flag, name.ext, a::b)."#;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Kind {
    Enhance,
    Correction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum ProfileKind {
    Profile,
    FeatureProfile,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Profile {
    pub kind: ProfileKind,
    pub profile_id: String,
    pub model: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "mode", rename_all = "camelCase", deny_unknown_fields)]
pub(super) enum Route {
    Agent {
        model: Option<String>,
        #[serde(default)]
        fallback: Vec<Profile>,
    },
    Profiles {
        candidates: Vec<Profile>,
    },
}

impl Default for Route {
    fn default() -> Self {
        Self::Agent {
            model: None,
            fallback: Vec::new(),
        }
    }
}

fn valid_model(value: Option<&str>) -> bool {
    value.is_none_or(|model| {
        !model.is_empty()
            && model.len() <= 256
            && !model.starts_with('-')
            && !model.chars().any(|c| c.is_control() || c.is_whitespace())
    })
}

impl Route {
    fn is_default(&self) -> bool {
        matches!(self, Self::Agent { model: None, fallback } if fallback.is_empty())
    }

    fn valid(&self) -> bool {
        let (limit, list) = match self {
            Self::Agent { model, fallback } if valid_model(model.as_deref()) => (3, fallback),
            Self::Profiles { candidates } if !candidates.is_empty() => (4, candidates),
            _ => return false,
        };
        let mut ids = HashSet::new();
        list.len() <= limit
            && list.iter().all(|profile| {
                let id = profile.profile_id.as_str();
                let feature = super::super::feature_profiles::is_reserved(id);
                !id.is_empty()
                    && id.len() <= 256
                    && !id.chars().any(|c| c.is_whitespace() || c.is_control())
                    && (profile.kind == ProfileKind::FeatureProfile) == feature
                    && valid_model(profile.model.as_deref())
                    && ids.insert(id)
            })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Custom {
    kind: Kind,
    name: String,
    prompt: String,
    route: Option<Route>,
}

impl Custom {
    fn valid(&self) -> bool {
        !self.name.trim().is_empty()
            && self.name.chars().count() <= LEGACY_MAX_NAME
            && !self.name.chars().any(char::is_control)
            && !self.prompt.trim().is_empty()
            && self.prompt.len() <= MAX_PROMPT
            && !self
                .prompt
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
            && self.route.as_ref().is_none_or(Route::valid)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Patch {
    name: Option<String>,
    prompt: Option<String>,
    route: Option<Route>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Catalog {
    #[serde(default)]
    schema_version: Option<u8>,
    #[serde(default)]
    global_route: Route,
    built_in_routes: BTreeMap<String, Route>,
    custom: BTreeMap<String, Custom>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Template {
    id: String,
    built_in: bool,
    pub kind: Kind,
    name: String,
    pub prompt: String,
    pub route: Route,
    route_override: Option<Route>,
}

fn legacy_builtin(id: &str) -> Option<(&'static str, Kind, &'static str)> {
    match id {
        super::TEMPLATE => Some(("提示词增强", Kind::Enhance, LEGACY_ENHANCE_PROMPT)),
        LEGACY_CORRECTION => Some(("纠错学习", Kind::Correction, LEGACY_CORRECTION_PROMPT)),
        _ => None,
    }
}

fn custom_id(id: &str) -> bool {
    id.strip_prefix("rt-").is_some_and(|suffix| {
        Uuid::parse_str(suffix).is_ok_and(|parsed| parsed.to_string() == suffix)
    })
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            schema_version: Some(CATALOG_VERSION),
            global_route: Route::default(),
            built_in_routes: BTreeMap::new(),
            custom: BTreeMap::new(),
        }
    }
}

impl Catalog {
    fn load_disk(path: &Path) -> anyhow::Result<Option<Self>> {
        let mut reader = match File::open(path) {
            Ok(file) => file.take(MAX_STORE + 1),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        anyhow::ensure!(bytes.len() as u64 <= MAX_STORE, "rewrite catalog size");
        let value: Self = serde_json::from_slice(&bytes)
            .map_err(|_| anyhow::anyhow!("rewrite catalog format"))?;
        let legacy = value.schema_version.is_none();
        anyhow::ensure!(
            (legacy || value.schema_version == Some(CATALOG_VERSION))
                && value.global_route.valid()
                && value.regular_custom_count() <= MAX_CUSTOM
                && value.custom.iter().all(|(id, custom)| {
                    (custom_id(id) || (!legacy && LEGACY_IDS.contains(&id.as_str())))
                        && custom.valid()
                })
                && value.built_in_routes.iter().all(|(id, route)| {
                    let known_id = if legacy {
                        LEGACY_IDS.contains(&id.as_str())
                    } else {
                        id == GRAMMAR_CORRECTION
                    };
                    known_id && route.valid()
                }),
            "invalid rewrite catalog"
        );
        Ok(Some(value))
    }

    fn open(path: &Path) -> anyhow::Result<Self> {
        Self::open_with_predecessor(path, super::managed_r297_predecessor)
    }

    fn open_with_predecessor(
        path: &Path,
        upgrading_r297: impl FnOnce() -> bool,
    ) -> anyhow::Result<Self> {
        match Self::load_disk(path)? {
            Some(catalog) if catalog.schema_version.is_some() => Ok(catalog),
            None if !upgrading_r297() => Ok(Self::default()),
            stored => {
                let _lock = lock(path)?;
                Self::open_locked(path, stored.is_none()).map(|(catalog, _)| catalog)
            }
        }
    }

    fn open_locked(path: &Path, upgrading_r297: bool) -> anyhow::Result<(Self, bool)> {
        let stored = Self::load_disk(path)?;
        let migrate = stored
            .as_ref()
            .map_or(upgrading_r297, |value| value.schema_version.is_none());
        let mut catalog = stored.unwrap_or_default();
        if migrate {
            for id in LEGACY_IDS {
                let (name, kind, prompt) = legacy_builtin(id).expect("registered legacy builtin");
                let route = catalog
                    .built_in_routes
                    .remove(id)
                    .filter(|route| !route.is_default());
                catalog.custom.insert(
                    id.into(),
                    Custom {
                        name: name.into(),
                        kind,
                        prompt: prompt.into(),
                        route,
                    },
                );
            }
            for row in catalog.custom.values_mut() {
                if row.route.as_ref().is_some_and(Route::is_default) {
                    row.route = None;
                }
            }
            catalog.schema_version = Some(CATALOG_VERSION);
            catalog.save(path)?;
        }
        Ok((catalog, migrate))
    }

    fn open_for_write(path: &Path) -> anyhow::Result<Self> {
        let upgrading_r297 = !path.try_exists()? && super::managed_r297_predecessor();
        Self::open_locked(path, upgrading_r297).map(|(catalog, _)| catalog)
    }

    fn save(&self, path: &Path) -> anyhow::Result<()> {
        crate::config::atomic::write_private_pretty_json_atomic(path, self, "rewrite templates")
    }

    fn regular_custom_count(&self) -> usize {
        self.custom.keys().filter(|id| custom_id(id)).count()
    }

    fn template(&self, id: &str) -> Option<Template> {
        if id == GRAMMAR_CORRECTION {
            return Some(Template {
                id: id.into(),
                built_in: true,
                kind: Kind::Correction,
                name: "语法纠错".into(),
                prompt: GRAMMAR_PROMPT.into(),
                route: self
                    .built_in_routes
                    .get(id)
                    .unwrap_or(&self.global_route)
                    .clone(),
                route_override: self.built_in_routes.get(id).cloned(),
            });
        }
        let item = self.custom.get(id)?;
        Some(Template {
            id: id.into(),
            built_in: false,
            kind: item.kind,
            name: item.name.clone(),
            prompt: item.prompt.clone(),
            route: item.route.as_ref().unwrap_or(&self.global_route).clone(),
            route_override: item.route.clone(),
        })
    }
}

fn path() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::config_dir()?.join(FILE))
}

pub(super) fn load(id: &str) -> anyhow::Result<Option<Template>> {
    Ok(Catalog::open(&path()?)?.template(id))
}

pub(super) fn import_r297_builtins() -> anyhow::Result<bool> {
    let path = path()?;
    let _lock = lock(&path)?;
    Catalog::open_locked(&path, true).map(|(_, migrated)| migrated)
}

pub(super) fn preflight_r297_export(home: &Path) -> anyhow::Result<()> {
    Catalog::load_disk(&home.join(FILE)).map(|_| ())
}

pub(super) fn export_r297(home: &Path, displaced: &Path) -> anyhow::Result<bool> {
    let path = home.join(FILE);
    if !path.try_exists()? {
        return Ok(false);
    }
    let _lock = lock(&path)?;
    let Some(catalog) = Catalog::load_disk(&path)? else {
        return Ok(false);
    };
    if catalog.schema_version.is_none() {
        return Ok(false);
    }

    // Keep the newer catalog alongside the rollback copy: r297 cannot express
    // edits to the former built-ins or a route for the new grammar template.
    let saved = displaced.join(FILE);
    crate::management::client_tokens::ensure_private_dir(displaced)?;
    if !saved.try_exists()? {
        crate::config::atomic::write_private_bytes_atomic(&saved, &std::fs::read(&path)?)?;
    }
    let routes: BTreeMap<_, _> = LEGACY_IDS
        .into_iter()
        .map(|id| {
            let route = catalog.custom.get(id).and_then(|row| row.route.as_ref());
            (id, route.cloned().unwrap_or_default())
        })
        .collect();
    let custom: BTreeMap<_, _> = catalog
        .custom
        .iter()
        .filter(|(id, _)| custom_id(id))
        .map(|(id, row)| {
            (
                id,
                json!({"name":row.name,"kind":row.kind,"prompt":row.prompt,
                                    "route":row.route.as_ref().unwrap_or(&catalog.global_route)}),
            )
        })
        .collect();
    crate::config::atomic::write_private_pretty_json_atomic(
        &path,
        &json!({"builtInRoutes":routes,"custom":custom}),
        "r297 rewrite templates",
    )?;
    Ok(true)
}

impl Template {
    pub(super) fn general_grammar(&self) -> bool {
        self.id == GRAMMAR_CORRECTION
    }
}

pub(super) fn is_path(path: &str) -> bool {
    path == GLOBAL_ROUTE_PATH
        || path == PATH
        || path
            .strip_prefix(PATH)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

#[derive(Clone, Copy)]
enum Error {
    Invalid,
    NameTooLong,
    PromptTooLong,
    Capacity,
    Missing,
    ReadOnly,
    Storage,
}

impl Error {
    fn storage<T>(outcome: anyhow::Result<T>) -> Result<T, Self> {
        outcome.map_err(|_| Self::Storage)
    }
}

fn lock(path: &Path) -> anyhow::Result<File> {
    let root = path.parent().expect("configured catalog directory");
    crate::management::client_tokens::ensure_private_dir(root)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(".text-rewrite-templates.lock"))?;
    fs2::FileExt::lock_exclusive(&file)?;
    Ok(file)
}

fn check_lengths(name: Option<&str>, prompt: Option<&str>) -> Result<(), Error> {
    if name.is_some_and(|name| name.chars().count() > MAX_NAME) {
        return Err(Error::NameTooLong);
    }
    if prompt.is_some_and(|prompt| prompt.len() > MAX_PROMPT) {
        return Err(Error::PromptTooLong);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profiles::lifecycle::tests::TestHome;

    #[test]
    fn managed_runner_preserves_untouched_r297_templates_after_real_fixture_swap() {
        use crate::upgrade::{
            layout::{CUTEX_EXE, FACADE_EXE},
            manifest::{MigrationClass, Mode},
            runner::{self, Plan, fake::FakeHost},
            stage::fixtures::installed_layout,
            state::{PackageRun, Phase, RunKind},
        };
        use std::time::Duration;

        let home = TestHome::new();
        let layout = installed_layout("r297", 40);
        std::fs::create_dir_all(layout.bin_dir()).unwrap();
        let staged = layout.release_dir("r298");
        std::fs::create_dir_all(&staged).unwrap();
        for file in [CUTEX_EXE, FACADE_EXE] {
            std::fs::copy(layout.release_dir("r297").join(file), staged.join(file)).unwrap();
        }
        let mut host = FakeHost::new("r297");
        host.swap_layout = Some(layout.clone());
        let plan = Plan {
            to_release: "r298".into(),
            to_commit: None,
            mode: Mode::Reload,
            class: MigrationClass::RollbackSafe,
            migrations: Vec::new(),
            capabilities_added: Vec::new(),
            capabilities_removed: Vec::new(),
            package_run: PackageRun::None,
            max_wait: Duration::from_secs(60),
            ready_timeout: Duration::from_secs(60),
            run_dir: home.root().join("run"),
            selection_backup: None,
        };
        let path = home.root().join(FILE);
        assert!(!path.exists());
        let mut run = runner::new_run(RunKind::Apply, "r297", &plan);
        runner::apply(&mut run, &plan, &host).expect("apply managed fixture upgrade");
        assert_eq!(run.phase, Phase::Committed);
        let catalog =
            Catalog::open_with_predecessor(&path, || super::super::r297_predecessor(&layout))
                .unwrap();
        assert_eq!(
            catalog
                .custom
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["grammar-learning-v1", "prompt-enhance-v1"]
        );
        assert!(path.is_file());
        std::fs::remove_dir_all(layout.base).unwrap();
    }

    #[test]
    fn r297_rollback_exports_a_strict_legacy_catalog_and_keeps_the_newer_copy() {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Legacy {
            built_in_routes: BTreeMap<String, Value>,
            custom: BTreeMap<String, LegacyTemplate>,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyTemplate {
            name: String,
            prompt: String,
            kind: Kind,
            route: Route,
        }

        let home = TestHome::new();
        let path = home.root().join(FILE);
        let displaced = home.root().join("displaced");
        {
            let _lock = lock(&path).unwrap();
            Catalog::open_locked(&path, true).unwrap();
        }
        let global = json!({"mode":"agent","model":"global","fallback":[]});
        let override_route = json!({"mode":"agent","model":"custom","fallback":[]});
        assert!(
            global_route(
                &path,
                "PATCH",
                &serde_json::to_vec(&json!({"route":global})).unwrap()
            )
            .is_ok()
        );
        assert!(
            mutate(
                &path,
                "PATCH",
                Some(super::super::TEMPLATE),
                &serde_json::to_vec(
                    &json!({"route":override_route,"prompt":"Owner's different prompt"})
                )
                .unwrap()
            )
            .is_ok()
        );
        assert!(
            mutate(
                &path,
                "PATCH",
                Some(GRAMMAR_CORRECTION),
                &serde_json::to_vec(&json!({"route":override_route})).unwrap()
            )
            .is_ok()
        );
        let created = mutate(
            &path,
            "POST",
            None,
            br#"{"kind":"enhance","name":"Mine","prompt":"Mine"}"#,
        )
        .ok()
        .unwrap();
        let id = created["template"]["id"].as_str().unwrap();
        let before = std::fs::read(&path).unwrap();
        let backup = home.root().join("backup");
        crate::upgrade::backup::backup(home.root(), &backup).unwrap();
        assert_eq!(std::fs::read(backup.join("home").join(FILE)).unwrap(), before);
        let notes = crate::upgrade::older_stores::prepare(home.root(), &displaced, "r297").unwrap();
        assert_eq!(notes.len(), 1);
        assert_eq!(std::fs::read(displaced.join(FILE)).unwrap(), before);
        let legacy_bytes = std::fs::read(&path).unwrap();
        let result: Legacy = serde_json::from_slice(&legacy_bytes).unwrap();
        assert_eq!(result.built_in_routes.len(), 2);
        assert_eq!(
            result.built_in_routes[super::super::TEMPLATE],
            override_route
        );
        assert_eq!(
            result.built_in_routes[LEGACY_CORRECTION],
            serde_json::to_value(Route::default()).unwrap()
        );
        assert_eq!(result.custom.len(), 1);
        let row = &result.custom[id];
        assert_eq!(
            (&row.name[..], &row.prompt[..], row.kind),
            ("Mine", "Mine", Kind::Enhance)
        );
        assert_eq!(serde_json::to_value(&row.route).unwrap(), global);
        assert!(
            crate::upgrade::older_stores::prepare(home.root(), &displaced, "r297")
                .unwrap()
                .is_empty()
        );
        assert_eq!(std::fs::read(&path).unwrap(), legacy_bytes);
    }

    fn assert_migrated(catalog: &Catalog, id: &str, route: Value) {
        let (name, kind, prompt) = legacy_builtin(id).unwrap();
        let template = catalog.template(id).unwrap();
        assert!(!template.built_in);
        assert_eq!(template.name, name);
        assert_eq!(template.kind, kind);
        assert_eq!(template.prompt, prompt);
        assert_eq!(serde_json::to_value(&template.route).unwrap(), route);
        let expected_override = if route == serde_json::to_value(Route::default()).unwrap() {
            Value::Null
        } else {
            route
        };
        assert_eq!(
            serde_json::to_value(&template.route_override).unwrap(),
            expected_override
        );
    }

    #[test]
    fn fresh_catalog_writes_only_the_new_builtin_and_its_route() {
        let home = TestHome::new();
        let path = home.root().join(FILE);
        let catalog = Catalog::open(&path).unwrap();
        assert!(catalog.custom.is_empty());
        assert!(!path.exists());
        let patched = mutate(
            &path,
            "PATCH",
            Some(GRAMMAR_CORRECTION),
            br#"{"route":{"mode":"agent","model":"strong"}}"#,
        );
        assert!(patched.is_ok());
        let catalog = Catalog::open(&path).unwrap();
        let template = serde_json::to_value(catalog.template(GRAMMAR_CORRECTION).unwrap()).unwrap();
        assert_eq!(template["route"]["model"], "strong");
        assert!(catalog.custom.is_empty());
    }

    #[test]
    fn r297_upgrade_imports_both_untouched_builtins_once_even_without_a_file() {
        let home = TestHome::new();
        let path = home.root().join(FILE);
        {
            let _lock = lock(&path).unwrap();
            let (catalog, migrated) = Catalog::open_locked(&path, true).unwrap();
            assert!(migrated);
            let default_route = serde_json::to_value(Route::default()).unwrap();
            for id in LEGACY_IDS {
                assert_migrated(&catalog, id, default_route.clone());
            }
        }
        for id in LEGACY_IDS {
            assert!(mutate(&path, "DELETE", Some(id), b"").is_ok());
        }
        let _lock = lock(&path).unwrap();
        let (catalog, migrated) = Catalog::open_locked(&path, true).unwrap();
        assert!(!migrated);
        assert!(catalog.custom.is_empty());
    }

    #[test]
    fn existing_legacy_catalog_keeps_edited_routes_and_default_for_unedited_builtin() {
        let home = TestHome::new();
        let path = home.root().join(FILE);
        let route = json!({"mode":"agent","model":"chosen","fallback":[
            {"kind":"featureProfile","profileId":"fp-49059118-377e-4727-bd3e-6094bf403cdc","model":"backup"}
        ]});
        std::fs::write(
            &path,
            json!({
                "custom": {}, "builtInRoutes": { (super::super::TEMPLATE): route }
            })
            .to_string(),
        )
        .unwrap();
        let catalog = Catalog::open(&path).unwrap();
        assert_migrated(&catalog, super::super::TEMPLATE, route);
        assert_migrated(
            &catalog,
            LEGACY_CORRECTION,
            serde_json::to_value(Route::default()).unwrap(),
        );
        assert_eq!(
            Catalog::load_disk(&path).unwrap().unwrap().schema_version,
            Some(CATALOG_VERSION)
        );
    }

    #[test]
    fn r297_migration_needs_no_owner_template_slots() {
        let home = TestHome::new();
        let path = home.root().join(FILE);
        let create = json!({"kind":"correction","name":"Existing owner template","prompt":"Prompt","route":{"mode":"agent"}});
        let mut custom = BTreeMap::new();
        for index in 0..MAX_CUSTOM {
            custom.insert(
                format!("rt-{}", Uuid::from_u128(index as u128)),
                create.clone(),
            );
        }
        std::fs::write(
            &path,
            json!({"custom":custom,"builtInRoutes":{}}).to_string(),
        )
        .unwrap();
        let catalog = Catalog::open(&path).unwrap();
        assert_eq!(catalog.regular_custom_count(), MAX_CUSTOM);
        assert_eq!(catalog.custom.len(), MAX_CUSTOM + LEGACY_IDS.len());
        let body = create.to_string();
        assert!(matches!(
            mutate(&path, "POST", None, body.as_bytes()),
            Err(Error::Capacity)
        ));
        let first = format!("rt-{}", Uuid::from_u128(0));
        assert!(mutate(&path, "DELETE", Some(&first), b"").is_ok());
        assert!(mutate(&path, "POST", None, body.as_bytes()).is_ok());
    }
}

fn mutate(path: &Path, method: &str, id: Option<&str>, body: &[u8]) -> Result<Value, Error> {
    let _lock = Error::storage(lock(path))?;
    let mut catalog = Error::storage(Catalog::open_for_write(path))?;
    let result = match (method, id) {
        ("POST", None) => {
            let row: Custom = serde_json::from_slice(body).map_err(|_| Error::Invalid)?;
            check_lengths(Some(&row.name), Some(&row.prompt))?;
            if !row.valid() {
                return Err(Error::Invalid);
            }
            if catalog.regular_custom_count() >= MAX_CUSTOM {
                return Err(Error::Capacity);
            }
            let id = format!("rt-{}", Uuid::new_v4());
            catalog.custom.insert(id.clone(), row);
            json!({"contractVersion":2, "template":catalog.template(&id)})
        }
        ("PATCH", Some(id)) => {
            let raw: Value = serde_json::from_slice(body).map_err(|_| Error::Invalid)?;
            let fields = raw.as_object().ok_or(Error::Invalid)?;
            if fields.is_empty()
                || fields
                    .iter()
                    .any(|(key, value)| key != "route" && value.is_null())
            {
                return Err(Error::Invalid);
            }
            let has_route = fields.contains_key("route");
            let patch: Patch = serde_json::from_value(raw).map_err(|_| Error::Invalid)?;
            if patch.route.as_ref().is_some_and(|route| !route.valid()) {
                return Err(Error::Invalid);
            }
            if id == GRAMMAR_CORRECTION {
                if !has_route || patch.name.is_some() || patch.prompt.is_some() {
                    return Err(Error::ReadOnly);
                }
                if let Some(route) = patch.route {
                    catalog.built_in_routes.insert(id.into(), route);
                } else {
                    catalog.built_in_routes.remove(id);
                }
            } else {
                let row = catalog.custom.get_mut(id).ok_or(Error::Missing)?;
                check_lengths(patch.name.as_deref(), patch.prompt.as_deref())?;
                if let Some(name) = patch.name {
                    row.name = name;
                }
                if let Some(prompt) = patch.prompt {
                    row.prompt = prompt;
                }
                if has_route {
                    row.route = patch.route;
                }
                if !row.valid() {
                    return Err(Error::Invalid);
                }
            }
            json!({"contractVersion":2, "template":catalog.template(id)})
        }
        ("DELETE", Some(id)) => {
            if id == GRAMMAR_CORRECTION {
                return Err(Error::ReadOnly);
            }
            catalog.custom.remove(id).ok_or(Error::Missing)?;
            json!({"contractVersion":2, "deleted":true, "id":id})
        }
        _ => return Err(Error::Invalid),
    };
    Error::storage(catalog.save(path))?;
    Ok(result)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GlobalRoute {
    route: Route,
}

fn global_route(path: &Path, method: &str, body: &[u8]) -> Result<Value, Error> {
    let catalog = if method == "GET" {
        Error::storage(Catalog::open(path))?
    } else {
        let input: GlobalRoute = serde_json::from_slice(body).map_err(|_| Error::Invalid)?;
        if !input.route.valid() {
            return Err(Error::Invalid);
        }
        let _lock = Error::storage(lock(path))?;
        let mut catalog = Error::storage(Catalog::open_for_write(path))?;
        catalog.global_route = input.route;
        Error::storage(catalog.save(path))?;
        catalog
    };
    Ok(json!({"contractVersion":2,"route":catalog.global_route}))
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path_name: &str,
) -> anyhow::Result<()> {
    let id = path_name
        .strip_prefix(PATH)
        .and_then(|tail| tail.strip_prefix('/'));
    let method = request.method.as_str();
    let is_global = path_name == GLOBAL_ROUTE_PATH;
    let method_allowed = if is_global {
        matches!(method, "GET" | "PATCH")
    } else {
        matches!(
            (method, id),
            ("GET" | "POST", None) | ("PATCH" | "DELETE", Some(_))
        )
    };
    if !method_allowed {
        return super::fail(stream, 405, "Method Not Allowed", "method_not_allowed", &[]);
    }
    if request.body.len() > MAX_BODY {
        return super::fail(
            stream,
            413,
            "Payload Too Large",
            "rewrite_input_too_large",
            &[],
        );
    }
    let outcome = Error::storage(path()).and_then(|path| {
        if is_global {
            return global_route(&path, method, &request.body);
        }
        if method == "GET" {
            let catalog = Error::storage(Catalog::open(&path))?;
            let rows = std::iter::once(GRAMMAR_CORRECTION)
                .chain(catalog.custom.keys().map(String::as_str))
                .filter_map(|id| catalog.template(id))
                .collect::<Vec<_>>();
            return Ok(json!({"contractVersion":2, "templates":rows}));
        }
        if id.is_some_and(|id| {
            id != GRAMMAR_CORRECTION && !LEGACY_IDS.contains(&id) && !custom_id(id)
        }) {
            return Err(Error::Missing);
        }
        mutate(&path, method, id, &request.body)
    });
    match outcome {
        Ok(value) if method == "POST" => write_json_response(stream, 201, "Created", &value),
        Ok(value) => write_json_response(stream, 200, "OK", &value),
        Err(error) => {
            let (status, message, code) = match error {
                Error::Invalid => (400, "Invalid rewrite request", "invalid_rewrite_request"),
                Error::NameTooLong => (
                    400,
                    "Rewrite template name must be at most 64 characters",
                    "rewrite_template_name_too_long",
                ),
                Error::PromptTooLong => (
                    400,
                    "Rewrite template prompt must be at most 16 KiB in UTF-8",
                    "rewrite_template_prompt_too_long",
                ),
                Error::Capacity => (
                    409,
                    "The host already has 32 custom rewrite templates",
                    "rewrite_template_capacity",
                ),
                Error::Missing => (
                    404,
                    "Rewrite template not found",
                    "rewrite_template_not_found",
                ),
                Error::ReadOnly => (
                    409,
                    "Built-in rewrite template is read-only",
                    "rewrite_template_read_only",
                ),
                Error::Storage => (
                    503,
                    "Rewrite templates unavailable",
                    "rewrite_templates_unavailable",
                ),
            };
            super::fail(stream, status, message, code, &[])
        }
    }
}
