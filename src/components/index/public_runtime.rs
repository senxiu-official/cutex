//! Explicit public runtime setup. Keeps the host's existing offer policy and
//! its private kit selection intact while sharing the signed identity ledger.
use super::*;

#[derive(Clone, Debug)]
pub(crate) struct Snapshot {
    base: PathBuf,
    pub channel: String,
    pub sequence: u64,
    digest: String,
    source: Source,
}

pub(crate) fn refresh(layout: &Layout, keys: &[PublicKey]) -> anyhow::Result<Snapshot> {
    let source = public_source(layout)?;
    // Portable installs can lack the signed release cache. Bind the
    // manifest, index and asset requests to this one explicit public action.
    super::super::fetch_release_manifest_from(layout, keys, Some(&source))?;
    fetch_snapshot(layout, keys, &source, Acceptance::PublicRuntime)
}

// Explicit public setup is independent of private offer policies. It never
// grants a mirror or a kit the public reader's channel compatibility.
fn public_source(layout: &Layout) -> anyhow::Result<Source> {
    let bound = BoundPolicy::load(layout)?;
    if bound.source.is_official() {
        return Ok(bound.source);
    }
    Source::parse(crate::upgrade::source::DEFAULT_SOURCE)
}

/// Automatic fallback is narrower than an explicit public setup request.
/// Only a verified release missing the entire component can opt in. Never
/// substitute another source for a custom policy, missing platform or kit.
pub(super) fn fallback(
    layout: &Layout,
    keys: &[PublicKey],
    name: &str,
    version: Option<&str>,
    state: &State,
    bound: &BoundPolicy,
) -> anyhow::Result<Option<Resolved>> {
    if !official_policy(&bound.policy, &bound.source) {
        return Ok(None);
    }
    let channel = public_channel(state);
    let Some(record) = state.channels.get(channel) else {
        return Ok(None);
    };
    let catalog = Catalog {
        index: cached_record(layout, keys, channel, record)?,
        state: state.clone(),
        source: bound.source.clone(),
        digest: record.digest.clone(),
        key_id: record.key_id.clone(),
    };
    let Some(component) = catalog.component(name) else {
        return Ok(None);
    };
    let wanted = version
        .or(component.recommended.as_deref())
        .ok_or_else(|| {
            upgrade_error(
                409,
                "component_offer_changed",
                "no recommended public component version",
            )
        })?;
    catalog.resolve(name, wanted).map(Some)
}

/// Called before download only, never from GET or the final selection fence.
pub(in crate::components) fn ensure_fallback(
    layout: &Layout,
    keys: &[PublicKey],
    name: &str,
    bound: &BoundPolicy,
) -> anyhow::Result<()> {
    if !official_policy(&bound.policy, &bound.source) {
        return Ok(());
    }
    let Some(manifest) = super::super::release_manifest(layout, keys)? else {
        return Ok(());
    };
    if manifest.components.contains_key(name) {
        return Ok(());
    }
    let state = read_state(layout)?;
    if !state.channels.contains_key(public_channel(&state)) {
        // Automatic setup must keep the exact policy and URL, including
        // an explicit pin to the bridge repository.
        fetch_snapshot(
            layout,
            keys,
            &bound.source,
            Acceptance::Refresh(&bound.policy, &bound.source),
        )?;
    }
    Ok(())
}

#[cfg(test)]
pub(in crate::components) fn refresh_from(
    layout: &Layout,
    keys: &[PublicKey],
    source: Source,
) -> anyhow::Result<Snapshot> {
    fetch_snapshot(layout, keys, &source, Acceptance::PublicRuntime)
}

fn fetch_snapshot(
    layout: &Layout,
    keys: &[PublicKey],
    source: &Source,
    context: Acceptance<'_>,
) -> anyhow::Result<Snapshot> {
    ensure!(
        super::super::kit_layout::managed(layout, keys),
        "component index requires a managed install"
    );
    let bytes = source.fetch("channel-components", "index.json", MAX_INDEX)?;
    let signature =
        String::from_utf8(source.fetch("channel-components", "index.json.minisig", 16 * 1024)?)?;
    let accepted = accept_for(layout, keys, &bytes, &signature, context)?;
    Ok(Snapshot {
        base: layout.base.clone(),
        channel: accepted.channel,
        sequence: accepted.sequence,
        digest: sha256_hex(&bytes),
        source: source.clone(),
    })
}

pub(crate) struct Catalog {
    index: Index,
    state: State,
    source: Source,
    digest: String,
    key_id: String,
}

impl Snapshot {
    /// Rebuild only the locator. Both discovery and installation must still
    /// call catalog(), which verifies the bytes, signature and current ledger.
    pub(crate) fn cached(layout: &Layout) -> anyhow::Result<Option<Self>> {
        let state = read_state(layout)?;
        let channel = public_channel(&state);
        let Some(record) = state.channels.get(channel) else {
            return Ok(None);
        };
        Ok(Some(Self {
            base: layout.base.clone(),
            channel: channel.to_string(),
            sequence: record.sequence,
            digest: record.digest.clone(),
            source: public_source(layout)?,
        }))
    }

    pub(crate) fn catalog(&self, layout: &Layout, keys: &[PublicKey]) -> anyhow::Result<Catalog> {
        ensure!(
            self.base == layout.base,
            "public component snapshot belongs to another install"
        );
        let state = read_state(layout)?;
        let record = state
            .channels
            .get(public_channel(&state))
            .filter(|record| record.sequence == self.sequence && record.digest == self.digest)
            .ok_or_else(|| {
                upgrade_error(
                    409,
                    "component_offer_changed",
                    "refresh the public component index",
                )
            })?;
        let index = cached_record(layout, keys, &self.channel, record)?;
        let key_id = record.key_id.clone();
        Ok(Catalog {
            index,
            state,
            source: self.source.clone(),
            digest: self.digest.clone(),
            key_id,
        })
    }

    pub(crate) fn resolve(
        &self,
        layout: &Layout,
        keys: &[PublicKey],
        name: &str,
        version: &str,
    ) -> anyhow::Result<Resolved> {
        self.catalog(layout, keys)?.resolve(name, version)
    }
}

impl Catalog {
    pub(crate) fn component(&self, name: &str) -> Option<&super::super::index_model::Component> {
        self.index
            .components
            .iter()
            .find(|component| component.name == name)
    }

    pub(crate) fn resolve(&self, name: &str, version: &str) -> anyhow::Result<Resolved> {
        check_withdrawal(&self.state, name, version)?;
        let release = self
            .component(name)
            .and_then(|component| {
                component
                    .releases
                    .iter()
                    .find(|release| release.version == version)
            })
            .ok_or_else(|| {
                upgrade_error(
                    409,
                    "component_not_offered",
                    "this version is not in the verified public component index",
                )
            })?;
        if let Some(reason) = incompatible_reason(name, release) {
            return Err(upgrade_error(409, "component_incompatible", reason));
        }
        let platform = platform_key();
        let asset = &release.platforms[&platform];
        let offer = Offer {
            version: release.version.clone(),
            tag: release.asset_tag.clone(),
            artifact: Artifact {
                tag: Some(release.asset_tag.clone()),
                name: asset.name.clone(),
                sha256: asset.sha256.clone(),
                size: asset.size,
            },
        };
        Ok(Resolved {
            offer,
            provenance: json!({"kind":"componentIndex", "channel":self.index.channel,
            "sequence":self.index.sequence,"indexSha256":self.digest,"keyId":self.key_id,
            "name":name,"version":version,"platform":platform,"archiveSha256":asset.sha256}),
            release: Some(release.clone()),
            source: self.source.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upgrade::source::{DEFAULT_SOURCE, LEGACY_DEFAULT_SOURCE};

    #[test]
    fn bridge_explicit_public_setup_is_separate_from_automatic_fallback() {
        let layout = crate::upgrade::stage::fixtures::installed_layout("0.1.1", 50);
        for (kind, pinned, expected) in [
            ("componentIndex", LEGACY_DEFAULT_SOURCE, LEGACY_DEFAULT_SOURCE),
            ("componentIndex", "https://mirror.invalid", DEFAULT_SOURCE),
            ("releaseManifest", "https://github.com.invalid/senxiu-official/cutex/releases/download", DEFAULT_SOURCE),
            ("privateKit", &*layout.base.display().to_string(), DEFAULT_SOURCE),
        ] {
            let policy = Policy {
                source: Some(pinned.into()),
                policy: kind.into(),
                ..Policy::default()
            };
            policy.save(&layout).unwrap();
            assert_eq!(public_source(&layout).unwrap().display(), expected);
            let bound = BoundPolicy::load(&layout).unwrap();
            assert!(!official_policy(&bound.policy, &bound.source));
            ensure_fallback(&layout, &[], "not-in-manifest", &bound).unwrap();
            assert_eq!(Policy::load(&layout).unwrap(), policy);
        }
        std::fs::remove_dir_all(layout.base).unwrap();
    }
}
