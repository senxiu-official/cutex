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
    refresh_from(
        layout,
        keys,
        Source::parse(crate::upgrade::source::DEFAULT_SOURCE)?,
    )
}

pub(in crate::components) fn refresh_from(
    layout: &Layout,
    keys: &[PublicKey],
    source: Source,
) -> anyhow::Result<Snapshot> {
    ensure!(
        super::super::kit_layout::managed(layout, keys),
        "component index requires a managed install"
    );
    let bytes = source.fetch("channel-components", "index.json", MAX_INDEX)?;
    let signature =
        String::from_utf8(source.fetch("channel-components", "index.json.minisig", 16 * 1024)?)?;
    verify_text(keys, &bytes, &signature)
        .map_err(|e| upgrade_error(409, "component_index_unverified", format!("{e:#}")))?;
    let index = Index::parse(&bytes)?;
    // Production's first public snapshot retained the older logical channel
    // label. The trusted endpoint is fixed independently of the label.
    ensure!(
        matches!(index.channel.as_str(), "public-stable" | "private-r269"),
        "unexpected public component channel"
    );
    accept(layout, keys, &index.channel, &bytes, &signature)?;
    Ok(Snapshot {
        base: layout.base.clone(),
        channel: index.channel,
        sequence: index.sequence,
        digest: sha256_hex(&bytes),
        source,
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
    pub(crate) fn catalog(&self, layout: &Layout, keys: &[PublicKey]) -> anyhow::Result<Catalog> {
        ensure!(
            self.base == layout.base,
            "public component snapshot belongs to another install"
        );
        let state = read_state(layout)?;
        let record = state
            .channels
            .get(&self.channel)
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
