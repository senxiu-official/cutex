use std::io::Read;

use serde::{Deserialize, Serialize};

use super::*;

const CACHE_FILE: &str = "signed-manifest.json";
const CHANNEL_HEAD: &str = "verifiedChannelHead";
const MAX_SIGNATURE_BYTES: usize = 4096;

// Ordinary state readers may default an unreadable status record. A signed
// channel must retain its previous watermark or refuse to proceed.
pub(super) fn load_state(layout: &Layout) -> anyhow::Result<State> {
    let bytes = match std::fs::read(layout.state_path()) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(State::default()),
        Err(error) => return Err(error).context("read verified channel state"),
    };
    let state: State = serde_json::from_slice(&bytes).context("invalid verified channel state")?;
    ensure!(
        state.schema == super::super::state::STATE_SCHEMA,
        "unsupported verified channel state schema"
    );
    Ok(state)
}

pub(super) fn update_state<T>(
    layout: &Layout,
    update: impl FnOnce(&mut State) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let _lock = super::super::state::StateLock::acquire(layout)?;
    let mut state = load_state(layout)?;
    let result = update(&mut state);
    state.save(layout)?;
    result
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Head {
    release: String,
    sequence: u64,
    manifest_sha256: String,
    tag: String,
    upgrade_floor: Option<String>,
}

impl Head {
    pub(super) fn from_pointer(pointer: &ChannelPointer, upgrade_floor: Option<String>) -> Self {
        Self {
            release: pointer.release.clone(),
            sequence: pointer.sequence,
            manifest_sha256: pointer.manifest_sha256.clone(),
            tag: pointer.tag(),
            upgrade_floor,
        }
    }

    pub(super) fn verify_pointer(
        &self,
        state: &State,
        channel: &str,
        installed: &Installed,
    ) -> anyhow::Result<()> {
        let previous = load_head(state, channel)?;
        if self.sequence < installed.sequence
            || previous
                .as_ref()
                .is_some_and(|head| self.sequence < head.sequence)
        {
            return Err(upgrade_error(
                409,
                "channel_rollback",
                "signed channel sequence went backwards",
            ));
        }
        let installed_conflict =
            (self.sequence == installed.sequence) != (self.release == installed.release);
        let observed_conflict = previous.is_some_and(|head| {
            (self.sequence == head.sequence || self.release == head.release)
                && (self.sequence != head.sequence
                    || self.release != head.release
                    || self.manifest_sha256 != head.manifest_sha256
                    || self.tag != head.tag)
        });
        if installed_conflict || observed_conflict {
            return Err(conflict());
        }
        Ok(())
    }

    pub(super) fn record(
        self,
        state: &mut State,
        channel: &str,
        installed: &Installed,
    ) -> anyhow::Result<()> {
        self.verify_pointer(state, channel, installed)?;
        if load_head(state, channel)?.is_none_or(|previous| self.sequence > previous.sequence) {
            state
                .extra
                .insert(head_key(channel), serde_json::to_value(self)?);
        }
        Ok(())
    }
}

fn conflict() -> anyhow::Error {
    upgrade_error(
        409,
        "channel_sequence_conflict",
        "signed channel sequence identifies different content",
    )
}

fn head_key(channel: &str) -> String {
    format!("{CHANNEL_HEAD}:{channel}")
}

fn load_head(state: &State, channel: &str) -> anyhow::Result<Option<Head>> {
    state
        .extra
        .get(&head_key(channel))
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .context("invalid verified channel head")
}

pub(super) fn verify_stage(
    state: &State,
    channel: &str,
    manifest: &ReleaseManifest,
    sha256: &str,
) -> anyhow::Result<()> {
    let Some(head) = load_head(state, channel)? else {
        return Ok(());
    };
    let release = manifest.cutex.release.as_str();
    if (manifest.sequence == head.sequence || release == head.release)
        && (manifest.sequence != head.sequence
            || release != head.release
            || sha256 != head.manifest_sha256)
    {
        return Err(conflict());
    }
    if manifest.sequence < head.sequence && head.upgrade_floor.as_deref() != Some(release) {
        return Err(upgrade_error(
            409,
            "channel_rollback",
            "older staged release is not the signed channel head's upgrade floor",
        ));
    }
    Ok(())
}

pub(super) fn source_sha256(source: &Source) -> String {
    manifest::sha256_hex(source.display().as_bytes())
}

fn cache_path(layout: &Layout, source_hash: &str, channel: &str, release: &str) -> PathBuf {
    cache_dir(layout, release)
        .join(channel)
        .join(source_hash)
        .join(CACHE_FILE)
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CachedManifest {
    source_sha256: String,
    channel: String,
    release: String,
    manifest: String,
    signature: String,
}

pub(super) fn store_cache(
    layout: &Layout,
    source: &Source,
    channel: &str,
    release: &str,
    bytes: Vec<u8>,
    signature: String,
) -> anyhow::Result<()> {
    let source_sha256 = source_sha256(source);
    let path = cache_path(layout, &source_sha256, channel, release);
    let entry = CachedManifest {
        source_sha256,
        channel: channel.into(),
        release: release.into(),
        manifest: String::from_utf8(bytes).context("signed manifest is not UTF-8")?,
        signature,
    };
    crate::config::atomic::write_private_bytes_atomic(&path, &serde_json::to_vec(&entry)?)
}

fn read_bounded(path: &Path, limit: usize) -> anyhow::Result<Option<Vec<u8>>> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("read cached release manifest"),
    };
    let mut bytes = Vec::new();
    file.take((limit + 1) as u64).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= limit, "cached release document is too large");
    Ok(Some(bytes))
}

fn verify_cached(
    keys: &[PublicKey],
    channel: &str,
    release: &str,
    bytes: &[u8],
    signature: &str,
) -> anyhow::Result<ReleaseManifest> {
    super::super::minisign::verify_text(keys, bytes, signature).map_err(|error| {
        upgrade_error(
            502,
            "signature_invalid",
            format!("cached release manifest: {error:#}"),
        )
    })?;
    let parsed = ReleaseManifest::parse(bytes)?;
    parsed.validate(channel)?;
    ensure!(
        parsed.cutex.release == release,
        "cached manifest is for another release"
    );
    Ok(parsed)
}

pub(super) fn load_cache(
    layout: &Layout,
    source: &Source,
    keys: &[PublicKey],
    channel: &str,
    release: &str,
) -> anyhow::Result<Option<(ReleaseManifest, Vec<u8>, String)>> {
    let source_sha256 = source_sha256(source);
    let path = cache_path(layout, &source_sha256, channel, release);
    let max_cache_bytes = 2 * (manifest::MAX_DOCUMENT_BYTES + MAX_SIGNATURE_BYTES) + 1024;
    if let Some(bytes) = read_bounded(&path, max_cache_bytes)? {
        let entry: CachedManifest =
            serde_json::from_slice(&bytes).context("invalid cached release manifest")?;
        ensure!(
            entry.source_sha256 == source_sha256
                && entry.channel == channel
                && entry.release == release,
            "cached manifest belongs to another source, channel or release"
        );
        let bytes = entry.manifest.into_bytes();
        let parsed = verify_cached(keys, channel, release, &bytes, &entry.signature)?;
        return Ok(Some((parsed, bytes, entry.signature)));
    }

    // Older checkpoints did not bind the source. Verify them to distinguish a
    // corrupt checkpoint from a miss, but fetch again from the selected source.
    let legacy = cache_dir(layout, release);
    let bytes = read_bounded(&legacy.join(MANIFEST_FILE), manifest::MAX_DOCUMENT_BYTES)?;
    let signature = read_bounded(
        &legacy.join(format!("{MANIFEST_FILE}{SIGNATURE_SUFFIX}")),
        MAX_SIGNATURE_BYTES,
    )?;
    match (bytes, signature) {
        (None, None) => Ok(None),
        (Some(bytes), Some(signature)) => {
            let signature =
                std::str::from_utf8(&signature).context("cached signature is not text")?;
            verify_cached(keys, channel, release, &bytes, signature)?;
            Ok(None)
        }
        _ => anyhow::bail!("cached release manifest or signature is incomplete"),
    }
}
