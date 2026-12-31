//! Translate recorded Linux identities once at the read boundary. Live
//! comparisons (including readback and the final checks before unlink) are
//! deliberately ordinary Eq, with the current device number still included.
use super::*;
use sha2::{Digest, Sha256};
use std::os::unix::{
    ffi::OsStrExt,
    fs::{MetadataExt, OpenOptionsExt},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum Stamp {
    // Pre-evidence receipts and filesystems without a durable witness.
    Exact([u64; 2]),
    Proven { pair: [u64; 2], witness: [u8; 32] },
}

pub(super) const HINT: &str = "Cannot prove CLI ownership. Restore the original mount and retry with the verified installation executable. If it is unavailable, preserve the receipts and links for manual review. Do not edit the recorded IDs.";

impl Stamp {
    fn pair(self) -> [u64; 2] {
        match self {
            Self::Exact(pair) | Self::Proven { pair, .. } => pair,
        }
    }

    // A missing old witness can be upgraded only on exact dev/ino. A
    // recorded witness must never disappear or change, even on the same dev.
    pub(super) fn observed(self, actual: Self) -> Self {
        match (self, actual) {
            (Self::Exact(pair), _) if pair == actual.pair() => actual,
            (
                Self::Proven { pair, witness },
                Self::Proven {
                    pair: now,
                    witness: live,
                },
            ) if pair[1] == now[1] && witness == live => actual,
            _ => self,
        }
    }
}

pub(super) fn stamp(path: &Path, seen: &fs::Metadata) -> Result<Stamp> {
    // Regular files are never aliases here. Keep raw IDs for observations
    // of foreign objects without trying to open them.
    if !seen.is_symlink() && !seen.is_dir() {
        return Ok(Stamp::Exact([seen.dev(), seen.ino()]));
    }
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    let (meta, dev, proof) = crate::config::identity::linux_object(&file)?;
    ensure!(
        meta.dev() == seen.dev()
            && meta.ino() == seen.ino()
            && meta.mode() == seen.mode()
            && meta.uid() == seen.uid()
            && meta.nlink() == seen.nlink()
            && meta.ctime() == seen.ctime()
            && meta.ctime_nsec() == seen.ctime_nsec(),
        "CLI object changed while identifying {}",
        path.display()
    );
    let pair = [dev, meta.ino()];
    let Some(proof) = proof else {
        return Ok(Stamp::Exact(pair));
    };
    let mut hash = Sha256::new();
    hash.update(b"tethys-une/cli-object/v1");
    hash.update(proof.as_bytes());
    hash.update((meta.mode() & libc::S_IFMT).to_le_bytes());
    // Short-command staging and publication are two names for the same
    // symlink in one bin. The marker separately binds its token and target.
    let location = if meta.is_symlink() {
        path.parent().context("missing CLI directory")?
    } else {
        path
    };
    hash.update(location.as_os_str().as_bytes());
    Ok(Stamp::Proven {
        pair,
        witness: hash.finalize().into(),
    })
}

pub(super) fn receipt(mut r: Receipt, base: Id, home: Id) -> Result<Receipt> {
    r.base = r.base.observed(base);
    r.home = r.home.observed(home);
    ensure!(r.base == base && r.home == home, "{HINT}");
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::Stamp::{Exact, Proven};

    #[test]
    fn cli_identity_never_uses_inode_alone_or_downgrades_a_witness() {
        let old = Proven {
            pair: [7, 12],
            witness: [1; 32],
        };
        let remount = Proven {
            pair: [8, 12],
            witness: [1; 32],
        };
        assert_ne!(old, remount);
        assert_eq!(old.observed(remount), remount);
        assert_eq!(Exact([7, 12]).observed(old), old);
        assert_ne!(Exact([7, 12]).observed(remount), remount);
        for other in [
            Exact([7, 12]),
            Exact([8, 12]),
            Proven {
                pair: [8, 12],
                witness: [2; 32],
            },
            Proven {
                pair: [7, 12],
                witness: [2; 32],
            },
            Proven {
                pair: [8, 13],
                witness: [1; 32],
            },
        ] {
            assert_ne!(old.observed(other), other);
        }
    }
}
