//! Preserve registry value kind, ordering, spacing and unrelated user edits.
//! Only a digest of the old value and presence bits enter the receipt.
use super::*;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Value {
    pub raw: String,
    pub expand: bool,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Delta {
    before: String,
    after: String,
    absent: bool,
    expand: bool,
}

fn fingerprint(value: Option<&Value>) -> Result<String> {
    Ok(sha256_hex(&serde_json::to_vec(&value)?))
}

fn equivalent(part: &str, bin: &str) -> bool {
    // Compare spellings only. Removal still requires the exact raw segment
    // we inserted, and fingerprints always cover the original registry text.
    let normalized = |s: &str| {
        let path = s
            .trim()
            .trim_matches('"')
            .trim_end_matches(['\\', '/'])
            .replace('/', "\\");
        crate::agent_management::strip_verbatim_prefix(&path)
    };
    normalized(part).eq_ignore_ascii_case(&normalized(bin))
}

pub(super) fn present(value: Option<&Value>, bin: &str) -> bool {
    value.is_some_and(|v| v.raw.split(';').any(|p| equivalent(p, bin)))
}

impl Delta {
    pub(super) fn plan(value: Option<&Value>, bin: &str) -> Result<Option<Self>> {
        ensure!(
            !bin.is_empty() && bin.trim() == bin && !bin.contains([';', '"', '%', '\0']),
            "invalid CLI PATH segment"
        );
        if present(value, bin) {
            return Ok(None);
        }
        let mut result = value.cloned().unwrap_or(Value {
            raw: String::new(),
            expand: true,
        });
        if !result.raw.is_empty() {
            result.raw.push(';');
        }
        result.raw.push_str(bin);
        ensure!(
            result.raw.encode_utf16().count() < 32767,
            "user PATH too long"
        );
        Ok(Some(Self {
            before: fingerprint(value)?,
            after: fingerprint(Some(&result))?,
            absent: value.is_none(),
            expand: result.expand,
        }))
    }

    pub(super) fn append(&self, value: Option<&Value>, bin: &str) -> Result<Value> {
        let current = fingerprint(value)?;
        if current == self.after {
            return value.cloned().context("missing CLI PATH");
        }
        ensure!(
            current == self.before,
            "user PATH changed before CLI switch"
        );
        let mut result = value.cloned().unwrap_or(Value {
            raw: String::new(),
            expand: self.expand,
        });
        if !result.raw.is_empty() {
            result.raw.push(';');
        }
        result.raw.push_str(bin);
        ensure!(
            fingerprint(Some(&result))? == self.after,
            "CLI PATH target changed"
        );
        Ok(result)
    }

    pub(super) fn remove(&self, value: Option<&Value>, bin: &str) -> Result<Option<Value>> {
        let Some(value) = value else {
            return Ok(None);
        };
        let mut parts: Vec<_> = value.raw.split(';').collect();
        let Some(index) = parts.iter().position(|p| *p == bin) else {
            return Ok(Some(value.clone()));
        };
        ensure!(
            parts.iter().filter(|p| equivalent(p, bin)).count() == 1,
            "ambiguous CLI PATH entry, leaving user PATH unchanged"
        );
        parts.remove(index);
        if parts.is_empty() && self.absent && self.expand == value.expand {
            return Ok(None);
        }
        Ok(Some(Value {
            raw: parts.join(";"),
            expand: value.expand,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_preserves_order_empty_items_type_and_user_edits() -> Result<()> {
        let bin = r"C:\程序 Files\bin";
        for raw in ["", "a;;b;", "%HOME%\\bin", "A; Z ;A"] {
            let value = Value {
                raw: raw.into(),
                expand: false,
            };
            let delta = Delta::plan(Some(&value), bin)?.unwrap();
            let appended = delta.append(Some(&value), bin)?;
            assert!(delta.append(Some(&appended), bin)? == appended);
            assert!(delta.remove(Some(&appended), bin)? == Some(value.clone()));
            let edited = Value {
                raw: format!("prefix;{};suffix", appended.raw),
                expand: true,
            };
            assert!(delta.append(Some(&edited), bin).is_err());
            let kept = delta.remove(Some(&edited), bin)?.unwrap();
            assert_eq!(
                kept.raw,
                if raw.is_empty() {
                    "prefix;suffix".into()
                } else {
                    format!("prefix;{raw};suffix")
                }
            );
            assert!(kept.expand);
            assert!(delta.remove(Some(&kept), bin)? == Some(kept));
        }
        let absent = Delta::plan(None, bin)?.unwrap();
        let installed = absent.append(None, bin)?;
        assert!(absent.remove(Some(&installed), bin)?.is_none());
        Ok(())
    }

    #[test]
    fn mixed_separators_do_not_duplicate_or_lose_the_owned_segment() -> Result<()> {
        for (bin, other) in [
            (r"C:\AppData/Local\App\bin", r"c:\appdata\local\app\BIN"),
            (r"\\?\C:\App\bin", "C:/App/bin"),
            (r"\\?\UNC\host\share\App\bin", r"\\host\share\App\bin"),
        ] {
            let delta = Delta::plan(None, bin)?.unwrap();
            let inserted = delta.append(None, bin)?;
            assert!(present(Some(&inserted), bin));
            assert!(delta.remove(Some(&inserted), bin)?.is_none());
            let edited = Value {
                raw: other.into(),
                expand: false,
            };
            assert!(Delta::plan(Some(&edited), bin)?.is_none());
            assert!(delta.remove(Some(&edited), bin)? == Some(edited));
            let duplicate = Value {
                raw: format!("{other};{bin}"),
                expand: true,
            };
            assert!(delta.remove(Some(&duplicate), bin).is_err());
        }
        Ok(())
    }

    #[test]
    fn existing_path_is_not_claimed_and_ambiguous_removal_is_refused() -> Result<()> {
        let bin = r"C:\App\bin";
        let existing = Value {
            raw: r#"x;"c:\app\BIN\";y"#.into(),
            expand: true,
        };
        assert!(Delta::plan(Some(&existing), bin)?.is_none());
        let duplicate = Value {
            raw: format!("{bin};other;{bin}"),
            expand: true,
        };
        let delta = Delta::plan(None, bin)?.unwrap();
        assert!(delta.remove(Some(&duplicate), bin).is_err());
        assert!(delta.remove(Some(&existing), bin)? == Some(existing));
        assert!(Delta::plan(None, "x;y").is_err());
        Ok(())
    }
}
