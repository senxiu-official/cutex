//! Test-only isolation for fixtures that deliberately write the old keys.
//! The caller holds the existing test environment lock or runs in a private
//! subprocess. Snapshot each spelling separately so restoration is lossless.
use std::ffi::OsString;

pub(super) struct Aliases(Vec<(String, Option<OsString>)>);

impl Aliases {
    pub(super) fn legacy_only(keys: &[&str]) -> Self {
        let mut saved = Vec::new();
        for key in keys {
            let [current, legacy] = cutex::config::env::names(key);
            assert_ne!(current, legacy);
            let prior = std::env::var_os(&current);
            std::env::remove_var(&current);
            saved.push((current, prior));
        }
        Self(saved)
    }
}

impl Drop for Aliases {
    fn drop(&mut self) {
        for (key, value) in self.0.drain(..).rev() {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}
