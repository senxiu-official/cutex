//! Owner-controlled settings for the PA operations added in the first batch.

use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::{project_admin::VerifiedCaller, require, Assistant, Store};

pub const FEATURE: &str = "pa-parity-v1";

// Both readers use the same known keys. Only stored rows can omit keys
// or carry settings introduced by a newer version.
macro_rules! settings {
    ($($field:ident: $new_default:literal,)+) => {
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        pub struct Settings {
            $(pub $field: bool,)+
        }

        impl Default for Settings {
            fn default() -> Self {
                Self { $($field: $new_default,)+ }
            }
        }

        #[cfg(test)]
        impl Settings {
            pub(super) fn disabled() -> Self {
                Self { $($field: false,)+ }
            }
        }

        pub(super) fn read_stored<'de, D>(deserializer: D) -> Result<Settings, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            #[derive(Default, Deserialize)]
            #[serde(default, rename_all = "camelCase")]
            struct StoredSettings {
                $($field: bool,)+
            }

            let stored = StoredSettings::deserialize(deserializer)?;
            Ok(Settings { $($field: stored.$field,)+ })
        }
    };
}

settings! {
    member_contact: true,
    member_runtime: false,
    member_pause: false,
    member_settings: false,
    member_rename: false,
    agenda_read: true,
    agenda_write: false,
    memo_read: true,
    memo_write: false,
    schedule_read: true,
    schedule_write: false,
    upgrade_read: false,
}

impl Settings {
    pub(crate) fn require(&self, key: &str) -> Result<()> {
        let enabled = match key {
            "memberContact" => self.member_contact,
            "memberRuntime" => self.member_runtime,
            "memberPause" => self.member_pause,
            "memberSettings" => self.member_settings,
            "memberRename" => self.member_rename,
            "agendaRead" => self.agenda_read,
            "agendaWrite" => self.agenda_write,
            "memoRead" => self.memo_read,
            "memoWrite" => self.memo_write,
            "scheduleRead" => self.schedule_read,
            "scheduleWrite" => self.schedule_write,
            "upgradeRead" => self.upgrade_read,
            _ => false,
        };
        require(enabled, "assistant_capability_disabled")
    }
}

pub fn require_enabled(store: &Store, caller: &VerifiedCaller, key: &str) -> Result<Assistant> {
    store.read_grant(|grant| grant.require(caller, key))
}
