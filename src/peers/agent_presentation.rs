//! Display-only fields for an agent already visible in a paired directory.
use crate::profiles::{appearance, model::{CliKind, StoredAccount}, provider_category::{self, ProviderCategory}};
use serde::Serialize;
use serde_json::Value;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Presentation {
    #[serde(skip_serializing_if = "Option::is_none")]
    account_display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    badge_color: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_category: Option<&'static str>,
}

impl Presentation {
    pub(super) fn for_peer(
        peer: &super::store::Peer,
        account: &StoredAccount,
        appearance: Option<&appearance::Appearance>,
    ) -> Self {
        let mut view = Self::profile(account, appearance);
        // Legacy and ordinary pairings also default to the local owner binding.
        // Only a confirmed same-owner pairing permits sharing the account label.
        if peer.user_id != super::store::OWNER_USER_ID
            || !peer.owner_pair_confirmed
            || !peer.owner_pair_epoch.as_deref().is_some_and(|epoch| !epoch.trim().is_empty())
            || !peer.enabled
            || peer.pending_until.is_some()
            || matches!(peer.status.as_str(), "removedByPeer" | "identityChanged" | "versionMismatch")
        {
            view.account_display_name = None;
        }
        view
    }

    fn profile(account: &StoredAccount, appearance: Option<&appearance::Appearance>) -> Self {
        let old_provider = appearance::provider(account);
        let provider = provider_category::manual(account).unwrap_or_else(|| {
            if account.cli_kind == CliKind::Kimi { ProviderCategory::Kimi }
            else { ProviderCategory::from_legacy(old_provider) }
        });
        let color = match &account.options.style {
            Some(style) => style.fg.clone(),
            None => appearance.and_then(|settings| settings.provider_style(old_provider).fg),
        };
        let name = label(&account.name).filter(|name| {
            !name.eq_ignore_ascii_case(&account.id)
                && !account.email.as_deref().and_then(|email| email.split_once('@'))
                    .is_some_and(|(local, _)| name.eq_ignore_ascii_case(local))
        });
        Self { account_display_name: name, badge_color: color.as_deref().and_then(badge_color), provider_category: Some(provider.key()) }
    }

    pub(super) fn received(value: &Value) -> Option<Self> {
        let view = Self {
            account_display_name: value.get("accountDisplayName").and_then(Value::as_str).and_then(label),
            badge_color: value.get("badgeColor").and_then(Value::as_str).and_then(badge_color),
            provider_category: value.get("providerCategory").and_then(Value::as_str)
                .and_then(ProviderCategory::parse).map(ProviderCategory::key),
        };
        (view.account_display_name.is_some() || view.badge_color.is_some() || view.provider_category.is_some()).then_some(view)
    }
}

fn label(value: &str) -> Option<String> {
    let value = super::wire::sanitize_name(value);
    (!value.is_empty() && !value.contains(['@', '/', '\\']) && uuid::Uuid::parse_str(&value).is_err()).then_some(value)
}

fn badge_color(value: &str) -> Option<String> {
    let hex = value.strip_prefix('#')?;
    (hex.len() == 6 && hex.bytes().all(|b| b.is_ascii_hexdigit())).then(|| value.to_ascii_uppercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_known_display_values_survive_a_peer_directory_response() {
        let value = json!({"accountDisplayName":" A\nB ","badgeColor":"#abc123","providerCategory":"chatgpt",
            "id":"internal", "email":"owner@example.invalid","token":"fixture-secret","quota":99});
        assert_eq!(json!(Presentation::received(&value)), json!({
            "accountDisplayName":"A B", "badgeColor":"#ABC123", "providerCategory":"codex"
        }));
        assert!(Presentation::received(&json!({})).is_none());
        assert!(Presentation::received(&json!({"accountDisplayName":"owner@example.invalid", "badgeColor":"red", "providerCategory":"unknown"})).is_none());
    }

    #[test]
    fn only_confirmed_same_owner_peers_receive_the_account_name() {
        use crate::peers::store::Peer;

        let mut account: StoredAccount = serde_json::from_value(json!({
            "id":"internal-id", "name":"Studio North", "email":"owner@example.invalid", "plan_type":null
        })).unwrap();
        account.options.style = Some(appearance::TextStyle {
            fg: Some("#123456".into()), ..Default::default()
        });
        let mut peer = crate::peers::tests::peer();
        let export = |peer: &Peer| json!(Presentation::for_peer(peer, &account, None));
        let ordinary = export(&peer);
        assert!(ordinary.get("accountDisplayName").is_none());
        assert_eq!(ordinary["badgeColor"], "#123456");
        assert!(ordinary["providerCategory"].is_string());
        peer.owner_pair_epoch = Some("fixture-epoch".into());
        peer.owner_pair_confirmed = true;
        let mut own = ordinary.clone();
        own["accountDisplayName"] = json!("Studio North");
        assert_eq!(export(&peer), own);

        let cases: [(&str, fn(&mut Peer)); 10] = [
            ("unconfirmed", |p| p.owner_pair_confirmed = false),
            ("other user", |p| p.user_id = "other-user".into()),
            ("missing epoch", |p| p.owner_pair_epoch = None),
            ("empty epoch", |p| p.owner_pair_epoch = Some(String::new())),
            ("whitespace-only epoch", |p| p.owner_pair_epoch = Some(" \t\r\n\u{2003}".into())),
            ("disabled", |p| p.enabled = false),
            ("pending", |p| p.pending_until = Some("2099-01-01T00:00:00Z".into())),
            ("removed by peer", |p| p.status = "removedByPeer".into()),
            ("identity changed", |p| p.status = "identityChanged".into()),
            ("version mismatch", |p| p.status = "versionMismatch".into()),
        ];
        for (case, change) in cases {
            let mut restricted = peer.clone();
            change(&mut restricted);
            assert_eq!(export(&restricted), ordinary, "{case}");
        }
    }

    #[test]
    fn an_account_display_name_never_falls_back_to_login_or_internal_id() {
        let mut account: StoredAccount = serde_json::from_value(json!({
            "id":"internal-id", "name":"owner", "email":"owner@example.invalid", "plan_type":null
        })).unwrap();
        for name in ["owner", "owner@example.invalid", "internal-id", "4f043a25-65d2-4572-aa81-05727101f11f"] {
            account.name = name.into();
            assert_eq!(Presentation::profile(&account, None).account_display_name, None);
        }
        account.name = "Studio North".into();
        assert_eq!(Presentation::profile(&account, None).account_display_name.as_deref(), Some("Studio North"));
    }
}
