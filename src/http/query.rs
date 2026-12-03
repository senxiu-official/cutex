//! Query-string helpers for the simple HTTP handlers used by cutex services.

pub fn query_value(path: &str, key: &str) -> Option<String> {
    let query = path.split_once('?')?.1;
    query.split('&').find_map(|part| {
        let (name, value) = part.split_once('=')?;
        (name == key).then(|| {
            // Decode form query values exactly once. Keep first-key and bare
            // key behavior; '+' is space, an encoded '%2B' stays a literal '+'.
            url::form_urlencoded::parse(format!("value={value}").as_bytes())
                .next().map(|(_, value)| value.into_owned()).unwrap_or_default()
        })
    })
}

pub fn query_has_key(path: &str, key: &str) -> bool {
    path.split_once('?')
        .map(|(_, query)| {
            query.split('&').any(|part| {
                part.split_once('=')
                    .map(|(name, _)| name == key)
                    .unwrap_or(false)
            })
        })
        .unwrap_or(false)
}

pub fn query_bool(path: &str, key: &str) -> bool {
    query_value(path, key)
        .as_deref()
        .is_some_and(|value| matches!(value, "1" | "true" | "yes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn form_values_decode_timezone_unicode_and_spaces_once() {
        assert_eq!(query_value("/?displayTimezone=Australia%2FSydney", "displayTimezone").as_deref(),Some("Australia/Sydney"));
        assert_eq!(query_value("/?displayTimezone=Etc%2FGMT%2B10", "displayTimezone").as_deref(),Some("Etc/GMT+10"));
        assert_eq!(query_value("/?q=%E4%B8%AD%E6%96%87+note", "q").as_deref(),Some("中文 note"));
        assert_eq!(query_value("/?q=%252F&q=second", "q").as_deref(),Some("%2F"));
        assert_eq!(query_value("/?q=&q=second", "q").as_deref(),Some(""));
        assert_eq!(query_value("/?q", "q"),None);
    }

    #[test]
    fn query_value_preserves_invalid_percent_escapes() {
        assert_eq!(query_value("/?q=alp%ha", "q").as_deref(), Some("alp%ha"));
        assert_eq!(query_value("/?q=alpha%", "q").as_deref(), Some("alpha%"));
    }

    #[test]
    fn query_has_key_distinguishes_explicit_false_from_missing() {
        assert!(query_has_key(
            "/api/agents?agent_id=a&all_hosts=false",
            "all_hosts"
        ));
        assert!(query_has_key(
            "/api/agents?agent_id=a&allHosts=0",
            "allHosts"
        ));
        assert!(!query_has_key("/api/agents?agent_id=a", "all_hosts"));
        assert!(!query_bool("/api/agents?all_hosts=false", "all_hosts"));
    }
}
