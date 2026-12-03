//! Converts either managed ACP adapter's retry facts to the native error notice.
use super::protocol::RpcNotification;
use serde_json::{json, Value};

pub(super) const METHOD: &str = "cutex/acp/modelRetry";

pub(super) fn notification(
    input: &RpcNotification,
    backend: &str,
    thread_id: &str,
) -> Option<RpcNotification> {
    if !matches!(backend, "dsh" | "kimi") {
        return None;
    }
    let facts = input.params.as_ref()?;
    if facts["threadId"].as_str() != Some(thread_id) {
        return None;
    }
    let turn_id = facts["turnId"].as_str().filter(|id| !id.is_empty())?;
    let status = facts["status"].as_u64()?;
    if status != 429 && !(500..=599).contains(&status) {
        return None;
    }
    let attempt = facts["attempt"]
        .as_u64()
        .filter(|n| (1..=9999).contains(n))?;
    let message = match facts.get("max") {
        None | Some(Value::Null) => "Reconnecting...".to_string(),
        Some(max) => {
            let max = max.as_u64().filter(|n| (attempt..=9999).contains(n))?;
            format!("Reconnecting... {attempt}/{max}")
        }
    };
    let params = json!({
        "threadId": thread_id, "turnId": turn_id, "willRetry": true,
        "error": {
            "message": message, "codexErrorInfo": null,
            "additionalDetails": format!("HTTP status {status}")
        }
    });
    let raw = json!({"method": "error", "params": params});
    Some(RpcNotification {
        method: "error".into(),
        params: Some(params),
        raw,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_only_safe_retry_facts_from_the_bound_acp_thread() {
        let from = |params| RpcNotification {
            method: METHOD.into(),
            params: Some(params),
            raw: Value::Null,
        };
        let input = from(json!({
            "threadId": "facade", "turnId": "turn", "attempt": 2, "max": 5, "status": 429,
            "details": "a provider error body that must not reach the desktop"
        }));
        let notice = notification(&input, "dsh", "facade").unwrap();
        assert_eq!(
            notice.raw,
            json!({"method":"error","params":{
                "threadId":"facade","turnId":"turn","willRetry":true,
                "error":{"message":"Reconnecting... 2/5","codexErrorInfo":null,"additionalDetails":"HTTP status 429"}
            }})
        );
        assert!(notification(&input, "host", "facade").is_none());
        assert!(notification(&input, "kimi", "another-thread").is_none());
        let server = from(json!({"threadId":"facade","turnId":"turn","attempt":1,"status":503}));
        assert_eq!(
            notification(&server, "kimi", "facade").unwrap().raw["params"]["error"]["message"],
            "Reconnecting..."
        );
        for (status, max) in [(401, 5), (429, 0), (599, 10000)] {
            let invalid = from(
                json!({"threadId":"facade","turnId":"turn","attempt":1,"status":status,"max":max}),
            );
            assert!(notification(&invalid, "kimi", "facade").is_none());
        }
    }
}
