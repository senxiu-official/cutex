use super::*;
use serde_json::json;

#[test]
fn verifies_cold_resume_and_live_permission_readback() {
    let mut expected: cutex::launch::stock::StockConfiguration = serde_json::from_value(json!({
        "profile_name": "fixture", "profile_id": "fixture", "inherited": false,
        "profile_sha256": "a".repeat(64), "account_sha256": "b".repeat(64),
        "model": "fixture", "model_provider": "fixture",
        "provider": {"name": "fixture", "base_url": "http://127.0.0.1:9/v1",
                     "wire_api": "responses", "requires_openai_auth": false,
                     "supports_websockets": false},
        "sandbox": "workspace-write", "approval": "on-request", "approvals_reviewer": "user"
    })).unwrap();
    let mut settings = json!({
        "activePermissionProfile": {"id": ":danger-full-access"},
        "approvalPolicy": "never", "approvalsReviewer": "user",
        "sandboxPolicy": {"type": "dangerFullAccess"}
    });
    assert!(!receiver_permissions_match(&settings, &expected, false, None).unwrap());
    settings["approvalPolicy"] = json!("on-request");
    settings["sandboxPolicy"] = json!({"type": "workspaceWrite", "networkAccess": false, "writableRoots": []});
    assert!(!receiver_permissions_match(&settings, &expected, false, None).unwrap());
    settings["activePermissionProfile"] = json!({"id": ":workspace"});
    assert!(receiver_permissions_match(&settings, &expected, false, None).unwrap());
    settings["activePermissionProfile"] = serde_json::Value::Null;
    assert!(!receiver_permissions_match(&settings, &expected, false, None).unwrap());
    assert!(receiver_permissions_match(&settings, &expected, true, None).unwrap());
    settings["sandboxPolicy"]["networkAccess"] = json!(true);
    assert!(!receiver_permissions_match(&settings, &expected, true, None).unwrap());
    expected.network_access = true;
    assert!(receiver_permissions_match(&settings, &expected, true, None).unwrap());
    settings["approvalsReviewer"] = json!("guardian_subagent");
    assert!(!receiver_permissions_match(&settings, &expected, true, None).unwrap());
}

#[test]
fn rejoin_ignores_automatic_workspace_roots_but_checks_saved_and_unknown_roots() {
    use cutex::launch::stock::CUTEX_WORKSPACE_PERMISSION_PROFILE;
    let expected = serde_json::from_value(json!({
        "profile_name": "fixture", "profile_id": "fixture", "inherited": false,
        "profile_sha256": "a".repeat(64), "account_sha256": "b".repeat(64),
        "model": "fixture", "model_provider": "fixture",
        "provider": {"name": "fixture", "base_url": "http://127.0.0.1:9/v1",
                     "wire_api": "responses", "requires_openai_auth": false, "supports_websockets": false},
        "sandbox": "workspace-write", "approval": "on-request", "network_access": true,
        "writable_roots": ["/approved"]
    })).unwrap();
    let mut settings = json!({
        "cwd": "/work", "approvalPolicy": "on-request",
        "activePermissionProfile": {"id": CUTEX_WORKSPACE_PERMISSION_PROFILE},
        "sandboxPolicy": {"type": "workspaceWrite", "networkAccess": true,
                          "writableRoots": ["/memory", "/work", "/approved"]}
    });
    let runtime_roots = json!(["/work", "/memory", "/approved"]);
    assert!(receiver_permissions_match(&settings, &expected, true, Some(&runtime_roots)).unwrap());
    assert!(!receiver_permissions_match(&settings, &expected, true, None).unwrap());
    settings["sandboxPolicy"]["writableRoots"] = json!(["/memory"]);
    assert!(!receiver_permissions_match(&settings, &expected, true, Some(&runtime_roots)).unwrap());
    settings["sandboxPolicy"]["writableRoots"] = json!(["/memory", "/approved", "/unknown"]);
    assert!(!receiver_permissions_match(&settings, &expected, true, Some(&runtime_roots)).unwrap());
}
