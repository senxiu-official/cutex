//! `cutex management schema export --out <dir>` (capability
//! `schema-export`, cutex-desktop docs/research/cutex-mobile-api.md §8):
//! JSON Schema (draft 2020-12) of the Management v2 resources the desktop and
//! the phone read, plus `index.json`. Clients generate TS types from them
//! (`json-schema-to-typescript`, with `unreachableDefinitions` for `$defs`).
//!
//! The schemas are embedded (`schema/export/*.json`, LF) and checked against
//! real resource values in the tests. Native app-server payloads
//! (`thread/read` results, native messages) keep their own generated schema
//! (`codex app-server generate-json-schema`) and are typed as objects here.

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

pub struct ExportedSchema {
    pub name: &'static str,
    pub title: &'static str,
    pub routes: &'static [&'static str],
    pub text: &'static str,
}

pub const SCHEMAS: &[ExportedSchema] = &[
    ExportedSchema {
        name: "memory-versions",
        title: "Owner project memory history and rewind protection",
        routes: &["GET /v2/projects/{projectId}/memory-versions",
            "PUT /v2/projects/{projectId}/memory/{file}",
            "DELETE /v2/projects/{projectId}/memory/{file}",
            "POST /v2/projects/{projectId}/memory-versions/{versionId}/undo",
            "POST /v2/projects/{projectId}/memory-versions/{versionId}/forget",
            "POST /v2/projects/{projectId}/memory-versions/{actionId}/release-rewind"],
        text: include_str!("schema/export/memory-versions.json"),
    },
    ExportedSchema {
        name: "runtime-setup-v1", title: "Owner runtime setup",
        routes: &["GET /v2/components/runtime-setup", "POST /v2/components/runtime-setup/refresh", "POST /v2/components/runtime-setup/install", "POST /v2/components/runtime-setup/detect"],
        text: include_str!("schema/export/runtime-setup-v1.json"),
    },
    ExportedSchema {
        name: "member-scopes", title: "Project member scopes",
        routes: &["GET /v2/agent-management/member-scopes", "POST /v2/agent-management/member-scopes"],
        text: include_str!("schema/export/member-scopes.json"),
    },
    ExportedSchema {
        name: "personal-assistant-project-creation", title: "Personal Assistant project creation",
        routes: &["GET|PATCH /v2/personal-assistants/{id}", "POST /v2/personal-assistants", "GET /v2/approvals",
            "POST /v2/approvals/{id}/approve", "POST /v2/approvals/{id}/deny",
            "pa_project_manage createProject", "pa_project_action_status"],
        text: include_str!("schema/export/personal-assistant-project-creation.json"),
    },
    ExportedSchema {
        name: "personal-assistant-project-rules", title: "Personal Assistant project rules",
        routes: &["GET|PUT /v2/personal-assistants/{id}/project-rules",
            "GET /v2/personal-assistants/{id}/project-rules/resolution",
            "POST /v2/personal-assistants/{id}/project-rules/preview",
            "POST /v2/personal-assistants/{id}/project-rules/migration/confirm",
            "GET /v2/personal-assistants/{id}/project-rules/migration/rollback/preview",
            "POST /v2/personal-assistants/{id}/project-rules/migration/rollback",
            "POST /v2/personal-assistants/project-folders/preview"],
        text: include_str!("schema/export/personal-assistant-project-rules.json"),
    },
    ExportedSchema {
        name: "mention-grants", title: "Owner mention grants",
        routes: &["GET /v2/mention-grants", "GET /v2/mention-grants?recipientSessionId=", "GET /v2/mention-grants/{id}", "POST /v2/mention-grants/{id}/revoke",
            "POST /v2/mention-grants/resolve", "GET /v2/mention-grants/submissions/{messageId}",
            "POST /v2/mention-grants/batch", "POST /v2/mention-grants/batch/preview"],
        text: include_str!("schema/export/mention-grants.json"),
    },
    ExportedSchema {
        name:"project-table",title:"Project table summaries and owner lifecycle batches",
        routes:&["GET /v2/agent-management/projects?includeTableSummary=true", "GET /v2/agent-management/projects/{id}?includeTableSummary=true", "GET /v2/summary?includeTableSummary=true", "POST /v2/agent-management/projects/archive-batch"],
        text:include_str!("schema/export/project-table.json"),
    },
    ExportedSchema {
        name: "project-permanent-delete", title: "Confirmed permanent project deletion",
        routes: &["GET /v2/agent-management/projects/{projectId}/delete-preview",
            "POST /v2/agent-management/projects/{projectId}/delete"],
        text: include_str!("schema/export/project-permanent-delete.json"),
    },
    // r290 P6
    ExportedSchema {name:"board",title:"Host project board",routes:&["GET /v2/board", "If-None-Match / ETag"],text:include_str!("schema/export/board.json")},
    ExportedSchema {
        name: "feature-profiles", title: "Owner Feature Profiles",
        routes: &["GET|POST /v2/feature-profiles", "GET|PATCH|DELETE /v2/feature-profiles/{id}", "POST /v2/feature-profiles/test"],
        text: include_str!("schema/export/feature-profiles.json"),
    },
    ExportedSchema { name:"text-rewrite", title:"One-shot composer text rewrite", routes:&["POST /v2/text-rewrite"], text:include_str!("schema/export/text-rewrite.json") },
    ExportedSchema {
        name: "text-rewrite-v2", title: "Structured text rewrite and template settings",
        routes: &["POST /v2/text-rewrite/structured", "GET|POST /v2/text-rewrite/templates",
                  "PATCH|DELETE /v2/text-rewrite/templates/{id}"],
        text: include_str!("schema/export/text-rewrite-v2.json"),
    },
    // r290 P13
    ExportedSchema {
        name: "model-context-settings", title: "Unified Profile model and context settings",
        routes: &["GET|PATCH /v2/profiles/{p}", "GET /v2/profiles/{p}/models", "PATCH /v2/profiles/{p}/models/{id}"],
        text: include_str!("schema/export/model-context-settings.json"),
    },
    // r290 P5 schedules.
    ExportedSchema { name:"schedules", title:"Owner recurring schedules", routes:&["GET|POST /v2/schedules", "GET|PUT|DELETE /v2/schedules/{id}", "GET /v2/schedules/{id}/runs"], text:include_str!("schema/export/schedules.json") },
    ExportedSchema {
        name:"owner-dispositions",title:"Owner record dispositions",
        routes:&["POST /v2/asks/{askId}/close", "POST /v2/owner-notifications/{notificationId}/ack", "POST /v2/owner-notifications/{notificationId}/dismiss", "POST /v2/owner-notifications/{notificationId}/delete", "POST /v2/owner-notifications/{notificationId}/safety-dismiss", "POST /v2/agent-bus/stuck-messages/end-follow-up"],
        text:include_str!("schema/export/owner-dispositions.json"),
    },
    ExportedSchema {
        name: "baidu-pan", title: "Host Baidu Pan connection and downloads",
        routes: &["GET|PUT|DELETE /v2/pan/connection", "POST /v2/pan/auth", "GET /v2/pan/auth/{id}", "POST /v2/pan/auth/code", "GET /v2/pan/files", "GET /v2/pan/search", "GET /v2/pan/meta", "GET|POST /v2/pan/downloads", "GET /v2/pan/downloads/{id}", "POST /v2/pan/downloads/{id}/{action}", "GET /v2/pan/events", "POST /api/pan/v1"],
        text: include_str!("schema/export/baidu-pan.json"),
    },
    ExportedSchema {
        name: "session-paths", title: "Owner session path reapproval",
        routes: &["POST /v2/sessions/{id}/reapprove-paths", "creator_paths_changed error details"],
        text: include_str!("schema/export/session-paths.json"),
    },
    ExportedSchema {
        name: "project-presentation", title: "Shared project presentation",
        routes: &["POST /v2/agent-management/project-presentation", "GET /v2/agent-management/projects", "GET /v2/agent-management/projects/{id}", "GET /v2/agent-management/project-icon-picture", "POST /v2/agent-management/project-icon-picture"],
        text: include_str!("schema/export/project-presentation.json"),
    },
    ExportedSchema {
        name: "quick-chat-promote", title: "Promote an offline quick chat",
        routes: &["POST /v2/human/sessions/{id}/promote"],
        text: include_str!("schema/export/quick-chat-promote.json"),
    },
    super::archive::api::EXPORTED_SCHEMA,
    ExportedSchema {
        name: "archived-agents",
        title: "Archived session statistics and owner batch actions",
        routes: &["GET /v2/sessions?lifecycle=retired&includeArchiveStats=true", "POST /v2/sessions/archive-batch"],
        text: include_str!("schema/export/archived-agents.json"),
    },
    ExportedSchema {
        name: "host-session", title: "Exact host session catalog row",
        routes: &["GET /v2/host/sessions/{id}"],
        text: include_str!("schema/export/host-session.json"),
    },
    ExportedSchema {
        name: "session-search",
        title: "Host session and old task search",
        routes: &["GET /v2/sessions/search"],
        text: include_str!("schema/export/session-search.json"),
    },
    ExportedSchema {
        name: "session-deltas",
        title: "Session catalog pages and deltas",
        routes: &["GET /v2/sessions/page", "GET /v2/sessions/changes"],
        text: include_str!("schema/export/session-deltas.json"),
    },
    ExportedSchema {
        name: "guides-preferences", title: "Owner-user guide preferences",
        routes: &["GET /v2/human/preferences/guides", "PUT /v2/human/preferences/guides"],
        text: include_str!("schema/export/guides-preferences.json"),
    },
    ExportedSchema {
        name: "image-input", title: "Busy image input policy and steering receipts",
        routes: &["GET|PATCH /v2/settings imageInput", "GET /v2/sessions/{id}", "cutex/userInput/submit", "cutex/userInput/queue/steer"],
        text: include_str!("schema/export/image-input.json"),
    },
    ExportedSchema {
        name: "tool-action-receipt", title: "Bounded tool execution and read-only action receipts",
        routes: &["MCP agent_create", "MCP agent_delegate", "MCP action_status"],
        text: include_str!("schema/export/tool-action-receipt.json"),
    },
    ExportedSchema {
        name: "profile-link", title: "Owner profile account linking",
        routes: &["GET /v2/profile-link/secret", "PUT /v2/profile-link/secret", "DELETE /v2/profile-link/secret", "GET /v2/profiles", "GET /v2/profiles/{profile}", "PATCH /v2/profiles/{profile}"],
        text: include_str!("schema/export/profile-link.json"),
    },
    super::director::EXPORTED_SCHEMA,
    ExportedSchema {
        name: "profile-relay-runtimes", title: "Profile provider interface addresses",
        routes: &["GET /v2/profiles", "GET|PATCH /v2/profiles/{profile}", "POST /v2/profiles", "GET /v2/profile-presets", "GET /v2/capabilities profile-relay-runtimes"],
        text: include_str!("schema/export/profile-relay-runtimes.json"),
    },
    ExportedSchema {
        name: "archived-workspace-stats", title: "Archived workspace statistics",
        routes: &["GET /v2/storage/archived-workspaces", "GET /v2/storage/archived-workspaces/{projectId}",
            "POST /v2/storage/archived-workspaces/{projectId}/scan", "DELETE /v2/storage/archived-workspaces/{projectId}/scan/{scanId}"],
        text: include_str!("schema/export/archived-workspace-stats.json"),
    },
    ExportedSchema {
        name: "storage-cleanup", title: "Owner desktop storage cleanup",
        routes: &["POST /v2/storage/cleanups/preview", "POST /v2/storage/cleanups", "GET /v2/storage/cleanups", "GET /v2/storage/cleanups/{runId}"],
        text: include_str!("schema/export/storage-cleanup.json"),
    },
    ExportedSchema {
        name: "fork-preview", title: "Read-only fork preview",
        routes: &["GET /v2/sessions/{id}/fork-preview?afterTurnId=&profile="],
        text: include_str!("schema/export/fork-preview.json"),
    },
    ExportedSchema {
        name: "storage", title: "Host storage",
        routes: &["GET /v2/storage", "POST /v2/storage/refresh", "GET /v2/storage/stores/{id}/items"],
        text: include_str!("schema/export/storage.json"),
    },
    ExportedSchema {
        name: "browser", title: "Browser relay v1",
        routes: &["POST /v2/browser/devices/register", "GET /v2/browser/devices/{deviceId}/commands/stream", "POST /v2/browser/devices/{deviceId}/heartbeat", "POST /v2/browser/devices/{deviceId}/commands/{requestId}/result", "POST /v2/browser/leases/grant", "POST /v2/browser/leases/{leaseId}/activate|revoke", "POST /v2/browser/commands", "GET /v2/browser/commands/{requestId}", "POST /v2/browser/commands/{requestId}/cancel", "GET /v2/browser/agents", "GET /v2/browser/turn-shots?sessionId=&turnId=", "GET /v2/browser/turn-shots/{shotId}", "GET /v2/browser/tool-item?sessionId=&turnId=&itemId=", "GET|PATCH /v2/settings browser", "PATCH /v2/profiles/{id} browserTools"],
        text: include_str!("schema/export/browser.json"),
    },
    ExportedSchema {
        name: "health",
        title: "Host health",
        routes: &["GET /v2/health", "POST /v2/health/fix"],
        text: include_str!("schema/export/health.json"),
    },
    ExportedSchema {
        name: "error",
        title: "Error envelope",
        routes: &[
            "any non-2xx JSON response",
            "SSE cutex_management_stream_error",
        ],
        text: include_str!("schema/export/error.json"),
    },
    ExportedSchema {
        name: "profile-runtime-variants",
        title: "Profile runtime variants and stored credentials",
        routes: &[
            "GET /v2/profiles (items)",
            "GET|PATCH /v2/profiles/{p}",
            "POST /v2/profiles (kind dsh: apiKey, credential; kind kimi: kimiAccount)",
            "POST /v2/profiles/{p}/variants",
            "PATCH|DELETE /v2/profiles/{p}/variants/{v}",
            "POST /v2/human/agents variantId",
            "POST /v2/human/sessions variantId",
            "session resource launchBinding",
        ],
        text: include_str!("schema/export/profile-runtime-variants.json"),
    },
    ExportedSchema {
        name: "sessions",
        title: "Sessions",
        routes: &["GET /v2/sessions", "GET /v2/sessions/{id}", "POST /v2/human/agents memoryInjection",
            "GET|PUT /v2/sessions/{id}/avatar"],
        text: include_str!("schema/export/sessions.json"),
    },
    ExportedSchema {
        name: "bootstrap",
        title: "Bootstrap and history",
        routes: &[
            "GET /v2/sessions/{id}/bootstrap",
            "GET /v2/sessions/{id}/history",
            "GET /v2/sessions/{id}/bus-messages",
        ],
        text: include_str!("schema/export/bootstrap.json"),
    },
    ExportedSchema {
        name: "events",
        title: "Events",
        routes: &["GET /v2/events", "GET /v2/events/stream"],
        text: include_str!("schema/export/events.json"),
    },
    ExportedSchema {
        name: "approvals",
        title: "Owner approvals",
        routes: &[
            "GET /v2/approvals",
            "POST /v2/approvals/{id}/approve",
            "POST /v2/approvals/{id}/deny",
        ],
        text: include_str!("schema/export/approvals.json"),
    },
    ExportedSchema {
        name: "approval-rules",
        title: "Owner automatic approval rules",
        routes: &[
            "GET|POST /v2/approval-rules",
            "PATCH|DELETE /v2/approval-rules/{id}",
            "POST /v2/approval-rules/confirm",
            "GET /v2/approval-rules/audit",
        ],
        text: include_str!("schema/export/approval-rules.json"),
    },
    ExportedSchema {
        name: "continuation-approvals",
        title: "Continuation approvals",
        routes: &["GET /v2/projects/{id}/delegation-approvals", "GET /v2/projects/{id}/delegations", "GET /v2/delegations/continuation-approvals", "GET /v2/asks/{id}", "POST /v2/delegations/{id}/resume-continuation"],
        text: include_str!("schema/export/continuation-approvals.json"),
    },
    ExportedSchema {
        name: "asks",
        title: "Asks (delegations)",
        routes: &["GET /v2/asks", "GET /v2/asks?idPrefix={hex}", "GET /v2/asks/{id}"],
        text: include_str!("schema/export/asks.json"),
    },
    ExportedSchema {
        name: "notifications",
        title: "Notifications",
        routes: &["GET /v2/notifications/states", "POST /v2/notifications/ack"],
        text: include_str!("schema/export/notifications.json"),
    },
    ExportedSchema {
        name: "summary",
        title: "Host summary",
        routes: &[
            "GET /v2/summary",
            "GET /v2/summary/events",
            "POST /v2/summary/read",
        ],
        text: include_str!("schema/export/summary.json"),
    },
    ExportedSchema {
        name: "attention",
        title: "Personal attention and read state",
        routes: &[
            "GET /v2/attention",
            "POST /v2/attention/read",
            "POST /v2/attention/dismiss",
            "summary event cutex/summary/attentionChanged",
        ],
        text: include_str!("schema/export/attention.json"),
    },
    ExportedSchema {
        name: "project-events",
        title: "Project log",
        routes: &[
            "GET /v2/projects/{projectId}/events",
            "GET /v2/projects/{projectId}/events/stream",
            "GET /v2/projects/{projectId}/background",
            "host event cutex/projectEvents/appended",
        ],
        text: include_str!("schema/export/project-events.json"),
    },
    ExportedSchema {
        name: "pair",
        title: "Pairing and client tokens",
        routes: &[
            "POST /v2/pairing-codes",
            "POST /v2/pair",
            "GET /v2/client-tokens",
        ],
        text: include_str!("schema/export/pair.json"),
    },
    ExportedSchema {
        name: "runtime-packages",
        title: "Runtime package upgrade",
        routes: &[
            "GET /v2/runtime-packages",
            "POST /v2/runtime-packages/runs",
            "GET /v2/runtime-packages/runs",
            "GET /v2/runtime-packages/runs/{runId}",
            "POST /v2/runtime-packages/runs/{runId}/revert",
            "host event cutex/runtimePackages/runUpdated",
        ],
        text: include_str!("schema/export/runtime-packages.json"),
    },
    ExportedSchema {
        name: "upgrade",
        title: "Backend upgrade",
        routes: &[
            "GET /v2/upgrade",
            "POST /v2/upgrade/check",
            "POST /v2/upgrade/stage",
            "POST /v2/upgrade/apply",
            "POST /v2/upgrade/cancel",
            "POST /v2/upgrade/rollback",
            "GET /v2/upgrade/runs?limit=",
            "GET /v2/upgrade/runs/{runId}",
            "GET|PATCH /v2/upgrade/settings",
            "host event cutex/upgrade/updated",
        ],
        text: include_str!("schema/export/upgrade.json"),
    },
    ExportedSchema {
        name: "runtimes",
        title: "Runtimes overview",
        routes: &["GET /v2/runtimes"],
        text: include_str!("schema/export/runtimes.json"),
    },
    ExportedSchema {
        name: "runtime-prune",
        title: "Owner runtime cleanup",
        routes: &["GET /v2/runtimes/prune", "POST /v2/runtimes/prune"],
        text: include_str!("schema/export/runtime-prune.json"),
    },
    ExportedSchema {
        name: "claude-accounts",
        title: "Claude accounts",
        routes: &[
            "GET /v2/claude/accounts",
            "POST /v2/claude/accounts",
            "GET /v2/claude/accounts/{id}",
            "PATCH /v2/claude/accounts/{id}",
            "DELETE /v2/claude/accounts/{id}",
            "POST /v2/claude/accounts/{id}/status",
            "POST /v2/claude/accounts/{id}/logout",
            "session resource claudeAccount",
            "GET /v2/profiles/{p}/quota nativeQuota.apiUsage",
        ],
        text: include_str!("schema/export/claude-accounts.json"),
    },
    ExportedSchema {
        name: "kimi-accounts",
        title: "Kimi accounts",
        routes: &[
            "GET /v2/kimi/accounts",
            "POST /v2/kimi/accounts",
            "GET /v2/kimi/accounts/{id}",
            "PATCH /v2/kimi/accounts/{id}",
            "DELETE /v2/kimi/accounts/{id}",
            "POST /v2/kimi/accounts/{id}/login",
            "GET /v2/kimi/accounts/{id}/login/{loginId}",
            "DELETE /v2/kimi/accounts/{id}/login/{loginId}",
            "POST /v2/kimi/accounts/{id}/logout",
            "POST /v2/kimi/accounts/{id}/status",
        ],
        text: include_str!("schema/export/kimi-accounts.json"),
    },
    super::owner_rotation_api::EXPORTED_SCHEMA,
    super::queue_order::REASONS_EXPORTED_SCHEMA,
    super::input_ledger::EXPORTED_SCHEMA,
    super::artifact_store::EXPORTED_SCHEMA,
    super::host_info::EXPORTED_SCHEMA,
    super::alarms_api::EXPORTED_SCHEMA,
    super::skills_archive::EXPORTED_SCHEMA,
    super::runtime_skills::EXPORTED_SCHEMA,
    super::runtime_restore_api::EXPORTED_SCHEMA,
    ExportedSchema {
        name: "external-command-limits",
        title: "Host limits for command-based continuation waits",
        routes: &["GET|PATCH /v2/settings externalCommandLimits"],
        text: include_str!("schema/export/external-command-limits.json"),
    },
    ExportedSchema {
        name: "owner-notify-settings",
        title: "Owner notification agent settings",
        routes: &["GET|PATCH /v2/settings ownerNotify", "GET|PATCH /v2/settings/owner-notify/agents/{id}"],
        text: include_str!("schema/export/owner-notify-settings.json"),
    },
    super::quota_continue::EXPORTED_SCHEMA,
    super::quota_guard::EXPORTED_SCHEMA,
    super::claude_runtime_api::EXPORTED_SCHEMA,
    super::clients_api::EXPORTED_SCHEMA,
    ExportedSchema {
        name: "services",
        title: "Services, viewing tickets, leases and tiles",
        routes: &[
            "GET /v2/services",
            "GET /v2/services/{slug}",
            "GET /v2/services/{slug}/eligible-owners",
            "POST /v2/services/{slug}/view-ticket",
            "POST /v2/services/{slug}/lease",
            "POST|DELETE /v2/services/{slug}/lease/{leaseId}",
            "GET /v2/services/{slug}/tile",
        ],
        text: include_str!("schema/export/services.json"),
    },
    ExportedSchema {
        name: "users",
        title: "Users, self-service profiles, avatars, own devices, home pages and person identity",
        routes: &[
            "GET /v2/users",
            "GET|PATCH /v2/users/me",
            "GET /v2/users/{id}/avatar",
            "GET /v2/capabilities user",
            "event cutex/userInput/routeAccepted actingUser",
            "GET /v2/identity/challenge",
            "POST /v2/identity/claim",
            "PUT /v2/users/{id}/person-keys",
            "DELETE /v2/users/token-persons/{tokenId}/previous",
            "GET /v2/users/me/devices",
            "DELETE /v2/users/me/devices/{tokenId}",
            "PUT|DELETE /v2/users/{id}/projects/{projectId}",
            "POST /v2/users/{id}/tokens",
            "DELETE /v2/users/{id}/tokens/{tokenId}",
            "GET|PUT /v2/users/me/home",
            "GET|PUT|DELETE /v2/users/me/home/cover",
            "GET /v2/users/me/layout",
            "PUT|DELETE /v2/users/me/layout/{section}",
            "PUT /v2/users/me/layout/pointer",
            "event cutex/users/me/layoutChanged",
        ],
        text: include_str!("schema/export/users.json"),
    },
    ExportedSchema {
        name: "peers",
        title: "Daemon peers and cross-host delegation",
        routes: &[
            "GET|POST /v2/peers",
            "POST /v2/peers/invites",
            "PATCH|DELETE /v2/peers/{peerId}",
            "POST /v2/peers/{peerId}/upgrade-owner-pair",
            "GET /v2/peers/{peerId}/agents",
            "GET /v2/peers/{peerId}/agents/{id}/avatar?version=",
            "GET /peer/v1/agents/{id}/avatar/{version}",
            "GET /v2/peers/{peerId}/inflight",
            "GET /v2/peers/{peerId}/tell-rate-limit",
            "GET /v2/peers/{peerId}/tell-rate-limit?cursor=",
            "GET /v2/peers/{peerId}/tell-rate-limit?senderSessionId=",
            "GET /v2/peers/{peerId}/audit?limit=",
            "POST /peer/v1/pair",
            "GET /peer/v1/hello",
            "POST /peer/v1/confirm",
            "POST /peer/v1/abort",
            "POST /peer/v1/unpair",
            "GET /peer/v1/agents",
            "PUT|GET /peer/v1/asks/{askId}",
            "POST /peer/v1/asks/{askId}/ops",
            "POST /peer/v1/events",
            "GET|PATCH /v2/settings peers",
        ],
        text: include_str!("schema/export/peers.json"),
    },
];

pub fn index() -> Value {
    json!({
        "schema": "cutex/management-schema-index/v1",
        "contractVersion": 2,
        "cutexBuild": crate::build_info::build_json(),
        "draft": "https://json-schema.org/draft/2020-12/schema",
        "capabilities": super::capabilities::schema_feature_list(),
        "files": SCHEMAS
            .iter()
            .map(|schema| {
                let value: Value = serde_json::from_str(schema.text).unwrap_or(Value::Null);
                json!({
                    "name": schema.name,
                    "file": format!("{}.json", schema.name),
                    "id": value["$id"],
                    "title": schema.title,
                    "routes": schema.routes,
                    "definitions": value["$defs"]
                        .as_object()
                        .map(|defs| defs.keys().cloned().collect::<Vec<_>>())
                        .unwrap_or_default(),
                })
            })
            .collect::<Vec<_>>(),
    })
}

/// Write every schema and `index.json` into `dir` (created if missing).
pub fn export(dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut written = Vec::new();
    for schema in SCHEMAS {
        let path = dir.join(format!("{}.json", schema.name));
        std::fs::write(&path, schema.text)?;
        written.push(path);
    }
    let path = dir.join("index.json");
    let mut text = serde_json::to_string_pretty(&index())?;
    text.push('\n');
    std::fs::write(&path, text)?;
    written.push(path);
    Ok(written)
}

/// A validator for one `$defs` entry of an exported schema (tests, tools).
pub fn validator(name: &str, definition: &str) -> anyhow::Result<jsonschema::Validator> {
    let schema = SCHEMAS
        .iter()
        .find(|schema| schema.name == name)
        .ok_or_else(|| anyhow::anyhow!("no exported schema {name}"))?;
    let mut value: Value = serde_json::from_str(schema.text)?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("schema {name} is not an object"))?;
    object.remove("anyOf");
    object.insert(
        "$ref".into(),
        Value::String(format!("#/$defs/{definition}")),
    );
    jsonschema::options()
        .with_draft(jsonschema::Draft::Draft202012)
        .build(&value)
        .map_err(|error| anyhow::anyhow!("schema {name}#{definition}: {error}"))
}

#[cfg(test)]
pub fn assert_valid(name: &str, definition: &str, value: &Value) {
    let validator = validator(name, definition).unwrap();
    let errors: Vec<String> = validator
        .iter_errors(value)
        .map(|e| format!("{} at {}", e, e.instance_path))
        .collect();
    assert!(
        errors.is_empty(),
        "{name}#{definition}: {errors:#?}\n{value:#}"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_delete_schema_matches_confirm_request_and_preview() {
        let name = "project-permanent-delete";
        let schema = SCHEMAS.iter().find(|entry| entry.name == name).unwrap();
        assert_eq!(
            crate::role_revision::sha256_bytes(schema.text.as_bytes()).as_str(),
            "6b029095b96c89d612529742b17faea52ad570db163c3ce203cf57aee92f9481",
        );
        let digest = "a".repeat(64);
        assert_valid(name, "request", &json!({"actionId":"request-1","previewDigest":digest}));
        assert!(!validator(name, "request").unwrap().is_valid(&json!({"actionId":"request-1"})));
        assert_valid(name, "controlRequest", &json!({"actionId":"request-1","previewDigest":digest,
            "expectedControlRevision":0,"operation":"abandon"}));
        assert_valid(name, "controlReceipt", &json!({"controlRevision":1,"step":"memory","state":"abandoned"}));
        assert_valid(name, "preview", &json!({
            "contractVersion":1,"projectId":"p","projectRevision":2,"previewDigest":digest,
            "deletes":[{"kind":"project_memory","count":2,"bytes":4096}],
            "members":[{"sessionId":"cutex.example","name":"Research Lead","hostId":"host"}],
            "retainedPaths":[{"kind":"project_workspace","path":"/example/p","hostId":"host"}],
            "blockers":[]
        }));
    }

    // r290 P13
    #[test]
    fn context_schema_matches_runtime_resources_and_percent_writes() {
        use crate::profiles::{catalog_api,settings_api};
        let (_home,account,bundle,_native)=crate::profiles::model_variants::store_tests::fixture();
        for supported in [false,true] {
            crate::profiles::model_variants::store_tests::set_context_support(&bundle,supported);
            let models=catalog_api::models_resource(&account).unwrap();
            assert_valid("model-context-settings","modelsResource",&models);
            assert_valid("model-context-settings","profileFields",&settings_api::profile_item(&account,&Default::default(),true));
        }
        for kind in [crate::profiles::model::CliKind::Dsh,crate::profiles::model::CliKind::Kimi] {
            let mut other=account.clone();other.cli_kind=kind;
            let models=catalog_api::models_resource(&other).unwrap();
            assert_valid("model-context-settings","modelsResource",&models);
            assert_eq!(models["modelContextSettingsSupport"]["supported"],false);
        }
        assert_valid("model-context-settings","profileWrite",&json!({"modelAutoCompactPercent":75}));
        assert_valid("model-context-settings","profileWrite",&json!({"claudeCompaction":{"percent":75}}));
        assert_valid("model-context-settings","modelWrite",&json!({"autoCompactPercent":null}));
        assert_valid("model-context-settings","modelWrite",&json!({"restorePreservedContextWindow":true}));
        assert_valid("model-context-settings","modelWrite",&json!({"restorePreservedAutoCompaction":true}));
        assert_valid("model-context-settings","source",&json!("preserved"));

        assert!(!validator("model-context-settings","profileWrite").unwrap().is_valid(&json!({"modelAutoCompactPercent":75,"modelAutoCompactTokenLimit":100000})));
        assert!(!validator("model-context-settings","modelWrite").unwrap().is_valid(&json!({"autoCompactPercent":101})));
    }

    #[test]
    fn owner_dispositions_export_strict_requests_and_unconfirmed_results() {
        assert_valid("owner-dispositions","askClose",&json!({"outcome":"followUpEnded","actionId":"a"}));
        assert_valid("owner-dispositions","messageEndFollowUp",&json!({"messageId":"m","actionId":"a","reason":"stop tracking"}));
        assert_valid("owner-dispositions","notificationAction",&json!({}));
        assert!(!validator("owner-dispositions","askClose").unwrap().is_valid(&json!({"outcome":"completed","actionId":"a"})));
        assert!(!validator("owner-dispositions","messageEndFollowUp").unwrap().is_valid(&json!({"messageId":"m","actionId":"a","reason":"r","evidence":{}})));
        let exported=index();
        assert!(exported.to_string().contains("POST /v2/asks/{askId}/close"));
    }

    #[test]
    fn background_work_and_claude_diagnostics_schema_hashes_and_ephemeral_status_contract() {
        assert_valid("sessions", "newAgentMemoryInjection", &json!({"memoryInjection":false}));
        assert_valid("sessions", "newAgentMemoryInjection", &json!({}));
        assert!(!validator("sessions", "newAgentMemoryInjection").unwrap().is_valid(&json!({"memoryInjection":null})));
        use sha2::{Digest,Sha256};
        for (name,expected) in [
            ("sessions","a05ee3270406f5fe09e7c69d5c961718f2ac85a68f97612b08055d748423d635".to_string()),
            ("events","8896b6e8967e149d6445abe47a5af4f3b52435993660e10c877e7a27261abe45".to_string()),
        ] {
            let text=SCHEMAS.iter().find(|s|s.name==name).unwrap().text;
            assert!(!text.contains('\r'),"embedded schema must stay LF");
            assert_eq!(format!("{:x}",Sha256::digest(text.as_bytes())),expected);
        }
        let work=json!({"running":true,"subagents":1,"shells":0,"terminals":2,"complete":false});
        assert_valid("sessions","backgroundWork",&work);
        assert!(!validator("sessions","backgroundWork").unwrap().is_valid(&json!({"running":3,"subagents":0,"shells":0,"terminals":0,"complete":true})));
        for work in [work,Value::Null] {
            let params=json!({"cutexSessionId":"cutex.a","runtimeGeneration":1,"backgroundWork":work});
            assert_valid("events","sessionBackgroundWorkChanged",&params);
            assert_valid("events","sessionStatusEnvelope",&json!({"contractVersion":2,"source":"cutex","cutexSessionId":"cutex.a","hostId":"test",
                "cursor":"","sequence":0,"cutex":{"method":"cutex/session/backgroundWork/changed","params":params}}));
        }
        let capabilities=super::super::capabilities::capabilities_resource();
        let diagnostics = json!({"warnings":["configurationNotApplied"],
            "activeHooks":[{"event":"PreToolUse","startedAtMs":1795542452229_u64}]});
        assert_valid("sessions", "claudeDiagnostics", &diagnostics);
        let params = json!({"cutexSessionId":"cutex.a","runtimeGeneration":1,"claudeDiagnostics":diagnostics});
        assert_valid("events", "sessionClaudeDiagnosticsChanged", &params);
        assert_valid("events", "sessionStatusEnvelope", &json!({"contractVersion":2,"source":"cutex",
            "cutexSessionId":"cutex.a","hostId":"test","cursor":"","sequence":0,
            "cutex":{"method":"cutex/session/claudeDiagnostics/changed","params":params}}));
        assert_eq!(capabilities["features"]["claudeRuntimeDiagnosticsV1"], true);
        assert_eq!(capabilities["features"]["sessionBackgroundWork"],true);
        assert!(capabilities["featureList"].as_array().unwrap().iter().any(|v|v=="session-background-work"));
        assert!(capabilities["featureList"].as_array().unwrap().iter().any(|v|v=="claude-background-inventory"));
        assert_eq!(capabilities["features"]["claudeBackgroundInventory"],true);
        assert_eq!(capabilities["features"]["runtimeConnectionReason"],true);
        assert!(capabilities["featureList"].as_array().unwrap().iter().any(|v|v=="runtime-connection-reason"));
        let mut inventory=json!({"state":"incomplete","activeTasks":0,"runtimeGeneration":1,
            "threadId":"t","connectionId":"c"});
        assert_valid("sessions","backgroundInventory",&inventory);
        inventory["state"]=json!("invalid");
        assert!(!validator("sessions","backgroundInventory").unwrap().is_valid(&inventory));
        inventory["activeTasks"]=Value::Null;
        assert_valid("sessions","backgroundInventory",&inventory);
    }

    #[test]
    fn guides_and_creation_provenance_schemas_match_the_additive_contract() {
        for creator in [Value::Null, json!({"kind":"owner"}), json!({"kind":"system"}),
            json!({"kind":"agent","cutexSessionId":"cutex.director","role":"director"}),
            json!({"kind":"agent","cutexSessionId":"cutex.member","role":"member"})] {
            assert_valid("sessions", "sessionCreatedBy", &creator);
        }
        assert!(!validator("sessions", "sessionCreatedBy").unwrap().is_valid(&json!({"kind":"agent","role":"director"})));
        assert!(!validator("sessions", "sessionCreatedBy").unwrap().is_valid(&json!({"kind":"owner","role":"director"})));
        assert_valid("guides-preferences", "guidesPreference", &json!({"schema":1,"skippedThrough":null,"updatedAt":null}));
        assert_valid("guides-preferences", "guidesPreferencePut", &json!({"schema":1,"skippedThrough":"0.2.0","future":true}));
        assert!(!validator("guides-preferences", "guidesPreferencePut").unwrap().is_valid(&json!({"schema":2,"skippedThrough":null})));
    }

    #[test]
    fn full_avatar_style_schema_matches_canonical_profile_values() {
        let contract = validator("profile-link", "avatarStyle").unwrap();
        for value in [
            Value::Null,
            json!({"kind":"portrait","portraitThemes":["uninstalled/theme"]}),
            json!({"kind":"portrait","portraitThemes":["kit-20261029/mountain-city-myriad-layers", "kit-20261029/university-universalis"]}),
            json!({"kind":"portrait","portraitThemes":[format!("{}/{}", "a".repeat(20), "b".repeat(32))]}),
            json!({"kind":"emoji","emojiThemes":null}),
            json!({"kind":"emoji","emojiThemes":["sea","cats"]}),
            json!({"kind":"letter"}),
        ] {
            assert!(contract.is_valid(&value), "{value}");
        }
        for invalid in [
            json!({"kind":"portrait","portraitThemes":["../theme"]}),
            json!({"kind":"portrait","portraitThemes":[format!("pack/{}", "a".repeat(33))]}),
            json!({"kind":"portrait","portraitThemes":[format!("{}/theme", "a".repeat(21))]}),
            json!({"kind":"portrait","portraitThemes":[]}),
            json!({"kind":"emoji"}), json!({"kind":"emoji","emojiThemes":["unknown"]}),
            json!({"kind":"letter","portraitThemes":["pack/theme"]}),
        ] {
            assert!(!contract.is_valid(&invalid), "{invalid}");
        }
    }

    #[test]
    fn browser_batch_wire_schema_covers_existing_commands_and_receipts() {
        let validate = |name| validator("browser", name).unwrap();
        let args = validate("browser_actArguments");
        let click = json!({"kind":"click","ref":"r1"});
        let mut batch = json!({"title":"Fill","guestId":"g","actions":[click],"snapshot":true});
        assert!(args.is_valid(&batch));
        batch["action"] = click.clone();
        assert!(!args.is_valid(&batch));
        batch.as_object_mut().unwrap().remove("actions");
        assert!(!args.is_valid(&batch));
        let op = validate("operation");
        let mut operation = json!({"kind":"tab.actBatch","actions":[click],"snapshot":true});
        assert!(op.is_valid(&operation));
        for actions in [json!([]), json!(vec![click; 21]), json!([{"kind":"click","ref":"r1","extra":0}])] {
            operation["actions"] = actions;
            assert!(!op.is_valid(&operation));
        }
        let reply = validate("deviceResult");
        let mut receipt = json!({"dispatchSeq":1,"target":{"hostId":"local","deviceId":"d","guestId":"g"},
            "operationKind":"tab.actBatch","status":"succeeded","result":{"kind":"tab.actBatch",
            "steps":[{"status":"done","value":false},{"status":"failed","code":"stale_ref","kind":"fill","ref":"r2"},{"status":"not_run"}],
            "snapshot":{"kind":"tab.snapshot","pageGeneration":1,"snapshotId":1,"url":"about:blank","nodes":[],"truncated":false}}});
        assert!(reply.is_valid(&receipt));
        for bad in [json!({"status":"done","value":"x".repeat(513)}),
            json!({"status":"failed","code":"stale_ref","extra":1}), json!({"status":"not_run","value":true})] {
            receipt["result"]["steps"][0] = bad;
            assert!(!reply.is_valid(&receipt));
        }
    }

    #[test]
    fn browser_click_dialog_export_matches_runtime() {
        use crate::browser_relay::click_dialog;
        let schema: Value = serde_json::from_str(SCHEMAS.iter().find(|s| s.name == "browser").unwrap().text).unwrap();
        assert_eq!(schema["$defs"]["clickDialog"], click_dialog::policy_schema());
        assert_eq!(schema["$defs"]["dialogReceipt"], click_dialog::receipt_schema());
        let click = json!({"kind":"click","ref":"r","dialog":{"type":"prompt","response":"accept","text":"hi"}});
        let receipt = json!({"matched":true,"handled":true,"responseApplied":true,"expired":false});
        assert_valid("browser", "browser_actArguments", &json!({"guestId":"g","title":"Probe","actions":[click]}));
        assert_valid("browser", "providerResult", &json!({"kind":"tab.act","pageGeneration":1,"dialog":receipt}));
        assert_valid("browser", "providerResult", &json!({"kind":"tab.actBatch","steps":[{"status":"done","dialog":receipt}]}));
        let mut invalid = click.clone();
        invalid["dialog"]["response"] = json!("dismiss");
        assert!(!validator("browser","action").unwrap().is_valid(&invalid));
    }

    #[test]
    fn browser_schema_snapshot_and_strict_owner_model_boundaries() {
        use sha2::{Digest,Sha256};
        let schema=SCHEMAS.iter().find(|s|s.name=="browser").unwrap();
        assert_eq!(format!("{:x}",Sha256::digest(schema.text.as_bytes())),"a02db4a0437fbdd0509a35db9d9f6ea979d6791f12ef838529cc01ad40b36d2d");
        assert_valid("browser","heartbeatRequest",&json!({"ownerActivity":true}));
        assert_valid("browser","heartbeatRequest",&json!({}));
        assert!(!validator("browser","heartbeatRequest").unwrap().is_valid(&json!({"ownerActivity":true,"timestamp":1})));
        let mut observations = json!({"tabs":[{"leaseId":"lease","committedUrl":null,"title":"","pageGeneration":1,
            "loading":false,"controller":"owner","availability":"paused"}]});
        assert_valid("browser","heartbeatRequest",&observations);
        observations["tabs"][0]["controller"] = json!("unknown");
        assert!(!validator("browser","heartbeatRequest").unwrap().is_valid(&observations));
        assert_valid("browser","registration",&json!({"deviceId":"d","hostId":"local","providerId":"browser","executor":"inApp"}));
        let registration = json!({"deviceId":"d","hostId":"local","providerId":"browser","executor":"inApp",
            "capabilities":["browser-identities-v1","future.feature"]});
        assert_valid("browser", "registration", &registration);
        let mut duplicate = registration;
        duplicate["capabilities"] = json!(["browser-identities-v1", "browser-identities-v1"]);
        assert!(!validator("browser", "registration").unwrap().is_valid(&duplicate));
        assert_valid("browser", "agentCommand", &json!({"requestId":"list","tool":"browser_identities","arguments":{}}));
        assert_valid("browser", "actor", &json!({"kind":"director","projectId":"private-project"}));
        assert_valid("browser", "grant", &json!({"deviceId":"d","guestId":"g","cutexSessionId":"s","title":"Page",
            "url":"about:blank","source":{"kind":"agent-claim","requestId":"claim"}}));
        assert_valid("browser", "providerResult", &json!({"kind":"tabs.claim","tab":{"guestId":"g","url":"about:blank",
            "title":"Page","pageGeneration":1,"identity":{"kind":"owner","name":"Work"}}}));
        assert_valid("browser","agentCommand",&json!({"requestId":"r","tool":"browser_act","arguments":{"title":"Submit","guestId":"g","action":{"kind":"click","ref":"r1"}}}));
        assert!(!validator("browser","agentCommand").unwrap().is_valid(&json!({"requestId":"r","tool":"browser_read","arguments":{"title":"Observe","guestId":"g","leaseId":"spoof"}})));
        let command = validator("browser", "agentCommand").unwrap();
        let mut release = json!({"requestId":"release","tool":"browser_release","arguments":{"title":"Release","guestId":"g"}});
        assert!(command.is_valid(&release));
        release["arguments"]["leaseId"] = json!("spoof");
        assert!(!command.is_valid(&release));
        release["arguments"]["leaseId"] = json!("bl-0123456789abcdef0123456789abcdef");
        assert!(command.is_valid(&release));
        release["tool"] = json!("browser_read");
        assert!(!command.is_valid(&release));
        assert!(!validator("browser","grant").unwrap().is_valid(&json!({"deviceId":"d","guestId":"g","cutexSessionId":"s","title":"Page","url":"about:blank","source":{"kind":"owner","partition":"spoof"}})));
        assert_valid("browser","deviceResult",&json!({"dispatchSeq":1,"target":{"hostId":"local","deviceId":"d","guestId":"g"},"operationKind":"tab.snapshot","status":"succeeded","metadataOnly":true}));
        assert_valid("browser","settings",&json!({"agentOpenApproval":"off","heartbeatMs":10000,"offlineMs":30000,"leaseIdleSecs":1800,"imageRetainSecs":120,"imageRetainBytes":67108864}));
        assert_valid("browser","profilePatch",&json!({"browserTools":false}));
    }

    #[test]
    fn browser_evidence_schema_is_closed_at_each_boundary() {
        let check = |definition| validator("browser", definition).unwrap();
        let provider = check("providerResult");
        let mut node = json!({"ref":"r","role":"checkbox","name":"","checked":"mixed","disabled":false,"level":1});
        for kind in ["tab.snapshot", "tab.find"] {
            let read = |node: &Value| json!({"kind":kind,"pageGeneration":1,"snapshotId":1,
                "url":"about:blank","nodes":[node],"truncated":false});
            assert!(provider.is_valid(&read(&node)));
            node["checked"] = Value::Null;
            assert!(!provider.is_valid(&read(&node)));
            node["checked"] = json!(false);
            node["level"] = json!(65);
            assert!(!provider.is_valid(&read(&node)));
            node["level"] = json!(64);
        }
        let act = |evidence| json!({"kind":"tab.act","pageGeneration":1,"evidence":evidence});
        assert!(provider.is_valid(&act(json!({"after":["a"],"upAck":true,"verified":false}))));
        for bad in [Value::Null, json!({"unknown":true}), json!({"downAck":false}),
            json!({"redacted":true,"after":false}), json!({"redacted":true,"changed":false}), json!({"after":["大".repeat(513)]})] {
            assert!(!provider.is_valid(&act(bad.clone())), "{bad}");
        }
        let step = check("batchStep");
        assert!(step.is_valid(&json!({"status":"done","value":false,"evidence":{"verified":false}})));
        assert!(!step.is_valid(&json!({"status":"done","value":"sample","evidence":{"redacted":true}})));
        assert!(step.is_valid(&json!({"status":"failed","code":"outcome_unknown","evidence":{"downAck":true}})));
        assert!(!step.is_valid(&json!({"status":"not_run","evidence":{"downAck":true}})));
        let mut failure = json!({"dispatchSeq":1,"target":{"hostId":"local","deviceId":"d","guestId":"g"},
            "operationKind":"tab.act","status":"outcome_unknown",
            "error":{"code":"outcome_unknown","detail":{"reason":"input_ack_lost","evidence":{"downAck":true}}}});
        let device = check("deviceResult");
        assert!(device.is_valid(&failure));
        failure["operationKind"] = json!("tab.find");
        assert!(!device.is_valid(&failure));
        failure["operationKind"] = json!("tab.act");
        failure["error"]["detail"]["evidence"]["unknown"] = json!(true);
        assert!(!device.is_valid(&failure));
        let status = check("commandStatus");
        assert!(status.is_valid(&json!({"requestId":"r","status":"outcome_unknown","steps":[
            {"status":"failed","evidence":{"downAck":true}},{"status":"not_run"}
        ]})));
        assert!(!status.is_valid(&json!({"requestId":"r","status":"outcome_unknown","evidence":{"before":true}})));
    }

    #[test]
    fn browser_locator_export_preserves_strict_find_boundaries() {
        let command = validator("browser", "agentCommand").unwrap();
        let mut input = json!({"requestId":"r","tool":"browser_find","arguments":{
            "title":"Save","guestId":"g","query":{"locator":[{"by":"css","value":"li.item[data-test=one]"},
                {"by":"role","value":"button","name":"Save"}],"strict":true,"state":"actionable","timeoutMs":8000}}});
        assert!(command.is_valid(&input));
        input["arguments"]["query"]["text"] = json!("mixed");
        assert!(!command.is_valid(&input));
        let provider = validator("browser", "providerResult").unwrap();
        let mut result = json!({"kind":"tab.find","pageGeneration":1,"snapshotId":1,"url":"about:blank",
            "nodes":[],"truncated":false,"match":{"count":0,"matched":true,"elapsedMs":1}});
        assert!(provider.is_valid(&result));
        result["match"]["extra"] = json!(true);
        assert!(!provider.is_valid(&result));
        result["match"] = json!({"count":101,"matched":false,"elapsedMs":1,"reason":"limit"});
        result["nodes"] = json!(vec![json!({"ref":"r","role":"button","name":"Save"});101]);
        assert!(!provider.is_valid(&result));
    }

    #[test]
    fn browser_files_schema_limits_extended_event_to_selection() {
        let validator = validator("browser", "event").unwrap();
        let file = json!({"fileRef":"cutex:file/id","name":"sample.pdf","bytes":0,"sha256":"0".repeat(64)});
        let mut frame = json!({"version":1,"providerId":"browser","deviceId":"d",
            "connectionGeneration":"00000000-0000-4000-8000-000000000000",
            "kind":"command","requestId":"r","dispatchSeq":1,"remainingMs":225000,
            "cutexSessionId":"s","turnId":"t","target":{"hostId":"local","deviceId":"d","guestId":"g"},
            "title":"Attach","leaseId":"bl-fixture","purpose":"agent",
            "operation":{"kind":"tab.files","mode":"set","ref":"r1","files":[file]}});
        assert!(validator.is_valid(&frame), "{frame}");
        frame["remainingMs"] = json!(225001);
        assert!(!validator.is_valid(&frame));
        frame["remainingMs"] = json!(30001);
        frame["operation"]["checkOnly"] = json!(true);
        assert!(!validator.is_valid(&frame));
        for operation in [json!({"kind":"tab.files","mode":"downloads"}), json!({"kind":"tab.snapshot"})] {
            frame["operation"] = operation;
            frame["remainingMs"] = json!(30001);
            assert!(!validator.is_valid(&frame));
            frame["remainingMs"] = json!(30000);
            assert!(validator.is_valid(&frame));
        }
    }

    #[test]
    fn browser_files_export_forbids_unverified_arguments_and_malformed_downloads() {
        let command = validator("browser", "agentCommand").unwrap();
        let mut request = json!({"requestId":"r","tool":"browser_files","arguments":{
            "title":"Attach report","guestId":"g","mode":"set","ref":"r1","fileRefs":["cutex:file/id"]}});
        assert!(command.is_valid(&request));
        request["arguments"]["files"] = json!([]);
        assert!(!command.is_valid(&request));

        let operation = validator("browser", "operation").unwrap();
        let file = json!({"fileRef":"cutex:file/id","name":"résumé.pdf","bytes":0,"sha256":"0".repeat(64)});
        assert!(operation.is_valid(&json!({"kind":"tab.files","mode":"set","ref":"r1","files":[file]})));
        assert!(!operation.is_valid(&json!({"kind":"tab.actBatch","actions":[{"kind":"tab.files","mode":"downloads"}]})));

        let response = validator("browser", "providerResult").unwrap();
        let mut body = json!({"kind":"tab.files","mode":"downloads","downloads":[{
            "downloadId":"a".repeat(32),"name":"résumé.pdf","state":"completed","receivedBytes":0,"file":file}]});
        assert!(response.is_valid(&body));
        body["downloads"][0]["file"]["name"] = json!("/tmp/path");
        assert!(!response.is_valid(&body));
        body["downloads"][0]["file"] = file;
        body["downloads"][0]["state"] = json!("pending");
        assert!(!response.is_valid(&body));
    }

    #[test]
    fn profile_relay_runtimes_schema_snapshot_matches_real_profiles_and_presets() {
        use sha2::{Digest, Sha256};
        let schema = SCHEMAS.iter().find(|s| s.name == "profile-relay-runtimes").unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(schema.text.as_bytes())), "2049171578c2e16b1b9f64143ca8c52b3145e299eab74c98d4225444ac7dfd93");
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        for body in [
            json!({"name":"ds","kind":"apiKey","preset":"deepseek"}),
            json!({"name":"ds relay","kind":"apiKey","preset":"deepseek","baseUrl":"https://relay.example/v1"}),
            json!({"name":"gpt","kind":"chatgpt"}),
            json!({"name":"dsh","kind":"dsh","interfaceBaseUrls":{"deepseekNative":"https://api.deepseek.com/anthropic"}}),
            // profile-relay-runtimes wiring: relay addresses for DSH and Kimi Code.
            json!({"name":"dsh relay","kind":"dsh","interfaceBaseUrls":{"deepseekNative":"https://relay.example/anthropic"}}),
            json!({"name":"ds relay dsh","kind":"apiKey","preset":"deepseek","baseUrl":"https://relay.example/v1",
                "interfaceBaseUrls":{"deepseekNative":"https://relay.example/anthropic"}}),
            json!({"name":"relay_profile","kind":"apiKey","preset":"moonshot","baseUrl":"https://relay.example/v1"}),
        ] {
            let created = super::super::profiles_api::create_from_body(&serde_json::to_vec(&body).unwrap()).unwrap();
            assert_valid("profile-relay-runtimes", "profileFields", &created["profile"]);
        }
        for preset in crate::profiles::providers::presets_json().as_array().unwrap() {
            assert_valid("profile-relay-runtimes", "presetFields", preset);
        }
        assert_valid("profile-relay-runtimes", "interfaceBaseUrlsWrite", &json!({"interfaceBaseUrls":{"deepseekNative":null}}));
        assert_valid("profile-runtime-variants", "variantCreate", &json!({"runtime":"dsh","baseUrl":"https://relay.example/anthropic"}));
        assert_valid("profile-runtime-variants", "variantPatch", &json!({"baseUrl":null}));
        assert!(!validator("profile-relay-runtimes", "interfaceBaseUrlsWrite").unwrap()
            .is_valid(&json!({"interfaceBaseUrls":{"chatgptLogin":"https://x.example"}})));
    }

    #[test]
    fn every_schema_compiles_and_every_definition_is_reachable_by_name() {
        for schema in SCHEMAS {
            let value: Value = serde_json::from_str(schema.text).unwrap();
            assert_eq!(
                value["$schema"], "https://json-schema.org/draft/2020-12/schema",
                "{}",
                schema.name
            );
            assert_eq!(
                value["$id"],
                format!("urn:cutex:management-v2:{}", schema.name)
            );
            assert!(!schema.text.contains('\r'), "{} must stay LF", schema.name);
            jsonschema::options()
                .with_draft(jsonschema::Draft::Draft202012)
                .build(&value)
                .unwrap_or_else(|error| panic!("{}: {error}", schema.name));
            for definition in value["$defs"].as_object().unwrap().keys() {
                validator(schema.name, definition).unwrap();
            }
        }
    }

    #[test]
    fn pinned_selection_error_details_match_their_exported_code() {
        use crate::profiles::pinned_selection::{CODE, UPGRADE_CODE, Unavailable};

        let validator = validator("error", "errorBody").unwrap();
        for (code, details) in [
            (CODE, Unavailable::model("fixture", None).details()),
            (UPGRADE_CODE, json!({"requiredCapability": "offlineLaunchSelection"})),
        ] {
            let mut envelope = json!({
                "contractVersion": 2,
                "error": {"source": "cutex", "code": code, "message": "fixture",
                    "retryable": false, "details": details}
            });
            assert!(validator.is_valid(&envelope), "{envelope}");
            envelope["error"]["retryable"] = json!(true);
            assert!(!validator.is_valid(&envelope));
            envelope["error"]["retryable"] = json!(false);
            envelope["error"]["details"] = json!({});
            assert!(!validator.is_valid(&envelope));
        }
    }

    #[test]
    fn continuation_conditions_export_only_public_wait_facts() {
        let schema: Value = serde_json::from_str(SCHEMAS.iter().find(|s| s.name == "asks").unwrap().text).unwrap();
        let summary = jsonschema::validator_for(&schema["$defs"]["askSummary"]["properties"]["continuationWait"]).unwrap();
        let detail = validator("asks", "askDetail").unwrap();
        for kind in ["after", "children", "jobs", "command", "processExit", "file", "http", "interrupted"] {
            let mut wait = json!({"state":"waiting","kind":kind,"since":null,"nextWakeAt":null});
            assert!(summary.is_valid(&wait));
            wait["deadlineAt"] = json!("2026-12-28T05:00:00Z");
            assert!(summary.is_valid(&wait));
            assert!(detail.is_valid(&json!({"ask":{"continuationWait":wait}})));
            for field in ["argv","path","url","pid","startedAt","output","waitingFor"] {
                let mut private = wait.clone();
                private[field] = json!("private");
                assert!(!summary.is_valid(&private));
                assert!(!detail.is_valid(&json!({"ask":{"continuationWait":private}})));
            }
        }
    }

    #[test]
    fn ask_handover_view_fields_are_exported_optional_and_match_real_views(){
        use crate::asks::{model::route::{pin,Pin},store::{AskState,tests::new_ask}};
        let mut state=AskState::default();
        let (ask,_)=state.create_ask(new_ask("handover-schema","brief"),chrono::Utc::now()).unwrap();
        let schema:Value=serde_json::from_str(SCHEMAS.iter().find(|s|s.name=="asks").unwrap().text).unwrap();
        for shape in [&schema["$defs"]["askSummary"],&schema["$defs"]["askDetail"]["properties"]["ask"]]{
            for field in ["controller","originallyRequestedBy","controlError","controlHistorical"]{
                assert!(shape["properties"].get(field).is_some(),"exported property {field}");
                assert!(!shape["required"].as_array().is_some_and(|required|required.iter().any(|value|value==field)),"old records need no {field}");
            }
        }
        for controller in [Ok(Some("new-director".into())),Err("handover_pending_review")]{
            pin(&ask.ask_id,Pin{controller,history:vec![],questions:None});
            let summary=crate::asks::view::summary(&state,&ask);
            assert_valid("asks","askSummary",&summary);
            assert_valid("asks","askDetail",&json!({"ask":crate::asks::view::owner_view(&state,&ask)}));
            assert!(summary.get("controller").is_some() && summary.get("originallyRequestedBy").is_some());
        }
    }

    #[test]
    fn peer_wire_schemas_accept_additive_fields_and_unknown_states() {
        assert_valid(
            "peers",
            "createAsk",
            &json!({
                "schemaVersion":1,"requester":{"cutexSessionId":"remote","extra":true},
                "target":"worker","title":"brief","text":"hello","requestSha256":"digest",
                "futureOption":42,"options":{"ifBusy":"futureMode","futureOption":true}
            }),
        );
        assert_valid(
            "peers",
            "snapshot",
            &json!({
                "schemaVersion":1,"askId":"ask-fixture","revision":2,
                "execution":"futureState","hold":{"reason":"futureHold","extra":true},
                "closed":"futureOutcome","review":"futureReview","interruptReason":"futureReason",
                "extra":true,"answer":{"answerId":"answer-fixture","askId":"ask-fixture",
                    "attempt":1,"revision":1,"status":"futureStatus","bytes":0,"createdAt":"now","extra":true}
            }),
        );
        let value: Value =
            serde_json::from_str(SCHEMAS.iter().find(|s| s.name == "peers").unwrap().text).unwrap();
        assert_eq!(
            value["$defs"]["policy"]["properties"]["inbound"]["properties"]["review"]["default"],
            "always"
        );
        assert_eq!(
            value["$defs"]["settings"]["properties"]["connectTimeoutSecs"]["default"],
            5
        );
        assert_eq!(
            value["$defs"]["settings"]["properties"]["readTimeoutSecs"]["default"],
            30
        );
    }

    #[test]
    fn schema_index_keeps_build_features_without_advertising_local_services() {
        let index = index();
        let features = index["capabilities"].as_array().unwrap();
        let has = |name: &str| features.iter().any(|feature| feature == name);
        for name in [
            "schema-export",
            "delegation-continuation-conditions-v1",
            "personal-assistants-communications-v1",
            "pa-message-wake-v1",
            "profile-relay-runtimes",
        ] {
            assert!(has(name), "{name}");
        }
        let linux = cfg!(target_os = "linux");
        for name in ["inbound-mail", "nci-mail-address"] {
            assert_eq!(has(name), linux, "{name}");
        }
        for name in ["nci-verification", "nci-host-keygen"] {
            assert_eq!(has(name), linux && cfg!(feature = "nci-qstat"), "{name}");
        }
        for name in [
            "personal-assistants-agent-v1",
            "dsh-runtime",
            "job-external",
            "job-source-nci",
            "input-ledger-v1",
            "asks-short-id-lookup-v1",
        ] {
            assert!(!has(name), "{name}");
        }
    }

    #[test]
    fn export_writes_schemas_and_index() {
        let dir =
            std::env::temp_dir().join(format!("cutex-schema-export-{}", uuid::Uuid::new_v4()));
        let written = export(&dir).unwrap();
        assert_eq!(written.len(), SCHEMAS.len() + 1);
        let index: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("index.json")).unwrap())
                .unwrap();
        let names: Vec<&str> = index["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        for expected in [
            "sessions",
            "bootstrap",
            "events",
            "approvals",
            "asks",
            "notifications",
            "summary",
            "pair",
            "runtime-packages",
            "personal-assistant-project-rules",
        ] {
            assert!(names.contains(&expected), "{expected}");
            assert!(dir.join(format!("{expected}.json")).is_file());
        }
        assert!(index["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c == "schema-export"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn real_resources_match_their_schemas() {
        let asks=SCHEMAS.iter().find(|s|s.name=="asks").unwrap();
        assert!(!asks.text.contains('\r'));
        { use sha2::{Digest,Sha256}; assert_eq!(format!("{:x}",Sha256::digest(asks.text.as_bytes())),"0d602690f5f00d0a9ca793a089e12f3426c4a54c1672ff1378c16d7896d11cfb"); }
        use crate::management::v2::model::{
            EventCorrelation, EventEnvelope, EventSource, NativeMessage, NativeMessageKind,
        };
        let envelope = EventEnvelope {
            contract_version: 2,
            event_id: "e1".into(),
            cursor: "c1".into(),
            stream_id: "s1".into(),
            sequence: 1,
            received_at: "2026-10-08T00:00:00Z".into(),
            cutex_session_id: "cutex.a".into(),
            host_id: "h".into(),
            source: EventSource::AppServer,
            sensitivity: "owner".into(),
            schema: None,
            correlation: EventCorrelation::default(),
            native: Some(NativeMessage {
                kind: NativeMessageKind::Notification,
                message: json!({"method":"turn/started","params":{}}),
            }),
            cutex: None,
        };
        assert_valid(
            "events",
            "eventEnvelope",
            &serde_json::to_value(&envelope).unwrap(),
        );

        let approval = crate::approvals::ApprovalRecord {
            approval_id: "ap1".into(),
            kind: crate::approvals::ApprovalKind::AgentProfile,
            reason: "profile_requires_approval".into(),
            requester_cutex_session_id: "cutex.a".into(),
            requester_name: Some("Eva".into()),
            project_id: None,
            summary: "Launch".into(),
            details: json!({}),
            request_sha256: "00".into(),
            state: crate::approvals::ApprovalState::Pending,
            created_at: "2026-10-08T00:00:00Z".into(),
            decided_at: None,
            note: None,
            decided_by: Some(crate::approvals::ApprovalDecider {
                by: "owner".into(),
                connection: Some("loopback".into()),
                peer: None,
                client: [("app".to_string(), "cutex-desktop".to_string()), ("input".to_string(), "pointer".to_string())].into(),
            }),
            consumed_at: None,
            wait: Some(crate::approvals::ApprovalWait {
                id: "w".into(),
                started_at: "2026-10-08T00:00:00Z".into(),
                until: "2026-10-08T00:02:00Z".into(),
                thread_id: Some("t".into()),
                turn_id: None,
                ended_at: None,
                end: None,
            }),
            risk: Some(crate::approvals::ApprovalRisk::Medium),
            matched_rule_id: None,
            auto_decision: false,
            rule_revision: None,
        };
        assert_valid(
            "approvals",
            "approvalList",
            &json!({"hostId": "h", "approvals": [approval]}),
        );

        let summary = crate::management::v2::summary::agent_row(
            &json!({
                "cutexSessionId": "cutex.a", "displayName": "Eva", "lifecycle": "active",
                "runtime": {"status": "online", "activeTurnId": null, "runtimeGeneration": 1},
            }),
            None,
            &[
                json!({"kind":"approval","id":"native:1","title":"ls","at":"2026-10-08T00:00:00Z"}),
                json!({"kind":"delegationFailed","id":"ask-1","title":"x","at":"2026-10-08T00:00:00Z","level":"needsYou"}),
            ],
            None,
        )
        .unwrap();
        assert_valid("summary", "agent", &summary);
        let mut bogus = summary.clone();
        bogus["status"] = json!("sleeping");
        assert!(
            !validator("summary", "agent").unwrap().is_valid(&bogus),
            "schemas must reject wrong values"
        );
        assert_valid(
            "summary",
            "summaryEvent",
            &json!({"name": "cutex/summary/agentChanged", "data": {"agent": summary}}),
        );
        assert_valid(
            "pair",
            "pairingCode",
            &json!({
                "code": "ABCD-EFGH", "expiresAt": "2026-10-08T00:10:00.000Z", "label": null, "hostId": "WINBOX", "instanceId": "ci-test-instance",
                "urls": ["http://100.64.0.27:24270"],
                "qr": crate::management::v2::pairing::qr_payload("WINBOX", "ci-test-instance", &["http://100.64.0.27:24270".to_string()], "ABCD-EFGH"),
            }),
        );
    }
}
