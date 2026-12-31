//! `GET /v2/capabilities`: version and feature discovery for clients.

use serde_json::json;
use serde_json::Value;

pub(super) const PROJECT_COLOR_HEX: (&str, &str) = ("project-color-hex", "projectColorHex");
pub(super) const PROJECT_WORKSPACE_ROOT: (&str, &str) = ("project-workspace-root", "projectWorkspaceRoot");

/// Additive Management features beyond the frozen v2 baseline. Clients
/// feature-detect on these strings (and the boolean `features` map).
pub const MANAGEMENT_FEATURES: &[(&str, &str)] = &[
    super::voice::FEATURE,
    ("agent-reach-v1", "agentReachV1"),
    ("service-notifications-v1", "serviceNotificationsV1"),
    (super::service_notification_receivers::FEATURE, "serviceNotificationReceiversV1"),
    (super::project_table::FEATURE, "projectTableSummaryV1"),
    (super::project_batch::FEATURE, "projectLifecycleBatchV1"),
    ("project-permanent-delete-v1", "projectPermanentDeleteV1"),
    // r290 P6
    ("project-board-summary-v1","projectBoardSummaryV1"),
    ("delegation-steps-v1","delegationStepsV1"),
    ("delegation-quiet-v1","delegationQuietV1"),
    ("project-director-progress-v1","projectDirectorProgressV1"),
    // r290 P5 schedules.
    (crate::schedules::CAPABILITY, "recurringSchedulesV1"),
    (crate::personal_assistants::CAPABILITY, "personalAssistantsLocalV1"),
    (crate::personal_assistants::calendar_subscription::FEATURE, "paCalendarSubscription"),
    (crate::personal_assistants::readiness::FEATURE, "personalAssistantsReadinessV1"),
    (crate::personal_assistants::runtime_policy::FEATURE, "personalAssistantsAgentV1"),
    (crate::personal_assistants::phase1::SCOPE_FEATURE, "personalAssistantsScopeRulesV1"),
    (crate::personal_assistants::project_scope::FEATURE, "personalAssistantsProjectScopeV1"),
    (crate::personal_assistants::project_rules::FEATURE, "personalAssistantsProjectRulesV1"),
    (crate::personal_assistants::project_admin::FEATURE, "personalAssistantsProjectAdminV1"),
    (crate::personal_assistants::project_admin::CREATION_FEATURE, "personalAssistantsProjectCreationV1"),
    (crate::personal_assistants::standalone::FEATURE, "personalAssistantsStandaloneV1"),
    (crate::personal_assistants::parity::FEATURE, "paParityV1"),
    (crate::personal_assistants::profile_access::FEATURE, "personalAssistantsProfileAccessV1"),
    (crate::personal_assistants::profile_access::ALL_FEATURE, "personalAssistantsProfileAccessAllV1"),
    (crate::personal_assistants::owner_settings::FEATURE, "personalAssistantsOwnerSettingsV1"),
    (crate::personal_assistants::phase1::BRIEF_FEATURE, "personalAssistantsBriefV1"),
    (crate::personal_assistants::phase1::REMINDER_FEATURE, "personalAssistantsRemindersWriteV1"),
    ("owner-pins-create-v1", "ownerPinsCreateV1"),
    (crate::owner_pins::ANSWERS_CAPABILITY, "ownerPinAnswers"),
    (crate::member_requests::FEATURE, "projectMemberRequests"),
    ("personal-assistants-recurring-v1", "personalAssistantsRecurringV1"),
    ("personal-assistants-qualified-project-refs-v1", "personalAssistantsQualifiedProjectRefsV1"),
    ("personal-assistants-owner-views-v1", "personalAssistantsOwnerViewsV1"),
    (crate::personal_assistants::overview::FEATURE, "personalAssistantsOverviewV1"),
    (crate::personal_assistants::overview::ATTENTION_FEATURE, "personalAssistantsAttentionV1"),
    (super::agent_bus_state::history::CAPABILITY, "bootstrapBoundedBus"),
    (super::session_paths::CAPABILITY, "sessionPathReapproval"),
    ("agent-memory-injection", "agentMemoryInjection"),
    ("human-agent-avatar-mode", "humanAgentAvatarMode"),
    // 2026-11-03: design 056 phase 1 (r275), opaque per-person layout sections.
    ("user-layout", "userLayout"),
    // 2026-11-04: session resources carry `activity.lastTurnError {turnId,
    // message, code, codexErrorInfo, at, consecutive}` or null: the last turn
    // that ended `failed` (Codex and Claude runtimes), cleared by a later
    // `completed` turn, kept by `interrupted`, persisted with the session
    // activity. `code`: refresh_token_reused | unauthorized | the
    // codexErrorInfo string / single object key | other. Failures of the
    // unauthorized family notify the owner (system notice `turnAuthFailed`,
    // at most once per profile per rolling hour).
    ("turn-error-surface", "turnErrorSurface"),
    // r266 controls; continuation child kinds are discovered separately.
    ("delegation-routing-v1", "delegationRoutingV1"),
    ("delegation-review-refs", "delegationReviewRefs"),
    ("delegation-tree-stop-v1", "delegationTreeStopV1"),
    ("project-run-control-v1", "projectRunControlV1"),
    ("delegation-continuation-v1", "delegationContinuationV1"),
    ("delegation-continuation-approval-v1", "delegationContinuationApprovalV1"),
    ("delegation-continuation-stall-v1", "delegationContinuationStallV1"),
    ("agent-activity-v1", "agentActivityV1"),
    // r290 P10 (A1): GET /v2/project-actions/{actionId}?kind=&entity= and
    // POST .../settle: one owner receipt lookup for every project-panel
    // lifecycle action (project_action_receipts.rs).
    (super::project_action_receipts::FEATURE, "projectActionReceiptsV1"),
    ("stop-answer-admission-v1", "stopAnswerAdmissionV1"),
    ("ask-stop-settlement-v1", "askStopSettlementV1"),
    ("agent-bus-message-settlement-v1", "agentBusMessageSettlementV1"),
    (
        crate::management::v2::agent_bus_settlement_model::STALE_ACK_FEATURE,
        "agentBusStaleAckSettlementV1",
    ),
    (super::question_answers::FEATURE, "userInputOptionsV1"),
    (super::interaction_history::FEATURE, "sessionInteractionHistoryV1"),
    ("image-input-steering", "imageInputSteering"),
    ("live-text-deltas", "liveTextDeltas"),
    // Dedicated home TLS entry and owner-local CSR registry.
    ("home-relay-mtls-v1", "homeRelayMtlsV1"),
    ("relay-pairing-v2", "relayPairingV2"),
    ("relay-enrollment-admin-v1", "relayEnrollmentAdminV1"),
    ("relay-pairing-switch-v1", "relayPairingSwitchV1"),
    ("relay-service-channel-v1", "relayServiceChannelV1"),
    ("relay-workspace-files-v1", "relayWorkspaceFilesV1"),
    ("director-address", "directorAddress"),
    ("director-change-notices", "directorChangeNotices"),
    ("director-handover", "directorHandover"),
    ("management-start-adoption", "managementStartAdoption"),
    // GET /v2/sessions?includeHidden=true and hidden exact-ID resolution (root).
    ("include-hidden", "includeHidden"),
    // cutex/session/metadata/update + note/avatar/displayNameOverride.
    ("session-metadata", "sessionMetadata"),
    ("session-background-work", "sessionBackgroundWork"),
    ("claude-runtime-diagnostics-v1", "claudeRuntimeDiagnosticsV1"),
    // Project workspace_root (set_workspace_root mutation, summaries).
    ("project-workspace-root", "projectWorkspaceRoot"),
    ("storage-default-directories-v1", "storageDefaultDirectoriesV1"),
    ("storage-temp-root-recovery-v1", "storageTempRootRecoveryV1"),
    ("storage-directory-root-recovery-v1", "storageDirectoryRootRecoveryV1"),
    ("storage-workspace-migrations-v1", "storageWorkspaceMigrationsV1"),
    // POST /v2/human/agents.
    ("human-create-agent", "humanCreateAgent"),
    ("managed-worktrees-create-v1", "managedWorktreesCreateV1"),
    ("managed-worktrees-ownership-v1", "managedWorktreesOwnershipV1"),
    ("quick-chat-promote-v1", "quickChatPromoteV1"),
    // POST /v2/human/sessions (quick chats: owned sessions, scratch cwd) and the
    // optional `launch` overrides object on POST /v2/human/{agents,sessions}.
    ("human-create-session", "humanCreateSession"),
    // /v2/settings newThreadDefaults {agent, quickChat}: sandbox, approvalPolicy,
    // networkAccess, writableRoots for newly created threads.
    ("new-thread-defaults", "newThreadDefaults"),
    // GET /v2/profiles/{profile}/quota, GET|PUT /v2/profiles/{profile}/quota-config.
    ("profile-quota", "profileQuota"),
    ("profile-quota-alert-mode-v1", "profileQuotaAlertModeV1"),
    (crate::agent_management::profile_scope::FEATURE, "projectProfileScopeV1"),
    (crate::agent_management::profile_scope::ULTRAFAST_FEATURE, "projectProfileUltrafastPolicyV1"),
    ("same-service-profile-switch-v1", "sameServiceProfileSwitchV1"),
    // Quota config `display_label` (any printable text, <= 6 columns, CJK = 2,
    // e.g. 「余额」) in GET|PUT quota-config, and gauges' `displayLabel`
    // (show it instead of `label` when set). `label` stays 1-6 ASCII
    // letters/digits (older releases check it on every read); a non-ASCII
    // `label` in a PUT becomes the display label, `label` is then derived.
    ("quota-display-label", "quotaDisplayLabel"),
    // Design 041: profile "auto:<providerFamily>" in agent_create /
    // member_replace / POST /v2/human/agents picks an opted-in profile of
    // that provider (bare "auto" refused); reply `profilePick` (Human) /
    // `result.profile_pick` (agent bus); profile `autoPick` (GET|PATCH);
    // GET /v2/profile-auto-pick preview; names auto / auto:… reserved.
    ("profile-auto-pick", "profileAutoPick"),
    ("profile-quota-agents-v1", "profileQuotaAgentsV1"), // r290 P12.
    // GET /v2/profiles, GET|PATCH /v2/profiles/{profile}.
    ("profiles-api", "profilesApi"),
    // GET|PATCH /v2/settings.
    ("settings-api", "settingsApi"),
    // GET|PUT /v2/user-instructions.
    ("user-instructions", "userInstructions"),
    // cutex/session/profile/switch + allowSessionSwitch profile option.
    ("profile-switch", "profileSwitch"),
    // cutex/session/history/revert (live revert, no runtime restart).
    ("session-history-revert", "sessionHistoryRevert"),
    ("session-files-revert", "sessionFilesRevert"),
    // GET /v2/profiles/{p}/models, POST .../models/discover, PATCH|DELETE .../models/{id}, POST .../models/{id}/reset.
    ("profile-models", "profileModels"),
    ("profile-model-visibility", "profileModelVisibility"),
    // requestModel bindings and official catalog edits, gated by each profile's
    // modelVariantsSupported (the selected verified native server capability).
    ("profile-model-variants", "profileModelVariants"),
    // r290 P13
    ("profile-model-context-v1", "profileModelContextV1"),
    // Per-entry model display names: /v2/profiles items `modelDisplayNames`
    // {modelId: name}, PATCH `modelDisplayNames` {modelId: name | null} (merge;
    // null removes), GET .../models `models[].entryDisplayName`. Display only.
    ("profile-model-display-names", "profileModelDisplayNames"),
    // Official model lists follow upstream; edits are a per-profile overlay.
    // GET .../models `followsUpstream`, `catalogOverlay {entries, migratedFrom}`,
    // `unavailableModels [{id, requestModel, displayName, entryDisplayName,
    // reason: baseModelMissing|modelMissing}]`, `modelsSource.kind = overlay`
    // with `modelsSource.upstream`; DELETE removes an unavailable entry.
    ("profile-catalog-overlay", "profileCatalogOverlay"),
    // /v2/projects/{id}/memory[...] (root) + launch `# Memory` / `# File references` injection.
    ("project-memory", "projectMemory"),
    ("memory-revert-v1", "memoryRevertV1"),
    ("memory-rewind-release-v1", "memoryRewindReleaseV1"),
    ("memory-created-version-v1", "memoryCreatedVersionV1"),
    ("project-memory-index-v2", "projectMemoryIndexV2"),
    // GET /v2/usage, GET|PUT /v2/usage/prices, GET /v2/usage/quota-history.
    ("usage-ledger", "usageLedger"),
    // GET /v2/{projects,sessions}/{id}/fs/{dir,file,search,watch}.
    ("workspace-fs", "workspaceFs"),
    // GET /v2/{projects,sessions}/{id}/git/{status,diff}.
    ("workspace-git", "workspaceGit"),
    // POST /v2/{projects,sessions}/{id}/terminals, /v2/terminals/*.
    ("terminal", "terminal"),
    // POST /v2/codex/requests (root): allowlisted global codex config methods.
    ("codex-config", "codexConfig"),
    // POST /v2/codex/requests also allows plugin/{list,read,search,install,uninstall}
    // and marketplace/{add,remove,upgrade} on the shared home's local catalog
    // (remote catalog off).
    ("codex-plugins", "codexPlugins"),
    // Settings `codexConfigFollowShared` (default true; old name
    // `codexPluginsFollowShared` still accepted): Codex agents with their own
    // native home launch with the shared home's [plugins], [mcp_servers],
    // skills.config and hooks.state layered over their own config (docs:
    // launch/shared_config.rs).
    ("codex-config-overlay", "codexConfigOverlay"),
    // Scoped MCP: /v2/codex/managed-mcp, /v2/projects/{id}/mcp, /v2/sessions/{id}/mcp[/effective].
    ("scoped-mcp", "scopedMcp"),
    ("registered-mcp", "registeredMcp"),
    // Read-only native thread/read, thread/turns/list, thread/items/list and
    // thread/backgroundTerminals/list on verified Codex sub-agent threads of the
    // bound thread; their live events share the parent session stream.
    ("subagent-threads", "subagentThreads"),
    // GET /v2/sessions/{id}/history?limit=&cursor= (root): stored thread history while offline.
    ("offline-history", "offlineHistory"),
    // cutex/userInput/submit {startIfOffline: true}: queue + start the runtime when offline.
    ("offline-submit", "offlineSubmit"),
    // GET /v2/profiles/{p}/account, POST /v2/profiles/{p}/login, GET .../login/{id},
    // POST .../login/{id}/cancel, POST /v2/profiles/{p}/logout (root, Codex profiles).
    ("profile-login", "profileLogin"),
    // /v2/services[...] (root): services registry, supervision, logs, open;
    // cutex/services/changed host events; service_* agent MCP tools.
    ("services", "services"),
    // Simplified services: no `onDemand` runtime / legacy idleTimeoutMinutes;
    // `open` starts a stopped managed service; PATCH ownerCutexSessionId reassigns
    // (validated against cutex sessions); GET /v2/services?owner=.
    ("services-v2", "servicesV2"),
    ("services-proxy", "servicesProxy"),
    ("services-lifetime", "servicesLifetime"),
    // /v2/settings services.ephemeralIdleMinutes (0 = until owner archive),
    // per-service idleTtlMinutes / pinned, and agent TTL requests bounded by
    // services.ephemeralTtlHours.
    ("services-ephemeral-ttl", "servicesEphemeralTtl"),
    // Persistent purpose plus owner-only grouping, star/order/note,
    // visibility and reversible archive controls.
    ("services-organize", "servicesOrganize"),
    // Services setting `agentPersistentApproval` (ask | off, default ask):
    // whether an agent's persistent-lifetime request raises a service_lifetime
    // approval; managed execution keeps its own managed_service gate.
    ("services-persistent-approval", "servicesPersistentApproval"),
    // Owner-only managed `loginLinkCommand` (a view ticket runs it and sends the
    // browser to the printed one-time loopback URL; response `login`), and
    // `proxyHostHeader: upstream` also moves the proxy host's own Origin to
    // `http://127.0.0.1:<port>` (services whose CSRF / WebSocket gate admits only
    // their loopback origin).
    ("services-login-link", "servicesLoginLink"),
    // POST /v2/services/{slug}/lease accepts `clientLeaseId` (1–128 printable
    // characters): a repeated open with the same key from the same credential
    // renews and returns the live lease it created (no orphan lease from a
    // retried request); the key expires with the lease. No key = a new lease.
    ("services-lease-idempotent", "servicesLeaseIdempotent"),
    // 2026-10-28 project services (cutex-desktop
    // .claude/previews/project-services-proposal-20261028.md): a service has
    // `ownerScope` session | project (records without it: session). A
    // project service (always with a `projectId`) is managed by the owner,
    // by the current Director of its project (resolved live per call, so a
    // new Director manages at once and the old one no longer does) and by
    // its registrant (`ownerCutexSessionId`) while in the project. The owner
    // sets it with PATCH /v2/services/{slug} `{ownerScope, projectId?}`
    // (POST /v2/services takes it too; project without a projectId: 409
    // project_scope_unavailable). Agents: service_register / service_update
    // `scope` (only into project; back to session is owner only),
    // service_list `ownerScope` + `youMayManage`; removing a persistent
    // project service another agent registered asks the owner
    // (managed_service approval, reason project_service_remove). Project
    // services are not reclaimed with their archived registrant and do not
    // block deleting it (the delete clears the registrant).
    ("services-project-scope", "servicesProjectScope"),
    // Owner PATCH /v2/services/{slug} {remoteAccess: bool}; list/view field.
    ("services-remote-access-v1", "servicesRemoteAccessV1"),
    ("service-idle-presets-v1", "serviceIdlePresetsV1"),
    (crate::services::usage::CAPABILITY, "serviceUseRenewalV1"),
    ("services-workers-v1", "servicesWorkersV1"),
    // Owner Management GET /v2/services/{slug}/eligible-owners: all known
    // non-archived sessions, including hidden, unnamed and offline sessions.
    ("services-eligible-owners", "servicesEligibleOwners"),
    // GET /v2/profiles/{p}/models also lists models for profiles without an
    // editable catalog (ChatGPT / official Codex: the native models cache or
    // the native's bundled catalog; Claude: model aliases), with
    // `modelsSource {kind: catalog|nativeCache|nativeBundled|claudeAliases}`
    // and `modelsUnavailableReason`.
    ("profile-models-native", "profileModelsNative"),
    // POST /v2/human/{agents,sessions} `launch.model` / `launch.reasoningEffort`
    // are part of the profile selection: a profile that configures no model
    // can be created from when the request names one.
    ("launch-model-selection", "launchModelSelection"),
    // cutex/turn/stop (interrupt + durable queue pause, no auto-flush while
    // paused), cutex/userInput/queue/{pause,resume}, queue/list `paused`/`pause`,
    // bootstrap `userInputQueuePause`, cutex/userInput/queue{Paused,Resumed},
    // queue items `bypassPause` (management/v2/queue_pause.rs).
    ("queue-pause", "queuePause"),
    // cutex/userInput/submit strategy "queue" on an idle agent (connected,
    // no turn running) starts the turn at once (disposition "started")
    // unless the queue is paused or an ask goes first; older waiting items
    // are flushed first. A result with `queue` carries `paused` (held by a
    // queue pause).
    ("queue-idle-start", "queueIdleStart"),
    ("queue-reorder", "queueReorder"),
    // One durable admission order for owner input, asks and turn-starting deliveries.
    ("admission-order", "admissionOrder"),
    // cutex/turn/stop also holds asks and every ride-along (answers, bus
    // wakes / tells, alarms) until queue resume, asks resume or an owner
    // message that starts / steers a turn: asksPaused `origin: "ownerStop"`,
    // `stopHold`; admission `ridealongsHeld` and nextStep `held`.
    ("stop-holds-ridealongs", "stopHoldsRidealongs"),
    // cutex/userInput/queue/yield: the owner waives the next owner-first
    // opportunity after a ride-along-started turn once; admission
    // `ownerYielded` while armed (in memory, lost on restart).
    ("admission-owner-yield", "admissionOwnerYield"),
    // Admission nextStep rows carry display detail: `from` (sender name;
    // `name@host` + `fromHost` for a cross-host tell; null for an alarm),
    // `preview` (first non-empty line, <= 80 chars) and `askId` for a Job
    // completion bound to a delegation; `label` is the preview (alarm /
    // tell) or a short control-type description (bus) instead of the old
    // generic "Alarm" / "Agent message" / "Bus delivery". Optional
    // `fromCutexSessionId`: the sender's session when it is an agent on this
    // host (a local delegate, a same-host tell; never another host's).
    ("admission-ridealong-detail", "admissionRidealongDetail"),
    ("admission-wait-reasons", "admissionWaitReasons"),
    ("queue-steer", "queueSteer"),
    ("owner-join-delegation", "ownerJoinDelegation"),
    // GET /v2/profiles/{p}/quota reports native rate-limit gauges
    // (`codex-primary`, `codex-secondary`, `codex-credits`, `source:"native"`)
    // for ChatGPT-login profiles without a quota-config, from a persisted
    // snapshot refreshed via a short-lived `account/rateLimits/read` and live
    // `account/rateLimits/updated`; `nativeQuota` metadata; host event
    // `cutex/profile/quota/updated`; settings `profileQuotaRefreshMinutes`.
    ("profile-quota-native", "profileQuotaNative"),
    // Claude profiles: /v2/profiles/{p}/quota serves the subscription usage
    // (source "claude", gauges claude-<n>), refreshed every
    // claudeUsageRefreshMinutes and pushed as cutex/profile/quota/updated.
    ("profile-quota-claude", "profileQuotaClaude"),
    ("profile-quota-cache-only", "profileQuotaCacheOnly"),
    ("auto-thread-titles", "autoThreadTitles"),
    // Delegation tools (agent_delegate / delegation_* / question_answer) and
    // the profile delegationWait option in /v2/profiles.
    ("delegation-tools", "delegationTools"),
    // GET /v2/profiles/{p}/models `modelsSource.native {version, cliSha256}` and
    // `modelsSource.notInBundled` for `nativeCache` lists.
    ("profile-models-native-bundle", "profileModelsNativeBundle"),
    // cutex/session/delete {expectedRevision?} (root): permanent delete of the
    // record + native thread with a recovery copy under runtime/session-deletes/;
    // event cutex/session/deleted; session_referenced / session_busy refusals.
    ("session-delete", "sessionDelete"),
    // r290 P10 (B7): cutex/session/delete {stopFirst: true} (owner): a busy
    // session's turn is stopped (cutex/turn/stop path) and the delete waits
    // for it (bounded); session_busy details carry `canStopFirst`; timeout
    // is `session_stop_timeout` (409, nothing deleted).
    ("session-delete-stop-first", "sessionDeleteStopFirst"),
    // r290 P10 (B8): PATCH /v2/approval-rules/{id} {ownerResume: true}
    // re-enables an unchanged paused high-risk rule without a typed token.
    ("approval-rule-owner-resume", "approvalRuleOwnerResume"),
    // r290 P10 (c): POST /v2/peers {ownHost: true} and
    // POST /v2/peers/{id}/own-host apply the owner-to-owner peer preset.
    ("peer-own-host-preset", "peerOwnHostPreset"),
    ("peer-own-host-revert", "peerOwnHostRevert"),
    (crate::peers::OWNER_PAIR_UPGRADE_FEATURE, "peerOwnerPairUpgradeV1"),
    // With /v2/settings archiveDeleteEmpty enabled, cutex/session/retire of a
    // session that never received input deletes it and answers {deleted: true}.
    ("session-delete-empty-on-archive", "sessionDeleteEmptyOnArchive"),
    // Deleting one Claude agent moves its native history (transcript, sidecar, tasks/,
    // file-history/ and retained account-switch copies) into the session recovery copy under
    // runtime/session-deletes/. Project deletion previews the same paths and removes them.
    ("delete-keeps-recovery-copy", "deleteKeepsRecoveryCopy"),
    // r290 P10 (B4/A8): full-scope owner requests open \\wsl$\…, \\wsl.localhost\…
    // and the /v2/settings `ownerShares` roots (\\server\share or Z:) in GET
    // /v2/fs/file, /v2/fs/dirs, the workspace tree, writable roots, localImage
    // input and owner publish. `ownerShares` PATCH: owner on the host only
    // (403 owner_shares_owner_local_only); `ownerSharesEditable` in the view.
    #[cfg(windows)]
    ("owner-network-shares", "ownerNetworkShares"),
    // r290 P10 (d): POST /v2/artifact-store by a full-scope owner: no
    // workspace containment / credential-name rules (cutex home, preview
    // refusals and size/reference limits stay); 201 body `credentialWarning`.
    ("owner-artifact-publish", "ownerArtifactPublish"),
    // cutex/session/fork {afterTurnId?, name?} (root): new agent bound to a
    // forked native thread; result carries the new session; event
    // cutex/session/forked on the source.
    ("session-fork", "sessionFork"),
    // Independent owner notes and transient Codex Side conversations.
    ("notes", "notes"),
    ("side-chat", "sideChat"),
    // POST /v2/profiles {name, kind?: chatgpt|claude|apiKey (default apiKey),
    // preset?, baseUrl?, model?, apiKey?} (201, ProfileDetail) and
    // GET /v2/profile-presets (API-key provider presets).
    ("profile-create", "profileCreate"),
    // POST /v2/profiles/{p}/duplicate {name}: copies settings, never credentials.
    ("profile-duplicate", "profileDuplicate"),
    // DELETE /v2/profiles/{p}: 409 profile_in_use {sessions} / profile_is_default;
    // files moved to <config dir>/deleted-profiles/<ts>-<id>/.
    ("profile-delete", "profileDelete"),
    // PATCH /v2/profiles/{p} {name}: rename + every durable reference
    // (detail.editable.name = true); 409 profile_name_conflict.
    ("profile-rename", "profileRename"),
    // Rename works while agents launched on the profile run (no more 409
    // profile_running): runtimes relate to the profile by id and report under
    // the new name. No alias: the old name stops resolving; unknown names
    // answer profile_not_found with details.availableProfiles. /v2/usage rows
    // grouped by profile carry key.profileId and profileState current|deleted.
    ("profile-rename-live", "profileRenameLive"),
    // Profile items carry providerFamily / providerFamilyLabel and
    // cutex/session/profile/switch refuses cross-family switches with
    // provider_family_mismatch.
    ("profile-switch-family", "profileSwitchFamily"),
    ("claude-account-switch", "claudeAccountSwitch"),
    // /v2/settings quickChatDefaultProfile (+ read-only quickChatEffectiveProfile),
    // used by POST /v2/human/sessions without a profile before defaultProfile.
    ("quick-chat-default-profile", "quickChatDefaultProfile"),
    // Agents launched by this daemon get a per-agent Agent Bus credential
    // (never the shared root token) and shell tools do not inherit it.
    ("agent-bus-per-agent-auth", "agentBusPerAgentAuth"),
    // /v2/settings agentSecurity {crossProjectAccess, links}: agents are
    // isolated per project unless the owner links domains or picks host.
    ("agent-project-boundary", "agentProjectBoundary"),
    // /v2/settings agentSecurity.externalAgents [{project, agent}] (+
    // maxExternalAgents): a project sees specific external agents; those
    // agents may only answer (directional).
    ("agent-external-grants", "agentExternalGrants"),
    // cutex MCP tools are filtered by role (docs/agent-tool-security.md).
    ("agent-tool-roles", "agentToolRoles"),
    ("agent-short-ids", "agentShortIds"),
    // GET /v2/approvals, POST /v2/approvals/{id}/approve|deny and the
    // cutex/approvals/changed host event.
    ("owner-approvals", "ownerApprovals"),
    // S10 bounded limit/cursor pages for approvals, owner notifications and
    // safety checks (docs/management/owner-store-pages.md).
    ("owner-notify-approval-pages-v1", "ownerNotifyApprovalPagesV1"),
    // Design 047: root-only host-side automatic approval rules and audit.
    ("approval-auto-rules", "approvalAutoRules"),
    // Same-mode authority narrowing preserves the exact stored deadline (no renewal/typed confirm).
    ("approval-rule-exact-narrow", "approvalRuleExactNarrow"),
    // 2026-10-17: Management serve watches the approval store, so approvals
    // requested by the Agent Bus (services, agent profiles) and consumed by a
    // retried call reach the host stream live as cutex/approvals/changed
    // (reasons requested | approved | denied | consumed | expired).
    ("approvals-live", "approvalsLive"),
    // 2026-10-17: after the owner approves / denies a request the agent must
    // retry itself (managed_service, service_lifetime, agent_profile,
    // browser_open), the requester gets a short cutex message (alarm
    // scheduler, owner "cutex.approvals", after_turn) saying to retry now /
    // not to retry. The tool still answers approval_required until approved.
    ("approval-decision-notice", "approvalDecisionNotice"),
    // 2026-10-17: a gated service / agent launch holds the agent's tool call
    // up to 120 s for the owner (opted-in façades: Codex launches, Claude
    // adapters declaring features.approvalWait). Approve → the call proceeds
    // (no retry, no notice); deny → denied; timeout → approval_required as
    // before. While a call holds, the record carries `wait {until, end}` and
    // cutex/approvals/changed reports `waiting` / `wait_ended`.
    ("approval-wait", "approvalWait"),
    // 2026-10-18: a decided approval records `decidedBy {by: owner,
    // connection, peer?, client?}`; POST approve|deny accepts `client {app,
    // version, device, surface, input}` (unverified client facts) and logs a
    // `cutex-approval-decided` line (r243 acceptance: an untraceable denial).
    ("approval-decided-by", "approvalDecidedBy"),
    // 2026-10-18: session resources (GET /v2/sessions items, retired ones
    // included) carry runtime.pendingServerRequests [{id, method}]: native
    // server requests of the current runtime generation still unanswered
    // (recorded from serverRequest, cleared by serverRequest/resolved, the
    // end of their turn or a disconnect), so a client connecting later sees
    // them. The full messages stay in the session bootstrap.
    ("session-pending-server-requests", "sessionPendingServerRequests"),
    // Profile nativeSubagents (Codex) in /v2/profiles detail + PATCH.
    ("profile-native-subagents", "profileNativeSubagents"),
    // Profile agentUseRequiresApproval: agents launching agents on it wait
    // for an owner approval.
    ("profile-agent-approval", "profileAgentApproval"),
    // Claude profile agentTurnQuestions ("decide" | "wait", default decide)
    // in /v2/profiles items + detail + PATCH: AskUserQuestion in a turn not
    // started by the owner answers at once instead of blocking.
    ("profile-agent-turn-questions", "profileAgentTurnQuestions"),
    // Claude tools: /v2/profiles claudeAllowWrite / claudeAllowExec (items,
    // editable.claudeTools, PATCH) for new sessions, and the session's own
    // runtimeDefaults claudeAllowWrite / claudeAllowExec, changed with
    // cutex/session/defaults/update and applied at the next start.
    ("claude-tools-settings", "claudeToolsSettings"),
    // /v2/profiles planLabel follows the signed-in ChatGPT account's plan
    // (planLabelSource "account" | "manual" | null; detail planLabelManual)
    // and PATCH planLabel (Codex, <= 40 chars, null clears) edits the
    // stored label. Order since r221: profile-plan-label-override; Claude
    // profiles: profile-plan-label-claude.
    ("profile-plan-label", "profilePlanLabel"),
    ("profile-plan-label-sync", "profilePlanLabelSync"),
    // Codex profile modelReasoningSummary ("auto" | "concise" | "detailed" |
    // "none" | null = not set, model default) in /v2/profiles items + detail
    // config + PATCH (null clears); detail.editable.modelReasoningSummary is
    // false on DeepSeek profiles (their preset removes the key) and a PATCH
    // setting it there is refused.
    ("profile-reasoning-summary", "profileReasoningSummary"),
    // Codex profile updatePlanEnabled (true | false | null = not set; the
    // native `update_plan` tool is registered only when true) in
    // /v2/profiles items + detail config + PATCH (null clears); stored as
    // `[tools.update_plan] enabled` and forwarded to native launches.
    // detail.editable.updatePlanEnabled: Codex profiles (incl. DeepSeek).
    ("profile-update-plan", "profileUpdatePlan"),
    // Bootstrap cutexState.latestPlan and GET /v2/sessions/{id}/history
    // cutexState.latestPlan: {threadId, turnId, explanation, plan: [{step,
    // status: pending|inProgress|completed}], updatedAt (RFC 3339)} | null —
    // the newest update_plan call the native accepted ("Plan updated"),
    // derived from the session's current rollout (revert-consistent).
    // Claude sessions (no rollout): the newest turn/plan/updated (TodoWrite /
    // Task* checklist) the adapter sent for the bound thread, kept by the
    // daemon across restarts (`claude_plan`; dropped when a revert removes
    // its turn); before 2026-10-21 always null. DSH sessions (r265): the same,
    // from the adapter's todo_write checklist.
    ("session-latest-plan", "sessionLatestPlan"),
    // Claude background tasks (adapter claude-r23, native.schema features
    // backgroundSubagents): a finished / failed / stopped / lost background
    // subagent or command (`claude/task/updated` notifyParent) reaches the
    // agent as one Agent Bus message from "Claude Task" (control type
    // cutex.claude.task.v1, view cutex.claude-task.v1, id ctask-…, read at a
    // busy agent's next step, a new turn when idle); the session native
    // request `claude/tasks/stop {threadId, taskId}` stops a running one.
    ("claude-background-tasks", "claudeBackgroundTasks"),
    // Claude sessions: native.schema {protocol: claude-app-server-subset,
    // capabilities.features} lists the Codex v2 surfaces the adapter serves
    // (unsupported methods fail with -32601 data.unsupported); Claude
    // approvals / AskUserQuestion reach Management clients as Codex server
    // requests; cutex/userInput/submit `auto` on a busy Claude agent queues;
    // offline-history and offline-submit cover Claude sessions.
    ("claude-runtime-features", "claudeRuntimeFeatures"),
    ("resolved-reasoning-effort", "resolvedReasoningEffort"),
    // claude-r28+: the component ships the version-matched Claude Code CLI.
    // GET|PATCH /v2/settings `claudeCli` chooses bundled (default) or system;
    // CUTEX_CLAUDE_CLI remains the highest-priority override. Component
    // status reports the selected source and both detected versions.
    ("claude-cli-choice", "claudeCliChoice"),
    // Management client tokens (`cxm1.…`, issued with `cutex management
    // client-token issue`): root-equivalent on Management, never on the Agent
    // Bus; GET /v2/client-tokens, DELETE /v2/client-tokens/{id}.
    ("management-client-tokens", "managementClientTokens"),
    // POST /v2/sessions/{id}/attachments (raw image body) → host-local
    // `localImage` path; settings `attachments {maxBytes, retentionDays}`.
    ("session-attachments", "sessionAttachments"),
    ("owner-attachment-forward-v1", "ownerAttachmentForwardV1"),
    ("owner-attachment-history-read-v1", "ownerAttachmentHistoryReadV1"),
    // GET /v2/fs/dirs?path= : host directory browsing (directories only).
    ("fs-dir-browse", "fsDirBrowse"),
    // GET /v2/fs/file?path=<absolute>&maxBytes= : host file read (owner
    // only: root credential or a client token), workspace fs/file body.
    ("fs-file-read", "fsFileRead"),
    // `offset=<n>` on GET /v2/fs/file and {scope}/fs/file: the window of at
    // most maxBytes starting at that byte (400 past the end); the body echoes
    // `offset` and a `revision` (size + full-precision mtime). UTF-8 windows
    // end at a character boundary, so the next one starts at offset + the
    // UTF-8 length of `content`; 400 `window_too_small` when no whole
    // character fits, 409 `file_changed` when the opened file changed during
    // the read. Lets a client assemble a file larger than one read (10 MiB).
    ("fs-file-window", "fsFileWindow"),
    #[cfg(any(windows, target_os = "linux"))]
    ("fs-file-transfer-v1", "fsFileTransferV1"),
    // Asks (委托, cutex-desktop docs/cutex-agent-asks.md P1): /v2/asks,
    // /v2/asks/{id}, /v2/asks/{id}/answer, cutex/ask/create|stop|close|retry|
    // respond, events cutex/ask/created|stateChanged|answered|closed|question|
    // progress|budgetExceeded; agent tools agent_list/ask/wait/respond/reply/
    // tell, ask_close, ask_read.
    ("agent-asks", "agentAsks"),
    // ask_delivery approvals in /v2/approvals (P1: decided by the owner).
    ("ask-gate", "askGate"),
    // GET /v2/artifacts/{id}: daemon-owned handoff / answer artifacts.
    ("ask-artifacts", "askArtifacts"),
    // Bootstrap (and GET /v2/sessions/{id}/history) cutexState.latestTokenUsage:
    // the newest native token_count of the session's current rollout
    // (revert-consistent) in the app-server `thread/tokenUsage/updated`
    // params shape {threadId, turnId, tokenUsage: {total, last,
    // modelContextWindow}} plus updatedAt (RFC 3339) | null (no usage yet).
    // Claude sessions (no rollout): the newest such notification the adapter
    // sent for the bound thread, kept by the daemon across restarts
    // (`claude_token_usage`; dropped when a revert removes its turn). Live
    // notifications supersede it.
    ("bootstrap-token-usage", "bootstrapTokenUsage"),
    // GET /v2/sessions/{id}/bootstrap?turnLimit=N (1..=200): a connected
    // session's native.result.thread.turns holds only the newest N turns
    // (oldest first, native thread/turns/list) and the bootstrap carries
    // `historyPage {limit, cursor, nextCursor, hasMore}` (null while offline).
    // Older turns: GET /v2/sessions/{id}/history?cursor=<nextCursor>, live or
    // offline. Without turnLimit the bootstrap is unchanged (every turn).
    ("history-pages", "historyPages"),
    (super::session_search::FEATURE, "sessionSearchV1"),
    ("history-turn-read", "historyTurnRead"),
    ("history-turn-ordinals", "historyTurnOrdinals"),
    // Agent messaging v2 (r208): note/wake deliveryKind, AgentParty sender/recipient,
    // messageDelivered on both streams (Codex + Claude), bootstrap agentBusSentMessages,
    // view `cutex.agent-message.v1` body, cutex/agentBus/wake, agent_tell wake.
    ("agent-messages-v2", "agentMessagesV2"),
    (super::agent_bus_wake::FEATURE, "agentBusReadNotesV1"),
    ("pre-turn-passive-notes-v1", "preTurnPassiveNotesV1"),
    ("passive-note-diagnostics-v1", "passiveNoteDiagnosticsV1"),
    // Delegation (委托) views `cutex.delegation-ask.v1` / `cutex.delegation-results.v1`,
    // GET /v2/asks involving/limit/hasMore, AskSummary attempt/answerPreview (r208).
    ("delegation-views", "delegationViews"),
    // Owner decision 2026-10-08 (r208): cutex/turn/stop and queue pause never
    // pause delegation (委托). Owner-only cutex/asks/pause|resume {} →
    // {asksPaused, changed}; the owner's next cutex/userInput/submit
    // (started/steered/queued) also clears it. queue/list result and
    // bootstrap cutexState carry asksPaused {since, by, origin} | null; event
    // cutex/asks/pauseChanged {asksPaused, reason: paused|resumed|ownerMessage}.
    ("asks-pause-v2", "asksPauseV2"),
    ("agent-pause", "agentPause"),
    ("runtime-work-state", "runtimeWorkState"),
    // B3held: the maintenance kit's conditional stop. cutex/runtime/offline
    // (owner, expectedRuntimeGeneration, force false, reason
    // cutex:upgrade-maintenance) takes maintenanceStop {workState: held|idle,
    // turnId, callId, pauseId, maintenancePauseId}; it is rechecked under the
    // mutation lock and
    // refused as retryable runtime_not_idle (details.maintenanceStop) if the
    // runtime is no longer exactly so. docs/maintenance-held-stop.md.
    ("maintenance-held-stop", "maintenanceHeldStop"),
    // Claude sessions must add maintenanceStop.backgroundInventory (the detail's
    // runtime.backgroundInventory); rechecked against the same observer
    // connection, generation and thread, a successful read and zero tasks.
    ("maintenance-held-stop-inventory", "maintenanceHeldStopInventory"),
    ("claude-background-inventory", "claudeBackgroundInventory"),
    ("runtime-connection-reason", "runtimeConnectionReason"),
    // cutex/agent/pause also takes {reason: "maintenance"} from the owner (still
    // by "owner"; pauseId "maintenance:<uuid>"); conditional resume matches
    // the stable identity without pausedAt; Director agent_resume lifts only
    // Director pauses (agent_pause_owner_only). docs/agent-pause.md.
    ("agent-pause-identity-v2", "agentPauseIdentityV2"),
    ("agent-pause-layers-v1", "agentPauseLayersV1"),
    ("agent-pause-evidence-v1", "agentPauseEvidenceV1"),
    ("feature-profiles", "featureProfiles"),
    ("feature-profile-test-v1", "featureProfileTestV1"),
    ("text-rewrite-v1", "textRewriteV1"),
    ("text-rewrite-v2", "textRewriteV2"),
    ("text-rewrite-global-route", "textRewriteGlobalRoute"),
    // Mobile API phase A (cutex-desktop docs/research/cutex-mobile-api.md):
    // config `management_listen` / repeated `--bind` incl. `tailscale`;
    // non-loopback listeners accept only client / device tokens (401
    // remote_credential_refused for root); keep-alive (30 s idle) and a
    // 256-connection cap (503 too_many_connections).
    ("remote-listeners", "remoteListeners"),
    // POST /v2/pairing-codes (loopback, root or client token), public
    // POST /v2/pair → device token (kind "device"); client-token list adds
    // kind/deviceName/platform/lastAddress; revoke closes the token's SSE
    // streams after `event: cutex/device/revoked`.
    ("device-pairing", "devicePairing"),
    // CORS allow-list (`management_cors_origins`, default localhost origins
    // of Capacitor shells), OPTIONS preflight on every listener.
    ("cors", "cors"),
    // A subscriber that falls behind gets `cutex_management_stream_error`
    // {code: "lagged", details.lastDeliveredCursor} before the stream closes.
    ("stream-lagged", "streamLagged"),
    // GET /v2/summary (agents: status, needs, preview, lastTurn, unreadTurns)
    // and GET /v2/summary/events (SSE, cursor = journal seq, 7-day retention,
    // 409 cursor_expired).
    ("host-summary", "hostSummary"),
    // Project log (cutex-desktop design 022 B): GET /v2/projects/{id}/events
    // (?before= | ?after= pe:<seq>, limit 1..500 default 100, kinds=, sessionId=;
    // newest first, after = oldest first; 409 cursor_expired), GET
    // /v2/projects/{id}/events/stream (SSE, id = pe:<seq>, Last-Event-ID, lagged)
    // and host event cutex/projectEvents/appended {projectId, cursor} (≤ 1 per
    // project per 5 s). Rows: turns, delegations, sub-agents, approvals,
    // artifacts, workflow runs, owner messages, jobs, runtime online/offline,
    // member joined/left, journal gaps, Claude background commands
    // (background.started/finished, from cutex/claudeTask/changed); tagged with
    // the project at write time, kept 90 days / 50 000 per project. GET
    // /v2/projects/{id}/background: per agent what runs now (Claude tasks,
    // Codex background terminals, Jobs) with the existing stop request.
    // Members see their agents' rows; no stop requests.
    ("project-events", "projectEvents"),
    // Shared presentation icon; omission keeps it, explicit null clears it.
    ("project-icon", "projectIcon"),
    ("project-icon-pictures", "projectIconPictures"),
    PROJECT_COLOR_HEX,
    PROJECT_WORKSPACE_ROOT,
    // ?compact=1 on bootstrap / history: tool item strings > 2 KB cut, item
    // gets truncated: true (full text = same request without compact).
    ("compact-history", "compactHistory"),
    // ?media=ref on bootstrap / history: media over 64 KiB become
    // cutex-media:<session>/<sha256> references read with
    // GET /v2/sessions/{id}/media/{sha256}; other tool strings over 1 MiB
    // are cut (truncated: true). Design 025 (an image thread of 1.5 GB).
    ("history-media-refs", "historyMediaRefs"),
    // r290 P4: session read grants also cover history media and uploaded images.
    ("session-media-read", "sessionMediaRead"),
    // GET /v2/sessions/{id}/attachments/{attachmentId} -> raw image bytes.
    ("session-attachment-read", "sessionAttachmentRead"),
    // GET /v2/sessions/{id}/server-requests -> current-generation pending native requests.
    ("session-server-requests-read", "sessionServerRequestsRead"),
    // Durable native-event binary references (cutexBlob descriptor), backed
    // by visible-session read grants on /blobs/{sha}; 256 KiB appended event cap.
    ("event-media-blobs", "eventMediaBlobs"),
    // Accept-Encoding: gzip → Content-Encoding: gzip on JSON responses
    // >= 1 KB (not SSE).
    ("gzip", "gzip"),
    // `cutex management schema export --out <dir>`: JSON Schema (2020-12)
    // of sessions, bootstrap, events, approvals, asks, notifications,
    // summary, pair, runtime-packages + index.json.
    ("schema-export", "schemaExport"),
    // /v2/settings managementListen (restart required) and
    // managementCorsOrigins (applied at once); writes on loopback only.
    ("listen-settings", "listenSettings"),
    // POST /v2/summary/read {agentId}: clears the agent's unreadTurns and
    // acknowledges its notification reminder (no reminderId needed).
    ("summary-read", "summaryRead"),
    ("attention-state-v1", "attentionStateV1"),
    ("attention-turn-origin-v1", "attentionTurnOriginV1"),
    // Root-only runtime package upgrade of explicit-launch agents:
    // GET /v2/runtime-packages (selected bundle + outdated agents + active /
    // last run), POST /v2/runtime-packages/runs {agentIds | all} (202, one
    // run at a time: 409 run_in_progress), GET /v2/runtime-packages/runs
    // [?limit], GET /v2/runtime-packages/runs/{runId}, POST
    // /v2/runtime-packages/runs/{runId}/revert {agentIds?} (in-daemon, no
    // service stop) and the cutex/runtimePackages/runUpdated host event
    // {runId, kind, status, revertOf, startedAt, finishedAt, currentAgentId,
    // counts, item?} (only the changed item). Schema export runtime-packages.
    ("runtime-package-upgrade", "runtimePackageUpgrade"),
    // Agent → owner messages (cutex-desktop docs/research/owner-notify.md,
    // docs/research/cutex-mobile-api.md §10):
    // agent tool owner_notify; GET /v2/owner-notifications; session methods
    // cutex/ownerNotify/ack|reply|dismiss; events cutex/ownerNotify/created|
    // updated; bootstrap cutexState.ownerNotifications; /v2/settings
    // ownerNotify; summary needs ownerMessage / ownerReply and
    // cutex/summary/messageToOwner.
    ("owner-messages", "ownerMessages"),
    ("owner-ask-disposition-v1", "ownerAskDispositionV1"),
    ("owner-notify-direct-v1", "ownerNotifyDirectV1"),
    ("owner-notify-agent-allowlist", "ownerNotifyAgentAllowlist"),
    ("agent-bus-owner-end-followup-v1", "agentBusOwnerEndFollowupV1"),
    // 备忘 (cutex-desktop .claude/reports/owner-pins-design-20261110.md):
    // agent tools owner_pin / owner_pins (ownerNotify global audience only);
    // GET /v2/owner-pins?state=open|all&agentId=&limit=, PATCH
    // /v2/owner-pins/{id} {state, expectedRevision?}, DELETE
    // /v2/owner-pins/{id}; host event cutex/ownerPin/changed {pin} |
    // {pinId, deleted}. Never needs-you, never delivered.
    ("owner-pins", "ownerPins"),
    ("owner-variables", "ownerVariables"),
    // Owner-notify records carry origin agent | system (system = cutex's own
    // notices: delivery failures, delegation reminders); root-only session
    // method cutex/ownerNotify/delete {notificationId} removes a record
    // (event cutex/ownerNotify/deleted {notificationId, agentId});
    // cutex/ownerNotify/reply answers 409 notification_not_replyable for
    // records without needsReply or with origin system.
    ("owner-notify-delete", "ownerNotifyDelete"),
    // Root-only stuck Agent Bus messages (docs/agent-bus-operations.md):
    // GET /v2/agent-bus/stuck-messages?minAgeSecs=&agentId=&limit=
    // (pending / stale_held records and un-ACKed live-queue entries with
    // reasons, age, live placement), POST
    // /v2/agent-bus/stuck-messages/discard {messageId, reason,
    // expectedSemanticSha256?, allowProtected?} (terminal
    // owner_message_discarded + live withdraw + audit fact; idempotent).
    ("agent-bus-stuck-messages", "agentBusStuckMessages"),
    // Read-only cleanup support; each is independently negotiated by clients.
    ("asks-updated-before-cursor-v1", "asksUpdatedBeforeCursorV1"),
    ("agent-bus-message-content-v1", "agentBusMessageContentV1"),
    ("admission-hidden-receipts-v1", "admissionHiddenReceiptsV1"),
    ("health-check", "healthCheck"),
    ("health-review-v1", "healthReviewV1"),
    // Input overflow (cutex-desktop docs/research/input-overflow-documents.md):
    // delegation / result / bus texts are fitted to the receiver's byte
    // policy (render levels; long parts → structured overlength notices with
    // a preview and a delegation_read / read_overlength_content call, §0.4;
    // messages spill to documents at production or delivery time);
    // GET /v2/documents[?source=], /v2/documents/usage, /v2/documents/{id};
    // /v2/settings documents; host event cutex/ask/deliveryFailed and
    // quarantined bus messages with code event_too_large /
    // documents_quota_full also create an ownerMessage need.
    ("input-overflow-documents", "inputOverflowDocuments"),
    // Closed delegations and finished agent messages are archived after
    // documents.closedRetentionDays (default 30) and kept
    // documents.archiveRetentionDays (default 0 = for good since r252, was 365):
    // GET /v2/record-archive?kind=&month=&involving=&q=&limit=&offset=,
    // GET /v2/record-archive/{recordId}; host event cutex/documents/sweep.
    ("record-archive", "recordArchive"),
    // Retention rules visible (owner decision 2026-10-23, r252): GET
    // /v2/settings `retention` [{id, rule: forever|age|archive|internal,
    // days, keepReferenced, configurable, setting: {store: "config", key} |
    // null, detail}] (read-only; store ids of cutex-desktop design 043).
    // User data is kept by default: attachments live with their session,
    // workflow runs / archive months / applied-revert before-images are
    // kept, owner replies move into the record archive (kind
    // ownerNotification; sweep report archivedOwnerReplies).
    ("retention-rules", "retentionRules"),
    // Root-only human Job Service bridge (Linux only: no runner elsewhere):
    // POST /v2/job-service/management-query (list; rows carry `command`),
    // GET /v2/job-service/capabilities, POST /v2/job-service/cancel
    // {jobId, expectedRevision}, POST /v2/job-service/output
    // {jobId, stream, offset?, maxBytes?}. 501 job_service_operation_unsupported
    // when the deployed Job Service predates cancel/output.
    // Independent instances (CUTEX_HOME, docs/INSTANCES.md): capabilities
    // carry `instance` {name, isolated} (null for the default instance).
    ("instance-home", "instanceHome"),
    // /v2/settings sessionStore {receiptRetentionDays} (default 7, 0-365):
    // completed explicit-launch receipts nothing needs are pruned at start
    // and every 6 h; a pruned action id answers explicit_launch_action_pruned.
    ("session-store-retention", "sessionStoreRetention"),
    // Notification levels (cutex docs/NOTIFICATION-LEVELS.md): GET|PATCH
    // /v2/notification-levels (event registry, event → level and level →
    // methods presets + changed cells, project mutes), POST
    // /v2/notification-levels/evaluate; /v2/settings notificationLevels;
    // owner-notify records carry notificationLevel / notificationEvent /
    // actions / systemKind; summary needs[] items carry level (kind
    // delegationFailed only with a non-legacy event preset). Absent settings
    // = legacy presets (r216 behaviour).
    ("notification-levels", "notificationLevels"),
    // Profiles: appearance.providerCategory (manual, null = unset) and
    // effectiveProviderCategory (root and appearance; manual else inferred)
    // in kimi|glm|zai|claude|deepseek|codex|other (legacy chatgpt = codex);
    // PATCH /v2/profiles/{p} {providerCategory: <value>|null}.
    ("profile-provider-category-v2", "profileProviderCategoryV2"),
    // Usage cost estimates from a price library (LiteLLM / models.dev,
    // cached daily) under the manual table: /v2/settings usage
    // {priceSource, catalogRefreshHours, catalogUrl}; /v2/usage rows
    // priceSources / unpricedRequests, unpricedModels, pricing; GET
    // /v2/usage/prices pricing + ?library=; POST /v2/usage/prices/refresh;
    // manual entries cacheWriteInput / aliases (docs/usage-pricing.md).
    ("usage-price-catalog", "usagePriceCatalog"),
    // Display currency USD|AUD|CNY with exchange rates: /v2/settings usage
    // {displayCurrency, exchangeRates, exchangeRateAutoFetch}; manual
    // entries may set currency; reports carry currency + pricing.exchangeRates.
    ("usage-currency", "usageCurrency"),
    ("usage-price-periods", "usagePricePeriods"),
    // Extra usage sources (usage/external.rs, docs/usage-pricing.md §Extra
    // usage sources): token usage of Claude Code / Codex runs outside cutex.
    // GET|POST /v2/usage/sources, GET|PATCH|DELETE /v2/usage/sources/{id}
    // (?purge=true deletes its rows), POST /v2/usage/sources/{id}/rescan
    // (202); a path overlapping a directory cutex records is 409
    // usage_source_overlaps_cutex. GET /v2/usage gains ?source=cutex|external|<id>,
    // groupBy `source` (key source / sourceLabel / sourceKind / sourceBilling);
    // imported rows carry `source` in the ledger.
    ("usage-external-sources", "usageExternalSources"),
    // Pricing model map (docs/usage-pricing.md §Pricing model map): GET|PUT
    // /v2/usage/prices modelMap {"<from>": "<to>"} (≤ 256, keys ignore case,
    // one hop; a PUT without modelMap keeps the stored map); GET /v2/usage
    // rows / totals pricedAs [..], unpricedModels[].pricedAs.
    ("usage-model-map", "usageModelMap"),
    // GET /v2/runtimes (root incl. client tokens): read-only view of the
    // native version registry entries and Claude runtimes with the agents
    // pinned to each, plus the cutex release (schema export runtimes).
    ("runtimes-view", "runtimesView"),
    ("runtime-prune-v1", "runtimePruneV1"),
    ("runtime-prune-archived-pins-v1", "runtimePruneArchivedPinsV1"),
    // Plan versions carry references (agent, archived, pin | undo), repin_undo /
    // upgrade_undo / undo_only reasons; POST accepts discardUndo (2026-12-26).
    ("runtime-prune-undo-v1", "runtimePruneUndoV1"),
    // Batch upgrades may include archived agents (2026-12-26), only when the client asks:
    // GET runtime-packages?includeArchived=true lists them (archived: true), POST runs
    // {all, includeArchived} or {agentIds} moves them offline without an undo record (undoDiscarded);
    // POST acp-runtime/repin accepts an offline archived session (offline commit only,
    // no undo record); a Claude repin of an archived session keeps no previous file.
    ("runtime-upgrade-archived-v1", "runtimeUpgradeArchivedV1"),
    // GET /v2/runtimes/idle + POST /v2/runtimes/stop-idle (root): which online
    // agents are idle (stoppable / caution / blocked with reasons) and a batch
    // stop, wakeable by default or as the owner's stop (design 031).
    ("stop-idle-agents", "stopIdleAgents"),
    // Agent harness (cutex-desktop docs/research/agent-harness.md): every
    // launch starts with a `# Cutex` section (environment, labelled inputs,
    // cutex tools, output, this agent); Claude agents get it through the
    // Claude Code preset system prompt (append). /v2/settings agentHarness
    // {enabled} (new runtimes only); GET /v2/sessions/{id}/harness (root)
    // returns the rendered text. Model-facing delegation markers are
    // English: [delegation <id> · attempt N], [delegation results],
    // [delegation reminder], [delegation <id> · revision vN].
    ("agent-harness", "agentHarness"),
    // Projects without a Director: POST /v2/agent-management/project-mutations
    // kinds create_project {presentation, workspace_root?, director_cutex_session_id?},
    // assign_director {cutex_session_id}, clear_director; project summaries /
    // workspaces omit director_cutex_session_id / director when there is none
    // (docs/agent-management-provider.md §Projects without a Director).
    ("project-archive-members", "projectArchiveMembers"),
    ("project-optional-director", "projectOptionalDirector"),
    // r219 removed the legacy Task Service (docs/r219-removals.md): no
    // session-tasks / task-detail; /v2/task-service/*, /v2/tasks/{id},
    // /v2/sessions/{id}/tasks and /v2/projects/{id}/tasks answer 410
    // `tool_removed`; no cutex/taskService/* events. Clients drop their task
    // views (old transcripts keep their task delivery rows).
    ("task-service-removed", "taskServiceRemoved"),
    // Claude accounts (cutex-desktop docs/research/claude-multi-account.md):
    // GET/POST /v2/claude/accounts, GET/PATCH/DELETE /v2/claude/accounts/{id}
    // (?deleteHome=true), POST …/{id}/status, POST …/{id}/logout (root incl.
    // client tokens; apiKey write-only; no login over HTTP: items carry the
    // terminal loginCommand); profiles {claudeAccount: "default"|<id>}
    // (POST / PATCH /v2/profiles); Claude session resources claudeAccount
    // {id, label, kind, isDefault}; a profile switch across accounts is 409
    // claude_account_mismatch; Claude quota per account (source "claude" |
    // "claudeApi", nativeQuota.claudeAccount / apiUsage); schema export
    // claude-accounts.
    ("claude-accounts", "claudeAccounts"),
    // r220 (r217h1 / r217h2 hotfixes): a wake (after_turn) or delegation
    // results for a busy Codex recipient that takes native `soon` wait up to
    // /v2/settings agentBus.wakeBusyWaitSecs (default 120; 0 = next step at
    // once; null = never early: wait for the turn to end) for the running
    // turn to end, then are read at its next step (no turn of their own). An
    // idle recipient still gets a turn at once; Claude runtimes keep waiting
    // for the turn end. Read per delivery (no restart).
    ("wake-busy-wait", "wakeBusyWait"),
    // /v2/settings agentBus.operationNotices {memberLifecycle, runtimeSettings,
    // serviceChanges} (all default true): whether routine member start / stop /
    // restart, model / effort / fast / service tier operation notices and
    // service-management notices (SERVICE_CHANGED) are sent into agent
    // conversations. Decided when a batch / service notice becomes ready; a
    // member batch with any other fact is sent as before
    // (agent_bus::operation_notices, services::change_notice).
    (crate::config::agent_bus::OPERATION_NOTICE_SWITCHES_FEATURE, "operationNoticeSwitchesV1"),
    ("agent-wake-chain-limit-v1", "agentWakeChainLimitV1"),
    ("owner-rotation", "ownerRotation"), // /v2/director-rotations (owner_rotation_api.rs), mutation rotate_director, event cutex/ownerRotation/updated
    (crate::agent_names::RENAME_FEATURE, "formalAgentNameRenameV1"),
    (crate::agent_names::FEATURE, "agentNameResolutionV1"),
    // planLabel order: a manual planLabel (PATCH) overrides the signed-in
    // ChatGPT account's plan (source "manual"); without one the account's
    // live plan shows ("account"), then the legacy plan_type. Live plan: a
    // native rate-limit planType observed after the login token was minted
    // wins over the token claim (the login view's planType is the same
    // value). detail.planLabelManual leaves out the legacy plan_type behind
    // a live plan (null = show the account's plan). cutex/profile/quota/updated
    // (source native) carries planChanged when the observed plan changed.
    ("profile-plan-label-override", "profilePlanLabelOverride"),
    // Artifact store (artifact_store.rs): /v2/artifact-store routes, MCP
    // artifact_publish / artifact_list / artifact_read, project auto capture,
    // events cutex/artifact/published|updated, settings artifacts.*.
    ("artifacts", "artifacts"),
    // Whole-library source/latest-publisher filters and stable sorted pages.
    ("artifact-library", "artifactLibrary"),
    ("artifact-audience", "artifactAudience"),
    ("artifact-archive", "artifactArchive"),
    ("artifact-agenda", "artifactAgenda"),
    ("artifact-version-notices", "artifactVersionNotices"),
    ("artifact-raw-download", "artifactRawDownload"),
    (crate::browser_relay::files::BINARY_CAPABILITY, "fileTransferBinaryV1"),
    // MCP artifact_publish {show: true}: after the publish, host event
    // cutex/artifact/showRequested {artifactId, version, ref, scope, name,
    // kind, mediaType, cutexSessionId, displayName, hostId, newVersion,
    // requestedAt} (artifacts/show.rs; per session burst 3, then 1 per 5 s;
    // a limited publish answers shown: false, reason rate_limited).
    ("artifact-show", "artifactShow"),
    // r224: a Claude account quota read whose stored login token expired
    // (or expires within 60 s) makes no request: GET /v2/profiles/{p}/quota
    // nativeQuota.credentialsExpired = true + credentialsExpiredAt (unix
    // seconds), lastError null, consecutiveFailures not counted, the last
    // windows and fetchedAt kept. Claude Code refreshes the token the next
    // time a session on that account runs (cutex never refreshes it). A 401 /
    // 403 with a valid token stays lastError with a re-login hint.
    ("claude-quota-stale-credentials", "claudeQuotaStaleCredentials"),
    // r290 P8 (design 052): GET /v2/usage/quota-attribution
    // ?account=<claude account id>|profile=<id or name>&window=5h|7d (root,
    // computed on request): per-agent share of a Claude subscription
    // account's current window from the usage ledger, calibrated per account
    // on completed windows; unattributed / in-flight parts and a burn-rate
    // forecast. 404 profile_not_found | claude_account_not_found, 409
    // not_a_claude_profile | no_quota_windows (API account).
    (crate::management::v2::usage::quota_attribution::FEATURE, "quotaAttribution"),
    // r224: GET /v2/host (host_info.rs) gains instanceId (same as here,
    // <cutex home>/instance-id), arch, osVersion (short human string or null)
    // and cutexBuild (same object as here); schema export `host`.
    ("host-identity", "hostIdentity"),
    // r225: agent alarms for the owner (alarms_api.rs): GET /v2/alarms
    // ?sessionId=&state=pending|all&limit= (rows set by or waking that agent,
    // relation outgoing|incoming|self; nextAt), GET /v2/alarms/{id} (full
    // message), DELETE /v2/alarms/{id} (owner cancel; 409
    // alarm_already_queued); host event cutex/alarms/changed {reason, id,
    // alarm, ownerCutexSessionId, targetCutexSessionId, hostId} from a
    // Management watcher of the alarm store; schema export `alarms`.
    ("alarms-api", "alarmsApi"),
    // Owner archive for user skills of the shared CODEX_HOME
    // (skills_archive.rs): GET /v2/codex/skills/archive, POST
    // /v2/codex/skills/archive {requestId, path} (moves the skill entry to
    // <cutex home>/archive/skills/<id>/skill + record.json; 409
    // skill_not_archivable {reason system|plugin|not_user_skill}),
    // POST /v2/codex/skills/archive/{id}/restore {requestId} (409
    // skill_name_taken); idempotent by requestId; schema export
    // `skills-archive`.
    ("skills-archive", "skillsArchive"),
    ("runtime-skills", "runtimeSkills"),
    ("runtime-skill-copy", "runtimeSkillCopy"),
    ("runtime-skills-dsh", "runtimeSkillsDsh"),
    ("runtime-skills-kimi", "runtimeSkillsKimi"),
    // Workflows W1 (desktop docs/research/workflows-20261013.md): agent tools
    // workflow_start / workflow_read / workflow_list / workflow_stop (an
    // agent-started run waits for the owner's approval, kind workflow_run);
    // GET /v2/workflows/runs?state=&sessionId=&projectId=&limit=,
    // GET /v2/workflows/runs/{id}[?include=steps,log,result,script],
    // …/{id}/script|result|log|steps/{key}, POST /v2/workflows/runs (owner
    // start), POST …/{id}/stop|resume, DELETE …/{id}; host events
    // cutex/workflow/run/changed, cutex/workflow/step/changed,
    // cutex/workflow/log; settings block `workflows` in config.json.
    ("workflows", "workflows"),
    ("workflow-agent-proposal-v1", "workflowAgentProposalV1"),
    // Runs survive a daemon restart (live steps re-attach; otherwise
    // stopped(interrupted)) and resume from a finished run's journal
    // (resume_from_run_id / POST …/{id}/resume).
    ("workflow-resume", "workflowResume"),
    // Durable runtime online intent (session/runtime_intent.rs): set when a
    // runtime goes online, cleared only by a requested offline / close /
    // archive. A Management start that finds intended runtimes offline
    // records an unclean stop: GET /v2/runtimes/restore-candidates
    // {hostId, uncleanSince, reason host_rebooted|runtimes_exited, items:
    // [{cutexSessionId, displayName, lastOnlineAt}]}, DELETE dismisses
    // ({dismissed}); restore = cutex/runtime/online; schema export
    // runtime-restore.
    ("runtime-restore-candidates", "runtimeRestoreCandidates"),
    ("runtime-auto-online-on-boot", "runtimeAutoOnlineOnBoot"),
    // r233: Claude quota auto-continue (quota_continue.rs): a Claude turn
    // that failed on an exhausted usage limit gets one owner-origin
    // continuation at the limit's reset (+ 30-119 s jitter), per agent,
    // default on; GET /v2/quota-auto-continue[?sessionId=], PATCH
    // /v2/quota-auto-continue/{sessionId} {enabled}, DELETE
    // /v2/quota-auto-continue/{sessionId}/pending; host event
    // cutex/quotaAutoContinue/changed; schema export `quota-auto-continue`.
    ("claude-quota-auto-continue", "claudeQuotaAutoContinue"),
    // Quota guard (quota_guard.rs, owner 2026-12-26): opt-in per-agent pause
    // at a 5-hour usage threshold (default 98 %), resumed after the reset,
    // with a 50-minute Claude cache keepalive while paused. The pause is an
    // owner pause with pauseId prefix `quota-guard:` (session pauseReasons
    // agent `source: "quotaGuard"`). GET /v2/quota-guard[?sessionId=], PUT /
    // DELETE /v2/quota-guard/{sessionId}, POST …/{sessionId}/resume; host
    // event cutex/quotaGuard/changed; Director tool quota_guard.
    ("quota-guard", "quotaGuard"),
    ("model-overload-auto-retry", "modelOverloadAutoRetry"),
    ("model-overload-retry-visible", "modelOverloadRetryVisible"),
    // Usage-limit reset credits of a profile's account:
    // GET /v2/profiles/{p}/reset-credits[?refresh=true] (count, expiry, rows;
    // read on request, cached 60 s per account) and POST
    // …/reset-credits/consume {idempotencyKey, creditId?} (owner click only).
    // Codex ChatGPT logins and Claude subscription accounts; GLM / Z.ai is
    // `unsupportedReason: zcodeOnly`.
    ("profile-reset-credits", "profileResetCredits"),
    ("profile-reset-credit-schedule", "profileResetCreditSchedule"),
    // agent_create / replace replies carry `effort_fallback {model,
    // requested, used, reason, note}` when the profile default effort was
    // not offered by the model and another level was used (design 028 (b)).
    ("agent-create-effort-fallback", "agentCreateEffortFallback"),
    // Owner abandon of an unfinished agent_create: POST
    // /v2/agent-management/create-abandon {action_id, dry_run?} (root);
    // CLI `cutex human management agent-create-abandon` (design 028).
    ("agent-create-abandon", "agentCreateAbandon"),
    // r233: a closed native input gate (Claude adapter halted after an
    // interrupted / failed turn, Codex N2 gate) that refused a delivery is
    // a pause the owner sees: asksPaused.origin `runtimeGate` (asks held
    // heldByRuntime(gate_closed), not retried), pauseChanged reasons
    // runtimeGate / runtimeRestart / turnStarted; released by
    // cutex/asks/resume, cutex/userInput/queue/resume or the owner's next
    // message (all reopen the gate); the owner's own Claude turn/start
    // refused by the halted adapter reopens the gate and is sent once more.
    ("runtime-gate-pause", "runtimeGatePause"),
    ("peers", "peers"),
    // Independent wire DTOs and negotiated features (P0.1).
    ("peers-v2", "peersV2"),
    ("cross-host-asks", "crossHostAsks"),
    (crate::peers::receipt::MANAGEMENT_FEATURE, "peerDeliveryReceiptsV1"),
    (crate::browser_identities::MANAGEMENT_FEATURE, "browserIdentitySyncV1"),
    (crate::browser_identities::LOOK_MANAGEMENT_FEATURE, "browserIdentityLookV1"),
    // agent_tell to name@host: an FYI note to an agent a paired host exports
    // (POST /peer/v1/tells, optional hello feature tells.v1; notes only, no
    // wake / attachments / revisions; receipts runtime/peers/tell-receipts.json).
    ("cross-host-tell", "crossHostTell"),
    // agent_tell to name@host with wake:true (hello feature tells.v2,
    // schemaVersion 2): allowed only by the receiving peer's per-peer
    // inbound.tellWake (default off; review required = refused) → 403
    // wake_not_allowed, nothing delivered; inbound.tellWakesPerHour (60)
    // beyond which a wake arrives as a note (wakeDowngraded, reason
    // rate_limited); local bus control type cutex.peer.tell.v2, after_turn;
    // agent_list otherHosts[].tellWake.
    ("cross-host-tell-wake", "crossHostTellWake"),
    // P1 users and grants: /v2/users, token → user bindings, default-deny
    // access gate for non-owner tokens, `user` in /v2/capabilities.
    ("users", "users"),
    // Self-service user profiles: GET|PATCH /v2/users/me {displayName?,
    // avatar?: {contentType, data}|null} for the caller's own record (owner or
    // a bound user), GET /v2/users/{id}/avatar (ETag; owner sees all, a user
    // the owner, itself and users sharing a visible agent); displayName /
    // avatarEtag in /v2/users items, /v2/capabilities user and actingUser.
    // Stored in runtime/users/profiles-v1.json + avatars/ (never config.json).
    ("users-self-profile", "usersSelfProfile"),
    ("chat-bubbles-v1", "chatBubbles"),
    (crate::project_agendas::FEATURE, "projectAgendas"),
    ("chat-bubble-colors-v1", "chatBubbleColors"),
    // Person identity (P2): GET /v2/identity/challenge + POST
    // /v2/identity/claim (Ed25519 over a one-use 30 s nonce; any
    // authenticated principal, own credential only; a known key auto-binds a
    // pending token, the first device's / root's key goes on owner, a bound
    // token is never rebound); personKeys / tokenPersons in GET /v2/users;
    // PUT /v2/users/{id}/person-keys (owner); peer pairing carries the owner
    // keys. Stored in runtime/users/persons-v1.json (users-v1.json unchanged).
    ("person-identity", "personIdentity"),
    // r236: DELETE /v2/users/token-persons/{tokenId}/previous (owner): the
    // owner acknowledges a device's key change; clears that token's
    // person.previousPublicKey in GET /v2/users → {tokenId, cleared,
    // previousPublicKey: null, personsRevision}; audit
    // tokenPersonChangeAcknowledged.
    ("person-identity-ack", "personIdentityAck"),
    // Peers sync the owner's profile (crate::peers::profiles): a local user
    // bound to a paired peer owner's person key gets that owner's directly-
    // set displayName / avatar (GET /peer/v1/owner-profile[/avatar], hello
    // feature owner-profile.v1, ownerProfile.etag in hello). Values set or
    // cleared here via PATCH /v2/users/me always win. GET /v2/users items
    // gain profileSource; host event cutex/users/changed {userId, reason
    // peerProfile, peerId}. Peers disabled: nothing is fetched or written.
    ("peer-owner-profile", "peerOwnerProfile"),
    // r236 P2 access for non-owner users (cutex-desktop
    // docs/research/user-isolation-p2-access-20261015.md): read-only
    // {scope}/fs/dir|file|search|watch and {scope}/git/status|diff for a
    // granted project (/v2/projects/{id}) or a visible agent's cwd
    // (/v2/sessions/{id}) with the read grant (never a filesystem root, the
    // home or the cutex home: 403 workspace_root_too_broad; terminals stay
    // the owner's); with send: POST /v2/sessions/{id}/attachments and
    // localImage inputs for attachments the same token uploaded to that
    // session (403 attachment_not_owned otherwise), and cutex/ask/stop|close|
    // retry|respond|resume|reopen when the ask (or the question's ask) is
    // visible and the path session is its requester or target (404
    // ask_not_found / question_not_found otherwise).
    ("users-p2-access", "usersP2Access"),
    // r290 P1: grant.projectRoles {projectId: viewer|collaborator}; PUT|DELETE
    // /v2/users/{id}/projects/{projectId}; non-owner read of artifacts of visible
    // projects / agents (GET /v2/artifact-store[/{id}[/versions/{n}/content|raw]|/diff]).
    // A project with a role follows it for sending (viewer: read-only).
    ("user-project-roles", "userProjectRoles"),
    // r290 P1: POST /v2/users/{id}/tokens {label, scope?} issues a client token bound to
    // a non-owner user (secret returned once); DELETE /v2/users/{id}/tokens/{tokenId}.
    ("user-token-issue", "userTokenIssue"),
    // POST /v2/human/agents accepts Claude subscription profiles: the agent is
    // created like agent_create / quick chats (the Claude runtime selected for
    // new sessions; the profile's Claude model / effort / write / exec rules,
    // launch.model / reasoningEffort override), imported into the roster and
    // optionally joined to the Project. launch sandbox / approvalPolicy /
    // networkAccess / writableRoots are refused for Claude (stage validation,
    // code unsupported_launch_option). Without this feature the route answers
    // unsupported_profile for Claude profiles.
    ("human-agent-claude", "humanAgentClaude"),
    // POST /v2/human/agents without cwd and projectId gives the agent a fresh
    // owner-private scratch workspace <config dir>/agents-scratch/<yyyymmdd>-
    // <8 hex> (0700 / protected DACL) as its cwd; a requestId retry replays
    // the answer (no second directory). Without this feature the route
    // answers cwd_required. A Project without workspace_root still answers
    // workspace_root_required.
    ("human-agent-scratch-cwd", "humanAgentScratchCwd"),
    // Claude profile write / exec rules are tri-state, unset = on: /v2/profiles
    // detail claudeAllowWriteExplicit / claudeAllowWriteDefault (same for
    // Exec), PATCH claudeAllowWrite / claudeAllowExec true | false | null
    // (null = unset); claudeAllowWrite / claudeAllowExec are the effective
    // values. Claude sessions follow their profile's current rule at every
    // start unless the rule was set for the session (cutex/session/defaults/
    // update); runtimeDefaults shows the effective values. One-time
    // migration claude-tool-defaults cleared the stored profile values.
    ("claude-tool-defaults", "claudeToolDefaults"),
    // PATCH /v2/profiles/{p} `model` / `modelReasoningEffort` on a Claude
    // profile set the profile's Claude default model / effort (`model` any
    // id or alias without spaces, null = built-in `sonnet`; effort
    // low..max, null = model default) instead of answering 400. The Claude
    // profile item `model` is the effective new-session default
    // (newSessionDefaults[profile].model, else the profile's own); detail
    // gains claudeProfileModel / claudeNewSessionModel /
    // claudeBuiltinDefaultModel and editable.claudeDefaultModel. A PATCH
    // `model` drops a disagreeing newSessionDefaults model of that profile,
    // so the written value is what new sessions get.
    ("claude-profile-default-model", "claudeProfileDefaultModel"),
    // The legacy IM exposure flag (session `exposed_to_backend`, agent_create
    // `expose_to_im`) no longer hides persistent agents: GET /v2/sessions,
    // exact-ID routes, summary and Users P2 scopes include every active
    // persistent session (`visible` true); local-only sessions keep the old
    // flag rule (includeHidden still shows them to root). agent_create drops
    // expose_to_im from its schema (still accepted, ignored). One-time
    // migration archive/im-exposure-retired/ sets the flag on existing
    // persistent sessions (older binaries list them).
    ("im-exposure-retired", "imExposureRetired"),
    // Owner-granted browser leases, cxa1-only tools and targeted device SSE.
    ("browser-relay-v1", "browserRelayV1"),
    (crate::browser_relay::files::CAPABILITY, "browserTaskFilesV1"),
    (crate::browser_relay::files::TRANSFER_DEADLINE, "browserTaskFilesTransferDeadlineV1"),
    (crate::browser_relay::model::IDENTITIES_V1, "browserIdentitiesV1"),
    // Root + loopback owner recovery for stuck browser idempotency rows.
    ("browser-idempotency-clear", "browserIdempotencyClear"),
    // Design 059: profile `browserToolSurface` (auto | command | legacy) in
    // /v2/profiles items + PATCH; auto/command offer the one `browser` tool
    // where the runtime carries it.
    ("browser-tool-surface-v1", "browserToolSurfaceV1"),
    // Design 059: a tabs.open result may say `loadState: "loading"` (the
    // tab exists and is controlled; its first load continues). Desktops
    // send it only to hosts listing this feature.
    ("browser-open-stages-v1", "browserOpenStagesV1"),
    // A failed device result may carry `error.detail` {stage?, url?,
    // netError? {code, name}, reason?, field?}: where it failed, the
    // (display-redacted) page, Chromium's net error, what was busy, which
    // field was invalid. Shape-checked here and in the façade.
    (crate::browser_relay::model::ERROR_DETAIL_V1, "browserErrorDetailV1"),
    (crate::browser_relay::model::ACTION_EVIDENCE_V1, "browserActionEvidenceV1"),
    ("browser-snapshot-coverage-v1", "browserSnapshotCoverageV1"),
    ("browser-content-read-v1", "browserContentReadV1"),
    ("browser-tab-observation-v1", "browserTabObservationV1"),
    ("browser-open-visibility-v1", "browserOpenVisibilityV1"),
    // A tab.act result may say `newTab: true` (the click opened a new tab;
    // it is granted under the opener lease, see browser-popup-grant), and
    // snapshot / find nodes of links and images may carry `url`.
    ("browser-page-links-v1", "browserPageLinksV1"),
    // Design 059 S2: profile browserToolSurface accepts `script`
    // (browser_script in a per-session Node kernel on this host).
    ("browser-script-v1", "browserScriptV1"),
    // Codex profile webSearch (native `web_search` mode: "disabled" |
    // "cached" | "indexed" | "live" | null = not set, native default) in
    // /v2/profiles items + detail config + PATCH (null clears); stored as the
    // profile-scoped root key and forwarded to native launches.
    // detail.editable.webSearch: Codex profiles. API-key preset `gemini`
    // ("Gemini (OpenAI-compatible relay)", base URL required) writes
    // "disabled" (Gemini refuses built-in tools mixed with function calls);
    // discovered gemini-* catalog rows get Google's documented metadata.
    ("profile-web-search", "profileWebSearch"),
    // Codex profile toolSchemaCompat (native `tool_schema_compat`: "off" |
    // "strict" | null = not set, off) in /v2/profiles items + detail config +
    // PATCH (null clears); stored as the profile-scoped root key and forwarded
    // to native launches (r53+ natives act on it, older ones ignore it).
    // "strict" lowers every tool-parameter enum to one shared `type` right
    // before a request is sent (Google function declarations refuse mixed /
    // typeless / nullable enums). detail.editable.toolSchemaCompat: Codex
    // profiles. Strict mode is opt-in; no preset sets it automatically.
    ("profile-tool-schema-compat", "profileToolSchemaCompat"),
    // Codex profile imageHistoryTrim ({maxInline, keep} | null = off) in
    // /v2/profiles items + detail config + PATCH (null removes; keep 1..50,
    // maxInline keep+1..500); stored as the profile-scoped root keys
    // `generated_image_history_max_inline` / `generated_image_history_keep`
    // and forwarded to native launches: at each turn start, when the history
    // holds more than maxInline generated images, all but the newest keep go
    // to the model as a placeholder with the saved file path (natives without
    // the feature ignore the keys). detail.editable.imageHistoryTrim: Codex
    // profiles. No preset sets it.
    ("profile-image-history-trim", "profileImageHistoryTrim"),
    // Data-driven API-key presets: every preset with a catalog writes it at
    // creation (deepseek, zai, zhipu, moonshot / moonshot-cn, minimax /
    // minimax-cn, xai); zai / zhipu use the Responses endpoints (/api/v1);
    // DeepSeek defaults to deepseek-flash with web_search disabled. Preset
    // items gain `modelCatalog` / `webSearch`; known-model metadata fills
    // unset catalog fields by slug; OpenRouter discovery reads context /
    // modalities / reasoning; auto quota readers for the Zhipu Coding Plan
    // (5 h + week) and OpenRouter credits; /v2/health warns about GLM
    // profiles on /api/coding/paas/v4 (finding
    // profile_chat_completions_endpoint, report-only).
    ("profile-presets-v2", "profilePresetsV2"),
    ("profile-key-check-v2", "profileKeyCheckV2"),
    // Native r53 (0.162.1) integration: Codex profile
    // providerInstructionsField (true | false | null = not set, native
    // default false) in /v2/profiles detail config + PATCH, stored as the
    // custom provider's `capabilities.instructions_field` and forwarded to
    // native launches (r53+: base instructions in the top-level Responses
    // `instructions` field instead of a `developer` message; older natives
    // ignore it). Every cutex-built native launch pins
    // `features.instant_interrupt=false`; agent message phase
    // `partial_answer` is activity class progress.
    ("native-r53", "nativeR53"),
    // profile-search-tool: Codex API-key profile `searchTool` (bool, default
    // off; /v2/profiles items + PATCH, detail.editable.searchTool = Codex
    // API-key profile). On: agents (and quick chats) get the cutex tool
    // `web_search` = one separate non-streaming Responses request to the
    // same profile's provider / model with only the built-in
    // `{"type":"web_search"}` tool, answer text + url_citation sources back,
    // provider timeout 90 s, token usage in the
    // usage ledger. Owner switch only: no preset turns it on.
    ("profile-search-tool", "profileSearchTool"),
    // cutex/session/metadata/update avatar gains optional `color` (#rrggbb)
    // for emoji / icon avatars: an emoji AND a circle colour together.
    ("agent-avatar-color", "agentAvatarColor"),
    ("session-badge", "sessionBadge"),
    ("agent-badge-tint-hex", "agentBadgeTintHex"),
    ("session-fork-profile", "sessionForkProfile"),
    ("session-fork-preview", "sessionForkPreview"),
    ("session-fork-reminder", "sessionForkReminder"),
    ("session-fork-options", "sessionForkOptions"),
    ("project-badge-wide", "projectBadgeWide"),
    ("host-storage", "hostStorage"),
    ("storage-cleanup", "storageCleanup"),
    ("storage-cleanup-categories", "storageCleanupCategories"),
    ("archived-workspace-stats", "archivedWorkspaceStats"),
    // r236: browser_open (a page in the agent login pool) needs no owner
    // approval for an agent whose session runs with full access (native
    // sandbox danger-full-access + approval never, the desktop's 完全访问;
    // live native thread settings first, the stored launch permissions
    // otherwise), even with browser.agentOpenApproval = "ask".
    // browser_claim (an owner tab, owner logins) still always asks.
    ("browser-open-full-access", "browserOpenFullAccess"),
    // profile-generic-switches: no rule keyed on a relay / base-URL domain,
    // provider name, profile name or id. (1) Codex profile switch
    // `privateChatgptAuthFile` (bool, default off; /v2/profiles items +
    // PATCH, detail.editable.privateChatgptAuthFile = Codex): explicit agent
    // launches use the host's private native ChatGPT auth.json with the
    // profile's own model / effort (both required); Human New refuses such a
    // profile. (2) Quota presets are explicit: quota-config `preset` =
    // `custom` | `usage_endpoint` (<base URL>/usage, rate_limits[0]) |
    // `deepseek_balance` | `moonshot_balance` | `moonshot_cn_balance` |
    // `zhipu_coding_plan` | `openrouter_key` (`presetOptions` lists them);
    // `auto` is refused on PUT and reported only for a profile the startup
    // migration could not resolve (presetError). /v2/profile-presets items
    // gain `quotaReader` (`autoQuota` = it is set). Startup migration
    // (archive/profile-generic-switches/) converts the legacy state.
    ("profile-generic-switches", "profileGenericSwitches"),
    // Backend auto-update (desktop docs/research/backend-auto-update-rfc-20261014.md,
    // upgrade_api.rs, docs/backend-upgrade.md): owner-only GET /v2/upgrade,
    // POST /v2/upgrade/check|stage|apply|cancel|rollback, GET
    // /v2/upgrade/runs[/{id}], GET|PATCH /v2/upgrade/settings; host event
    // cutex/upgrade/updated; /v2/host serviceManager + runtimes. Mutations
    // answer 409 upgrade_blocked {reason: unmanaged_install} unless the
    // daemon runs from a managed install (install.json).
    ("backend-upgrade", "backendUpgrade"),
    // Backend upgrade run records (`$defs/upgradeRun`, GET /v2/upgrade `run`,
    // GET /v2/upgrade/runs[/{id}], `cutex upgrade history --json`) carry
    // `nativeVersion` (the native the target release carries),
    // `previousNativeVersion` and `runtimeChange` (`native` | `package` |
    // `none`), recorded when the run is prepared; null on older records.
    ("upgrade-run-native", "upgradeRunNative"),
    // GET /v2/upgrade `installed` carries `notes` ({en, zh-CN, …} as in the
    // release manifest) and `publishedAt`, read from the installed release's
    // committed manifest; null when unknown (no manifest, older layouts).
    ("upgrade-installed-notes", "upgradeInstalledNotes"),
    // Optional components (components/README.md, components_api.rs):
    // owner-only GET /v2/components, POST /v2/components/{name}/install|remove
    // (empty body, 202 {operation}); host event cutex/components/updated;
    // backend updates keep installed components in step. Static per build:
    // component state is only in GET /v2/components.
    ("components", "components"),
    ("component-index-v1", "componentIndexV1"),
    ("runtime-setup-v1", "runtimeSetupV1"),
    ("runtime-setup-onboarding-v1", "runtimeSetupOnboardingV1"),
    ("runtime-setup-antigravity-v1", "runtimeSetupAntigravityV1"),
    // POST /v2/components/runtime-setup/uninstall {name, version}: 202 {operation} removes the one
    // selected component version nothing else keeps; 409 in_use_by_agents {references},
    // version_changed, version_busy. Profiles stay.
    ("runtime-setup-uninstall-v1", "runtimeSetupUninstallV1"),
    ("external-runtime-root-v1", "externalRuntimeRootV1"),
    ("component-dsh-adapter-v1", "componentDshAdapterV1"),
    ("component-kimi-adapter-v1", "componentKimiAdapterV1"),
    // create_project {create_workspace_root: true} (project-mutations): a
    // missing workspace_root is created (missing tail only, no `.` / `..`,
    // as the daemon user) instead of refused with workspace_root_not_found;
    // a file in the way is workspace_root_not_directory, any other failure
    // workspace_root_create_failed.
    ("project-create-workspace-root", "projectCreateWorkspaceRoot"),
    ("project-workspace-required", "projectWorkspaceRequired"),
    // DELETE /v2/profiles/{p}: profile_in_use counts only this host's
    // sessions (records of another host name that host's profiles); with
    // ?archived=detach archived references no longer refuse: their stored
    // profile is cleared (restore uses the default profile) and the 200
    // body lists them in `detachedSessions`. Active ones still refuse.
    ("profile-delete-detach-archived", "profileDeleteDetachArchived"),
    ("profile-delete-archive-batch", "profileDeleteArchiveBatch"),
    ("profile-agent-lifecycle-batch", "profileAgentLifecycleBatch"),
    ("profile-account-cleanup", "profileAccountCleanup"),
    ("profile-delete-id-fence", "profileDeleteIdFence"),
    // Fast mode per session (Codex): the record keeps the native service tier
    // (`priority` = Fast, `default`, `flex`) mirrored from
    // thread/settings/updated and sends it as `serviceTier` on every thread
    // start / resume (the native drops it on resume). runtimeDefaults
    // `serviceTier` (null = profile config); cutex/session/defaults/update
    // accepts it (`fast` is stored as `priority`; Claude sessions refuse).
    // Clients toggle a running thread with native thread/settings/update
    // {serviceTier} on a model whose model/list serviceTiers offer it.
    ("session-fast-mode", "sessionFastMode"),
    ("project-member-settings-v1", "projectMemberSettingsV1"),
    ("project-member-scope-v1", "projectMemberScopeV1"),
    ("session-member-settings-history-v1", "sessionMemberSettingsHistoryV1"),
    // 2026-10-15: new agents default to the composer's auto mode
    // (workspace-write + on-request + network on) when the agent new-thread
    // defaults are not stored (/v2/settings newThreadDefaultsBuiltin.agent).
    // One-time decision per home at the first cutex start of this release
    // (archive/fresh-agent-permissions/): a home that existed before (config,
    // accounts or session store present) gets the old danger-full-access +
    // never + network off stored explicitly; a fresh home stores nothing.
    ("fresh-agent-auto-permissions", "freshAgentAutoPermissions"),
    // 2026-10-15: notification-levels presets: `legacy` is no longer offered
    // (eventPresets / methodPresets, PATCH refuses it as unknown) and absent
    // means `default` for both tables; presets are stored explicitly. One-time
    // migration archive/notification-presets-no-legacy/ stores `default` for
    // a table that was absent or `legacy` (the owner's cells are kept). The
    // owner_notify delivery / bigAlertSound settings no longer drive any
    // notification. effective.legacyNeedsYouRequiresChannel is always false.
    ("notification-presets-no-legacy", "notificationPresetsNoLegacy"),
    // 2026-10-15: PATCH /v2/profiles/{p} planLabel also on Claude profiles
    // (<= 40 chars; null clears plan_label only: a Claude profile's legacy
    // plan_type is never shown). Claude items show the manual label
    // (planLabelSource "manual", detail.planLabelManual,
    // detail.editable.planLabel true); there is no live account plan. Older
    // hosts answer 400 "planLabel applies to Codex profiles only".
    ("profile-plan-label-claude", "profilePlanLabelClaude"),
    // 2026-10-15: PATCH /v2/client-tokens/{id} {name: string|null} (owner;
    // trimmed, 1..=60 chars, no control characters; null / blank clears)
    // sets the owner-given display name `ownerName` on a client / device
    // token record (tokens.json); GET /v2/client-tokens and GET /v2/users
    // tokens carry `ownerName` (null = none). The label never changes.
    ("client-token-rename", "clientTokenRename"),
    // 2026-10-15: GET /v2/capabilities `user.token` = the client / device
    // token the request authenticated with: {id, label, deviceName,
    // ownerName, platform} for owners, members and pending devices; null for
    // the root credential (no client token).
    ("user-own-token", "userOwnToken"),
    // 2026-10-15: GET /v2/users/me/devices → {hostId, userId, devices[]}
    // (the client tokens bound to the caller's user, /v2/users token items +
    // `current`) and DELETE /v2/users/me/devices/{tokenId} → {tokenId,
    // revoked: true, current} (revokes one of them; another user's token or
    // an unknown id: 404 client_token_not_found). Owner (root or an
    // owner-bound token) = the owner user's devices; a pending device: 403
    // user_pending.
    ("user-own-devices", "userOwnDevices"),
    // 2026-10-15: extra usage source kind `zcode` (usage/external_zcode.rs,
    // docs/usage-pricing.md §6): POST /v2/usage/sources {kind: "zcode", path:
    // <ZCode home, ~/.zcode>}; the scanner reads only the token / id columns
    // of completed rows of <path>/cli/db/db.sqlite `model_usage` over a
    // read-only connection. GET /v2/usage/sources kinds / defaults list it.
    ("usage-source-zcode", "usageSourceZcode"),
    // 2026-10-15: host event cutex/sessions/changed {added, removed, changed,
    // projectsChanged, hostId} under cutexSessionId `cutex.host` (owner only)
    // from a Management watcher of the session and Agent Management stores
    // (sessions_watch.rs): writes of other processes (agent_create in the
    // Agent Bus service) now reach live event streams.
    ("sessions-changed-event", "sessionsChangedEvent"),
    (super::session_deltas::CAPABILITY, "sessionDeltasV1"),
    (super::session_deltas::HOST_CAPABILITY, "sessionDeltasHostV1"),
    (super::session_deltas::RESOURCES_CAPABILITY, "sessionDeltasResourcesV1"),
    // 2026-10-15 (owner decision): agent_create / member_replace `task` is a
    // delegation from the calling agent to the new agent (asks/create_task.rs):
    // the agent starts idle, then the task goes through agent_delegate, so its
    // questions, progress and result return to the creator. The result gains
    // `task_mode: "delegation"` and `delegation` (the agent_delegate reply:
    // delegation id, state, created, detail; or {ok: false, code, detail,
    // note} when the agent exists but the task was not delegated). Argument
    // `task_mode: "message"` keeps the plain start message (`first_message`).
    // Human-reviewed bootstrap intents keep their reviewed start message.
    ("agent-create-task-delegation", "agentCreateTaskDelegation"),
    ("tool-action-receipts", "toolActionReceipts"),
    ("agent-archive-kind-v1", "agentArchiveKindV1"),
    // 2026-10-16 (owner decision): Claude Code safety checks under full
    // access (docs/safety-grants.md, safety_checks.rs). The adapter declines
    // them at once and reports a safety block; cutex keeps it as an owner
    // notice (origin system, systemKind safetyBlock, field safetyBlock;
    // event system.safetyBlock, needsYou by default). Root-only session
    // methods cutex/safetyCheck/grant {blockId} (one exact retry, used once,
    // 30 minutes; the agent gets the owner input 主人已批准一次：…) and
    // cutex/safetyCheck/dismiss {blockId}; GET /v2/safety-checks
    // ?state=open|all&agentId=&limit=. Live via cutex/ownerNotify/created|updated.
    ("claude-safety-grants", "claudeSafetyGrants"),
    ("safety-block-stale", "safetyBlockStale"),
    // 2026-10-16: Windows sandbox readiness. Native `windowsSandbox/readiness`
    // (no params; `{status: ready|notConfigured|updateRequired}`) on a
    // session (POST /v2/sessions/{id}/app-server/requests: that runtime's native
    // home) and on POST /v2/codex/requests (the shared home new agents adopt),
    // plus `windowsSandbox/setupStart` with exactly `{mode: "unelevated"}`
    // (no cwd; elevated setup = UAC, local sandbox users, firewall rules:
    // refused, 400). Owner only. The host route answers after native's
    // `windowsSandbox/setupCompleted` (`result.completed {mode, success,
    // error}`, null on timeout); the session route answers `{started}` and the
    // completion arrives as that session's native event. Running threads keep
    // the sandbox level they started with: the agent needs a relaunch.
    ("windows-sandbox-readiness", "windowsSandboxReadiness"),
    // 2026-10-16 (owner decision): the desktop's 「自动」 mode is
    // workspace-write + on-request + the native automatic reviewer. POST
    // /v2/human/agents and /v2/human/sessions `launch.approvalsReviewer`
    // ("user" | "auto_review"; legacy "guardian_subagent" = auto_review) is
    // stored on the session record, sent as native `approvalsReviewer` on
    // thread/start and every start / resume (`-c approvals_reviewer` for owner
    // launches), and mirrored from thread/settings/updated so a running
    // change survives relaunch. /v2/settings newThreadDefaults.<kind> gains
    // `approvalsReviewer` (built-in `auto_review` for both kinds; null =
    // built-in). Without this feature `launch` refuses the field (unknown
    // field) and new threads keep the profile's reviewer (native `user`).
    ("launch-approvals-reviewer", "launchApprovalsReviewer"),
    // Browser relay (desktop 0.1.3): the desktop may report its precise
    // refusal reasons — external_pages_off, external_proxy_unavailable,
    // private_address_blocked, reserved_address, protected_endpoint,
    // remote_loopback — instead of external_pages_unavailable (each with a
    // fixed agent hint).
    ("browser-refusal-reasons", "browserRefusalReasons"),
    // Browser relay grant source {kind:"popup", openerLeaseId}: a tab the
    // leased agent's own click opened is granted to the same agent without a
    // new owner approval, only while the opener lease is active for that agent
    // on the same device connection; it inherits the opener lease's origin.
    ("browser-popup-grant", "browserPopupGrant"),
    // 2026-10-18: a browser_act wheel scroll result may carry
    // `scroll {dx, dy, atEdge}`: CSS px the scrolled container moved and
    // whether it now sits at the edge in the requested direction (e.g. the
    // bottom for `down`). The desktop sends it only when advertised.
    ("browser-scroll-outcome", "browserScrollOutcome"),
    // Desktop main may attach its observed main-frame transition to an
    // acknowledged tab.act click. Older desktops omit the field.
    (crate::browser_relay::edit_actions::CAPABILITY, "browserEditActionsV1"),
    ("browser-action-navigation-v1", "browserActionNavigationV1"),
    ("browser-click-dialog-v1", "browserClickDialogV1"),
    ("browser-action-batch-v1", "browserActionBatchV1"),
    ("browser-action-batch-readback-v1", "browserActionBatchReadbackV1"),
    ("browser-locator-v1", "browserLocatorV1"),
    // 2026-10-16: Kimi Code membership plan. Quota reader `kimi_code_plan`
    // (quota-config `presetOptions`): GET <profile base URL>/usages on the
    // Kimi Code API (api.kimi.com / api.kimi.ai `/coding/v1`, Bearer key),
    // 5 h window `limits[0]`; quota mode `used_ratio` (used share 0..1) and
    // reader config `optional` (a window never read is not reported).
    // API-key presets `kimi-code` (api.kimi.ai) / `kimi-code-cn`
    // (api.kimi.com): family `kimi-code`, Kimi Code catalog (k3, k3-256k,
    // kimi-for-coding, kimi-for-coding-highspeed), web_search live; a new
    // profile starts with the reader plus optional `week` (legacy plans) and
    // `month` (monthly total) extras.
    ("kimi-code-plan", "kimiCodePlan"),
    // 2026-10-16: copy a profile to another host (owner only, POST only).
    // POST /v2/profiles/{p}/export {includeCredentials?: bool} -> {bundle,
    // credentialsIncluded, credentialKind}: bundle schemaVersion 1 (settings,
    // config.toml profile part, effective model catalog + overlay). With
    // includeCredentials (loopback connection only, else 403
    // `credentials_loopback_only`) an API-key profile's key and settings
    // secrets are included; a ChatGPT login or Claude account credential never
    // is. Each export / import is audited without values.
    // POST /v2/profiles/import {bundle, name} -> 201 profile detail +
    // credentialsCopied + warnings [{code: needsLogin | claudeAccountRebound |
    // privateAuthReset | runtimeDockerImage | proxyCleared | proxyCopied |
    // secretFieldsCleared, ...}]; never overwrites (409 profile_name_conflict);
    // 400 unsupported_bundle for a bundle this cutex does not read.
    ("profile-transfer", "profileTransfer"),
    // 2026-10-17: network access and extra writable roots of a running
    // workspace-write Codex session (sandbox_extras.rs). Owner only.
    // GET /v2/sessions/{id}/sandbox-extras -> {cutexSessionId, sandbox,
    // networkAccess, writableRoots, editable, reason}; PATCH with
    // {networkAccess?, writableRoots?} stores them on the session record
    // (kept across runtime restart, relaunch and daemon restart) and sends
    // native thread/settings/update when the runtime is connected; the answer
    // adds `changed` and `live {status: applied | offline | failed,
    // diagnostic?}` (applied = from the next turn). Refusals: 409
    // sandbox_not_workspace_write | unsupported_runtime (Claude) |
    // session_retired; 400 invalid_writable_root (relative, missing, not a
    // directory, > 32) | writable_root_in_cutex_home.
    ("session-sandbox-extras", "sessionSandboxExtras"),
    // 2026-10-17: persistent "always allow" rules of Claude agents, per
    // workspace (claude_permission_rules.rs; runtime/claude/permission_rules.rs).
    // GET|PUT /v2/sessions/{id}/claude-permission-rules -> {cutexSessionId,
    // workspace, revision, updatedAt, allow, supported} (+ PUT `sessions:
    // [{cutexSessionId, status: live | nextStart | unsupported}]`); PUT body
    // {allow, expectedRevision?}; 409 unsupported_runtime / revision_conflict,
    // 400 invalid_rule. An approval answered with `{"decision":
    // {"acceptWithClaudeRules": {"rules": [...]}}}` (rules offered in the
    // request's `claudePermissionRules`) adds them. Owner only.
    ("claude-permission-rules", "claudePermissionRules"),
    // 2026-10-17 (owner decision, claude-agent-gaps Q1 / Q3): Claude Code's
    // own settings sources and the host's MCP layers for Claude agents
    // (runtime/claude/code_sources.rs, profiles/claude_code.rs). Profiles
    // (Claude): `claudeSettingSources` (effective, ["project","user"] subset;
    // null on Codex), `claudeAiConnectors`; detail
    // `claudeSettingSourcesExplicit` (null = default) / `…Default` ([]) /
    // `…Options`; PATCH `claudeSettingSources` (list or null) and
    // `claudeAiConnectors` (bool). Existing profiles keep no sources; Claude
    // profiles created from now on start with ["project"]. `user` = the
    // Claude account home, never ~/.claude. Claude agents also get the
    // merged global / project / agent MCP servers (stdio + http; secrets in
    // the adapter env only). GET /v2/sessions/{id}/claude-code -> {next,
    // launched, servers [{name, layers, transport, status included |
    // disabled | skipped, reason, ignoredFields}], adapterSupports,
    // restartNeeded}; 409 unsupported_runtime for Codex agents. Applies at
    // the next runtime launch; adapter-gated (features.json settingSources /
    // mcpServers / claudeAiConnectors).
    ("claude-code-sources", "claudeCodeSources"),
    // 2026-10-22: Claude auto-compaction per profile. Profile item / detail
    // `claudeCompaction: {window, percent} | null` (+ detail
    // `claudeCompactionError`), PATCH `claudeCompaction` (null removes);
    // stored in profiles/<id>/claude-runtime.json, next runtime start.
    ("claude-compaction", "claudeCompaction"),
    // 2026-10-23: Claude auto-compaction per model. Profile item / detail
    // `claudeCompactionModels: {"<model id>": {window, percent}} | null` (+
    // detail `claudeCompactionModelsError`), PATCH (null / {} removes); stored
    // in profiles/<id>/claude-compaction-models.json (claude-runtime.json is
    // unchanged), passed to the adapter at the next runtime start. Applied by
    // adapters whose features.json declares `compactionModels` (claude-r24):
    // at Claude Code start and on every model switch; other models use
    // claudeCompaction.
    ("claude-compaction-models", "claudeCompactionModels"),
    // 2026-10-17: Claude P0. GET /v2/sessions/{id}/skills (root) -> the
    // Codex skills/list shape for a Claude agent's managed roots (workspace
    // .agents/skills + .claude/skills, account cutex-skills, host
    // ~/.cutex/claude-skills), read without the runtime; Codex agents 409
    // unsupported_runtime. Clients send the listed paths as `skill` inputs.
    ("baidu-pan", "baiduPan"),
    ("claude-session-skills", "claudeSessionSkills"),
    // 2026-10-17: cutex/session/history/revert accepts `rewindFiles: true`
    // for Claude agents (the adapter restores files from Claude Code's
    // checkpoint of the first removed turn; Codex refuses with
    // rewind_files_unsupported). Claude file checkpointing now defaults on
    // (profile claudeFileCheckpointingDefault true).
    ("claude-rewind-files", "claudeRewindFiles"),
    // 2026-10-17: POST /v2/human/agents and /v2/human/sessions accept
    // `launch.claudePermissionMode` (default | acceptEdits | plan | auto |
    // bypassPermissions) for Claude profiles: the agent starts in that Claude
    // Code permission mode (sent once at its first runtime start; plan = plan
    // mode over the adapter's default). Codex profiles and modes the selected
    // Claude runtime does not offer answer 400 unsupported_launch_option.
    // Profiles (Claude) list the offered modes as `claudeLaunchPermissionModes`.
    ("claude-launch-permission-mode", "claudeLaunchPermissionMode"),
    // Owner agent creation resolves saved sandbox/approval defaults for every
    // runtime. DSH and Antigravity accept explicit sandbox/approval overrides.
    // Successful runtime-specific fallbacks are reported as permissionFallback.
    ("runtime-create-permissions-v1", "runtimeCreatePermissionsV1"),
    // 2026-10-17: owner-only import of Claude Code skills into the host's
    // shared ~/.cutex/claude-skills (management/v2/claude_skills_import.rs).
    // GET /v2/claude/skills/import[?source=<abs dir>] -> {source,
    // defaultSource, sourceExists, target, skills [{name, title, description,
    // bytes, files, exists, importable, reason?}], truncated}; POST {source?,
    // names, overwrite?} -> {imported, skipped [{name, reason}], failed}.
    // Default source = the host user's ~/.claude/skills. Copies only (never
    // touches the source); symlinks leading out of the source are refused.
    ("claude-skills-import", "claudeSkillsImport"),
    // 2026-10-17: Claude P2. A Claude agent's foreground subagent transcripts
    // (adapter features.subagentTranscripts): native `thread/read` on the
    // `claude:<session>:task:<id>` reference of a subAgentActivity item passes
    // the sub-agent lineage check (the adapter answers `parentThreadId`), and
    // the adapter's live frames for it are published stream-only on the
    // parent session (native threadId intact) once the parent's activity item
    // named it. Without this capability reads still work, frames do not.
    ("claude-subagent-transcripts", "claudeSubagentTranscripts"),
    // 2026-10-17: native `thread/searchOccurrences` {threadId, searchTerm,
    // cursor?, limit? 1..200} is forwarded for the bound thread (read grant;
    // never a sub-agent thread; `thread/search` stays denied). Codex natives
    // 0.160+ and Claude adapters (features.threadSearch) answer {data
    // [{turnId, itemId, snippet, snippetMatchRange {start, end} (UTF-16),
    // turnCursor}], nextCursor}; older natives answer method-not-found.
    ("thread-search-occurrences", "threadSearchOccurrences"),
    // 2026-10-17: host proxy modes. /v2/settings `proxy` = {mode: system | none
    // | manual, url (credentials redacted), urlHasCredentials, noProxy,
    // loopbackNoProxy (always bypassed, not editable), system {url, source:
    // environment | windowsSystem | macosSystem} | null (what "follow system"
    // resolves to now; Windows: env, then registry ProxyServer / ProxyOverride;
    // macOS: env, then `scutil --proxy` HTTPS / HTTP + ExceptionsList; no PAC),
    // editable, warning}; PATCH {mode, url?, noProxy?} (omitted url keeps the
    // stored one). Also the proxy of cutex's own requests (upgrades,
    // components, LiteLLM catalog, webhooks); loopback always direct; SOCKS
    // only reaches runtimes. A 407 reads "the proxy requires authentication".
    // Changing it needs the root credential: a client / device token gets 403
    // proxy_owner_credential_required. `forceHttpTransport` is retired (400).
    ("proxy-modes", "proxyModes"),
    // 2026-10-17: /v2/profiles items `proxy` = {mode: inherit | none | manual,
    // url (redacted), urlHasCredentials, noProxy, effective {mode, url,
    // source}, editable}; PATCH `proxy` {mode, url?, noProxy?} | null
    // (= inherit). Used by the Profile's runtimes (Codex and Claude, new
    // runtimes only), quota readers, model discovery and web_search. Same
    // root-credential rule as proxy-modes.
    ("profile-proxy", "profileProxy"),
    // 2026-10-17: agent service_register / service_update validate the whole
    // request before raising any owner approval (an invalid request never
    // reaches the owner). Static roots: inside the caller's cwd / project
    // workspace (or its own cutex-managed scratch cwd under agents-scratch /
    // chats) need nothing; any other existing root outside the cutex home
    // raises an approval (kind static_root, or folded into the
    // service_lifetime approval of a persistent request; details.staticRoot
    // = the canonical root, allowedRoots); the cutex home, filesystem roots
    // and the user home (or anything containing it or the cutex home) stay
    // 403 static_root_forbidden, whose detail now lists the allowed roots.
    ("static-root-approval", "staticRootApproval"),
    // 2026-10-17: agent tool service_restart {slug}: the owning agent restarts
    // its running managed service with the unchanged command (no approval;
    // external / static 409 not_managed, owner-stopped 409 service_stopped).
    // The Bus records `restartRequestedAt` on the registry record and the
    // supervisor restarts it like POST /v2/services/{slug}/restart.
    // service_update no longer asks again when the effective command, cwd,
    // env and runtime are unchanged.
    ("services-agent-restart", "servicesAgentRestart"),
    ("services-registrant-change-notices", "servicesRegistrantChangeNotices"),
    // 2026-10-18: session resource activity.lastConversationAt (sessionActivity
    // version 3, also activity.lastTurnStartedAt): the last real conversation
    // activity (turn started, output, tool call, file change, a turn ended
    // other than interrupted), persisted in session-activity-state.json.
    // Runtime start / stop / restart, reconnects and session metadata never
    // move it. /v2/summary agents[].lastActivityAt now follows it (then a
    // non-interrupted lastTurn end, then createdAt) instead of the runtime's
    // lastEventAt / updatedAt.
    ("session-conversation-activity", "sessionConversationActivity"),
    // 2026-10-18 (owner Q26): the desktop's "upgrade runtime" action for a
    // Claude agent, the HTTP form of `cutex human claude repin <id>`
    // (management/v2/claude_runtime_api.rs, rules in runtime/claude_pin.rs).
    // GET /v2/sessions/{id}/claude-runtime (root) -> {current {release,
    // missing}, pending {release, requestedAt} | null, selected {release} |
    // null, selectedError, direction upgrade | downgrade | change | none,
    // upgradeAvailable, dryRun {outcome applied | deferred | unchanged |
    // skipped, reason, restartRequired} | null}; POST
    // /v2/sessions/{id}/claude-runtime/repin {target?} (owner only) ->
    // {result {outcome, reason, restartRequired, previous, target}, runtime}.
    // A running agent is never restarted: deferred = applies at its next
    // fresh runtime start. 409 claude_repin_refused (details.reason, nothing
    // changed), claude_runtime_changed, claude_runtime_not_installed,
    // unsupported_runtime, remote_session. Schema export `claude-runtime`.
    ("claude-runtime-repin", "claudeRuntimeRepin"),
    ("acp-runtime-repin", "acpRuntimeRepin"),
    ("acp-approval-authority-v1", "acpApprovalAuthorityV1"),
    // 2026-10-18: the repin offer without a per-agent request. Claude session
    // resources carry runtime.claudeRuntime {release, pendingRelease | null}
    // (absent on other sessions; in single sessions, list items and archived
    // ones) and GET /v2/sessions carries claudeRuntime {selectedRelease |
    // null}, the release for new Claude sessions. cutex/sessions/changed
    // names a session whose pin or pending repin changed (applied, deferred,
    // applied at start, dropped) and sets claudeRuntimeChanged when the
    // selected release changed (`cutex human claude install`), so a client
    // that reloads the list on that event stays current.
    ("session-claude-runtime", "sessionClaudeRuntime"),
    ("claude-runtime-display-version", "claudeRuntimeDisplayVersion"),
    // 2026-10-18: Profile looks on the host, the same on every device
    // (crate::profiles::avatar). GET|PUT|DELETE /v2/profiles/{p}/avatar
    // (PUT {contentType, data}: square PNG / JPEG / WebP <= 48 KiB, 16..=512
    // px, like user avatars) and /v2/profiles/{p}/intro-portrait (<= 2 MiB,
    // each side <= 1024 px); GET answers the image with an ETag
    // (If-None-Match -> 304). Profile items carry avatarEtag /
    // introPortraitEtag; appearance.avatarThemes (non-empty unique known
    // ids, detail.avatarThemeOptions; null = default by model family) and
    // appearance.introGreeting (<= 300 chars), both PATCHable (null clears).
    // Keyed by profile id; removed with the profile. Images in
    // runtime/profile-avatars/ (never config.json / accounts.json).
    ("profile-avatar", "profileAvatar"),
    // Full portrait/emoji/letter style is independent of legacy avatarThemes.
    // Nullable appearance.avatarStyle has its own appearance revision/clock.
    ("profile-avatar-style", "profileAvatarStyle"),
    // Same path-safe alphabet; matches desktop catalog themes up to 32 bytes.
    ("profile-avatar-style-theme-32", "profileAvatarStyleTheme32"),
    ("profile-avatar-style-import-if-unset", "profileAvatarStyleImportIfUnset"),
    // Explicit fixed/inherit session intent; mode and avatar share a CAS field.
    ("session-avatar-mode", "sessionAvatarMode"),
    ("session-avatar-pictures", "sessionAvatarPictures"),
    (super::peer_avatars::FEATURE, "peerAgentAvatarPictures"),
    // Read-only immutable creation provenance; historical unknown stays null.
    ("session-created-by", "sessionCreatedBy"),
    // Owner's per-user/per-host answered-through desktop guide version.
    ("guides.preferences", "guidesPreferences"),
    ("archived-agents-v1", "archivedAgentsV1"),
    ("profile-account-link", "profileAccountLink"),
    // 2026-10-19: import Profiles from CC Switch (farion1231/cc-switch; owner
    // only, crate::profiles::cc_switch, read-only). GET
    // /v2/profile-imports/cc-switch -> {found, source {path, format
    // sqlite|json, schemaVersion} | null, error {code, message} | null,
    // providers [{id, app claude|codex, name, baseUrl, model, current, hasKey,
    // supported, reason, existingProfile}]} (never a key; schema > 20 ->
    // error unsupported_version). POST {items: [{id, app, name?}]} (1-50) ->
    // {created [{id, app, profile}], failed [{id, app, code: provider_gone |
    // unsupported | no_key | profile_exists | invalid | store_unavailable,
    // message}]}; created through the POST /v2/profiles path (Codex -> apiKey
    // profile; Claude -> Claude API account + claude profile).
    ("profile-import-cc-switch", "profileImportCcSwitch"),
    // Host owner in person (cutex-desktop docs/research/host-ownership-20261019.md
    // §1): GET /v2/host `owner` {displayName, fingerprint, confirmed, source}
    // for every principal (members and pending devices included);
    // PUT /v2/users/owner-person {publicKey} and DELETE /v2/users/owner-person
    // → {owner} (owner-local only, see owner-local-only: paired devices'
    // tokens and remote listeners get 403 owner_person_local_only); persons-v1.json
    // ownerPerson {publicKey, setAt, source}; audit ownerPersonSet; CLI
    // `cutex management owner show|set-person|clear-person`.
    ("host-owner-person", "hostOwnerPerson"),
    // Owner's paired devices, limit 1 (cutex-desktop
    // docs/research/host-ownership-20261019.md §5): a pairing code for the
    // owner lives 5 minutes (others 10) and says `ownerDevice: true`; every
    // token newly bound to the owner (pairing, assignment, person-key
    // auto-binding, the CLI = via "ssh") is a new owner device: host event
    // cutex/access/ownerDeviceAdded {tokenId, label, deviceName, platform,
    // scope, at, via}; GET /v2/users/owner/new-devices → {devices[]} (owner
    // principals) and POST /v2/users/owner/new-devices/{tokenId}/ack →
    // {tokenId, acknowledged}; users-v1.json newOwnerDevices.
    ("owner-device-notice", "ownerDeviceNotice"),
    // Limit 2: root-identity actions only owner-local ("本机和 SSH 都算"): a
    // loopback listener with the root credential or with an owner token
    // issued by `cutex management client-token issue` on the host (token
    // `issuedVia: "hostCli"`; an SSH-tunnelled desktop), or the CLI; never a
    // paired device's token (`issuedVia: "pairing"`). Actions: setting the
    // owner person (403 owner_person_local_only), turning
    // ownerRequiresApproval off, creating pairing codes, pairing / enabling
    // peers (POST /v2/peers, POST /v2/peers/invites, PATCH /v2/peers/{id}
    // enabled true, PATCH /v2/settings peers.enabled true), reading
    // config.json through /v2/fs/file; else 403 owner_local_only {action,
    // clientToken, issuedVia}. /v2/capabilities user.ownerLocal says whether
    // this connection counts; token items carry issuedVia.
    ("owner-local-only", "ownerLocalOnly"),
    // r290 P10 (B6): a full-scope owner device (any listener, relay too)
    // may always turn off / remove / revoke (peer disable / remove, PATCH
    // /v2/settings {peers:{enabled:false}}, POST /v2/relay/pairing
    // {enabled:false}, DELETE /v2/relay/certificates/{id}, invite cancel /
    // deny). Widening (pairing codes / invites / approvals, peers on, public
    // pairing on, owner approval off) answers 428 owner_confirm_required
    // {action, summary, confirmToken, expiresAt, ttlSeconds}; the same
    // request repeated with ?ownerConfirm=<confirmToken> (single use, 2 min,
    // bound to the token and action) runs and publishes host event
    // cutex/access/ownerRemoteAction {action, summary, tokenId, label,
    // deviceName, platform, connection, at}.
    ("owner-device-confirm", "ownerDeviceConfirm"),
    // r290 P10 (B3): relay device leaf 30 days, renewable from day 15; an
    // expired leaf renews with the same key for 30 days over a restricted
    // grace connection (only GET /v2/relay-certificate and POST
    // /v2/relay-certificate/renew; 403 relay_certificate_expired otherwise);
    // GET /v2/relay-certificate adds graceUntil, expired; device rows (GET
    // /v2/users tokens[], GET /v2/client-tokens) carry relayCertificate
    // {certificateId, expiresAt, renewableFrom, graceUntil, state}.
    ("relay-certificate-grace", "relayCertificateGrace"),
    // r290 P10 (a): re-pairing the same device replaces it: POST /v2/pair
    // {previousToken} → replacedTokenId; QR v2 apply {previousToken} or the
    // same CSR key → the invite shows replacesDeviceId and approval removes
    // the old token in the same write.
    ("device-repair-replaces", "deviceRepairReplaces"),
    // r290 P10 (b): pairing-code lockout is per source (IPv4 / IPv6 /64);
    // the host-wide lock voids only older codes and a code issued during it
    // lifts it.
    ("pairing-lockout-owner-override", "pairingLockoutOwnerOverride"),
    // Limit 3: per-device scope "full" | "chat" | "read" on client / device
    // tokens (pairing-code `scope`, `client-token issue --scope`, PATCH
    // /v2/client-tokens/{id} {scope}); effective rights = user's rights ∩
    // scope (access::device_scope_gate; 403 device_scope_denied {scope,
    // required}); token items and /v2/capabilities user.token carry `scope`,
    // user.scope = this connection's scope.
    ("device-scope", "deviceScope"),
    // Owner decision 2026-12-24 (audit56-1b F4): a `chat` device may answer
    // item/commandExecution/requestApproval and item/fileChange/requestApproval
    // with accept / acceptForSession / decline / cancel (or a JSON-RPC error).
    // Lasting-rule decisions and other approvals still need `full`.
    ("chat-scope-session-approvals", "chatScopeSessionApprovals"),
    // Remote close of a desktop client (cutex-desktop
    // docs/research/remote-close-desktop-20261019.md; clients_api.rs):
    // POST /v2/clients/presence {installId, instanceId, appName, appVersion,
    // deviceName, platform, allowRemoteClose} -> {instanceId,
    // heartbeatSeconds: 60, state, closeRequest} (heartbeat; in memory,
    // dropped after 3 missed heartbeats; any principal, pending included);
    // GET /v2/clients -> {clients[]} (owner with scope full: all, others
    // their own user's); POST /v2/clients/{instanceId}/close {graceSeconds?}
    // -> 202 {instanceId, state} (owner or same user, scope full; 403
    // client_close_forbidden, 404 client_not_found, 409
    // remote_close_disabled; audited); POST /v2/clients/{instanceId}/closing
    // {outcome: closing|cancelled} (the registering credential only); host
    // events cutex/client/closeRequested {instanceId, requestedBy
    // {deviceName, userId, local}, graceSeconds, at} and
    // cutex/client/stateChanged {instanceId, state}.
    ("client-remote-close", "clientRemoteClose"),
    ("client-presence-lifecycle", "clientPresenceLifecycle"),
    // 2026-10-20: per-user home page settings on the host (cutex-desktop
    // docs/research/home-page-20261019.md §1; management::user_home):
    // GET /v2/users/me/home -> {revision, home: {...}|null, coverEtag,
    // updatedAt}; PUT {revision, home} (optimistic concurrency, 409
    // home_revision_conflict {revision}; home <= 64 KiB JSON, known keys
    // layout / blocks / bio / sidebarEntry / showWhenEmpty / homeHost / pins
    // checked, unknown keys kept; 400 invalid_home, 413 home_too_large);
    // GET|PUT|DELETE /v2/users/me/home/cover (PUT {contentType, data}: PNG /
    // JPEG / WebP <= 2 MiB, each side <= 4096 px; GET with ETag). Own record
    // only (owner or a bound user; pending 403 access_pending); device scope
    // read may only read. Stored in runtime/users/home/.
    ("user-home", "userHome"),
    // 2026-10-21: home pins of kind `page` (management::user_home
    // valid_page_key): a client page, key `<pageId>:<argument>` (page id
    // [a-z][a-z0-9._-]{0,63}, argument not empty), e.g.
    // `project-view:<projectId>`. A cutex with `user-home` but without this
    // answers 400 invalid_home for such a pin.
    ("user-home-page-pins", "userHomePagePins"),
    // 2026-10-20: service home page tiles (cutex-desktop
    // docs/research/home-page-20261019.md §2; services::tile): register /
    // update (POST|PATCH /v2/services, service_register / service_update)
    // take an optional static `tile` template and / or `tilePath` (a path
    // inside the service, default /.well-known/cutex-tile.json);
    // GET /v2/services/{slug}/tile -> {tile|null, fetchedAt, error|null,
    // source: static|service} (fetched through the service's loopback
    // upstream, 2 s, <= 16 KiB, strict template, cached refreshSeconds >= 60);
    // GET /v2/services/{slug}/tile/image (PNG / JPEG / WebP <= 512 KiB).
    ("service-tiles", "serviceTiles"),
    // Host setting `promptCacheKey {enabled}` (design 034, default off) in
    // GET|PATCH /v2/settings: when on, each native launch is pinned to a
    // stable Responses prompt cache key per host + workspace
    // (`cutex-<host>-<sha256(cwd)[:16]>`, passed as
    // `-c prompt_cache_key="<key>"` after probing the exact native with
    // `--prompt-cache-key-capability`; r54+ fork natives advertise it).
    // Applies to launches started after the change; older natives keep
    // per-thread keys. Never refuses a launch: without support or when the
    // probe fails the native starts without the key. GET /v2/settings
    // `promptCacheKeyStatus`: off | pending | active | unsupported |
    // probe_failed (the last launch's probe).
    ("prompt-cache-key", "promptCacheKey"),
    // r265 (docs/development/r265-profile-variants.md): profile items
    // providerInterfaces / credential / runtimeVariants / defaultVariant /
    // runtimeCompatibility; POST /v2/profiles/{p}/variants, PATCH|DELETE
    // /v2/profiles/{p}/variants/{v}; PATCH defaultVariant / credential and
    // write-only DSH apiKey (null clears); POST /v2/human/{agents,sessions}
    // variantId; session resource launchBinding.
    ("profile-runtime-variants", "profileRuntimeVariants"),
    // r266 (docs/development/r266-kimi-profiles.md): runtime kimi in
    // runtimeVariants / runtimeCompatibility, POST …/variants {runtime:kimi}
    // on Kimi / Moonshot API-key profiles, Kimi-kind profiles (POST
    // /v2/profiles {kind:kimi, kimiAccount}, PATCH kimiAccount),
    // credential.kimiAccountId. Advertised whether or not the kimi-runtime
    // component is installed (rows say componentNotInstalled).
    ("kimi-runtime-profiles", "kimiRuntimeProfiles"),
    ("antigravity-runtime-profiles", "antigravityRuntimeProfiles"),
    // r266: /v2/kimi/accounts (Kimi subscription logins, device code driven
    // by Management; never a token on the wire).
    ("kimi-accounts", "kimiAccounts"),
    // r271 owner admission (desktop design 050 §5). A busy host authority
    // fence is `admission_busy` / `queuedReason: hostBusy`, never a pause;
    // `queuedReason` on queued submits and events.
    ("owner-admission-busy-v1", "ownerAdmissionBusyV1"),
    // `allowHeld: true` on cutex/userInput/submit: `disposition: "held"`
    // (`heldBy: hostBusy`), `cutex/userInput/held`, then the usual outcome
    // events or `cutex/userInput/failed` code `admission_timeout`.
    ("owner-admission-held-v1", "ownerAdmissionHeldV1"),
    // queue/list `ownerAdmission {state, reason}` + `admissionFresh`.
    ("owner-admission-state-v1", "ownerAdmissionStateV1"),
    // r276: cutex/runtime/closing / closed carry `requestedBy {kind: agent,
    // runtimeAgentId, cutexSessionId?, name?}` when an agent's own `cutex`
    // CLI asked for the stop; without it a stop is the owner's or the CLI's
    // (`reason: cutex_cli`).
    ("runtime-stop-requested-by", "runtimeStopRequestedBy"),
    #[cfg(target_os = "linux")]
    ("job-service", "jobService"),
];

// Check once at Management startup. A capabilities request must never probe disk.
#[cfg(not(feature = "external-subagents"))]
pub mod external_subagents_warning {
    use crate::config::paths;
    use serde_json::{json, Value};
    use std::{path::Path, sync::OnceLock};

    const MODULE: &str = "external-subagents";
    const WARNING: &str = "Existing data found for a module missing from this build. Restore a build with the module before relying on its data protection or backups.";
    static DETECTED: OnceLock<bool> = OnceLock::new();

    fn present(home: Option<&Path>, custom: Option<&Path>, config: Option<&Path>) -> bool {
        config.is_some_and(|p| p.join(MODULE).is_dir())
            || home.is_some_and(|p| p.join(".cutex-external").is_dir())
            || custom.is_some_and(|p| p.is_absolute() && p.is_dir())
    }

    pub fn check_at_startup() {
        DETECTED.get_or_init(|| {
            // As with the module itself, never consult a real override in a test home.
            let custom = (!paths::real_home_forbidden())
                .then(|| crate::config::env::var_os("CUTEX_EXTERNAL_HOME"))
                .flatten()
                .map(std::path::PathBuf::from);
            let found = present(
                paths::home_dir().as_deref(),
                custom.as_deref(),
                paths::config_dir().ok().as_deref(),
            );
            if found {
                eprintln!("warning: {MODULE}: {WARNING}");
            }
            found
        });
    }

    pub(in crate::management::v2) fn annotate(
        value: Value,
        stream: &std::net::TcpStream,
        root: bool,
    ) -> Value {
        add(value, DETECTED.get() == Some(&true), || {
            root && stream.peer_addr().is_ok_and(|addr| addr.ip().is_loopback())
                && crate::management::users::caller_is_owner()
                && crate::management::listeners::current_client_token().is_none()
        })
    }

    fn add(mut value: Value, found: bool, local_owner: impl FnOnce() -> bool) -> Value {
        if found && local_owner() {
            let warnings = &mut value["warnings"];
            if warnings.is_null() {
                *warnings = json!([]);
            }
            if let Some(items) = warnings.as_array_mut() {
                items.push(json!({"code":"moduleNotBuilt","module":MODULE,"message":WARNING}));
            }
        }
        value
    }

    #[test]
    fn startup_warns_for_any_existing_module_directory_without_creating_or_changing_it() {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let custom = root.join("custom");
        let check = || present(Some(&root), Some(&custom), Some(&root));
        assert!(!check());
        assert!(!root.exists());
        std::fs::create_dir(&root).unwrap();
        for dir in [
            root.join(MODULE),
            root.join(".cutex-external"),
            custom.clone(),
        ] {
            std::fs::create_dir(&dir).unwrap();
            let marker = dir.join("sentinel");
            std::fs::write(&marker, b"unchanged").unwrap();
            assert!(check());
            assert_eq!(std::fs::read(&marker).unwrap(), b"unchanged");
            std::fs::remove_file(marker).unwrap();
            std::fs::remove_dir(&dir).unwrap();
            assert!(!check());
        }
        std::fs::write(&custom, b"file").unwrap();
        assert!(!check());
        std::fs::remove_file(&custom).unwrap();
        std::fs::remove_dir(&root).unwrap();
    }

    #[test]
    fn missing_module_warning_is_local_only_and_never_enables_a_feature() {
        let caps = json!({"features":{},"featureList":[]});
        assert_eq!(add(caps.clone(), true, || false), caps);
        assert_eq!(add(caps.clone(), false, || panic!("no data")), caps);
        let mut warned = add(caps.clone(), true, || true);
        let warnings = warned.as_object_mut().unwrap().remove("warnings").unwrap();
        assert_eq!(warned, caps);
        assert_eq!(
            warnings,
            json!([{"code":"moduleNotBuilt","module":MODULE,"message":WARNING}])
        );
        assert_eq!(
            add(json!({"warnings":["existing"]}), true, || true)["warnings"][0],
            "existing"
        );
    }
}

#[cfg(feature = "external-subagents")]
pub(super) fn add_external_subagents(mut value: Value) -> Value {
    value["features"]["externalSubagentsV1"] = Value::Bool(true);
    if let Some(list) = value["featureList"].as_array_mut() {
        list.push(Value::String("external-subagents-v1".into()));
    }
    value
}

pub fn capabilities_resource() -> Value {
    let mut value = capabilities_with_jobs(super::human_jobs::cached_capabilities());
    value["fileTransfer"] = super::file_data::advertised_limits();
    if crate::asks::store::AskStore::open_default().is_ok_and(|store| store.short_id_lookup_ready()) {
        value["features"]["asksShortIdLookupV1"] = Value::Bool(true);
        if let Some(list) = value["featureList"].as_array_mut() {
            list.push(Value::String("asks-short-id-lookup-v1".into()));
        }
    }
    value
}

fn capabilities_with_jobs(jobs: super::human_jobs::JobCapabilities) -> Value {
    let mut value = capabilities_with_optional_dsh(jobs, crate::components::dsh_runtime::advertised());
    if crate::components::kimi_runtime::advertised() {
        add_kimi_runtime_feature(&mut value);
    }
    if crate::runtime::antigravity::component_status().0 == crate::profiles::runtime_variants::Status::Supported {
        if let Some(features) = value["features"].as_object_mut() { features.insert("antigravityRuntime".into(), true.into()); }
        if let Some(list) = value["featureList"].as_array_mut() { list.push("antigravity-runtime".into()); }
    }
    add_owner_ingress_features(
        &mut value,
        super::owner_ingress::running(),
        super::owner_ingress::all_available().then_some(super::owner_ingress::ALL_CAPABILITY),
    );
    let input_ledger = super::input_ledger::enabled();
    if input_ledger {
        value["features"]["incomingReviewV1"] = Value::Bool(true);
        if let Some(list) = value["featureList"].as_array_mut() {
            list.push(super::incoming_review::CAPABILITY.into());
        }
    }
    add_input_ledger_feature(&mut value, input_ledger);
    value
}

/// 054 §4.1 / 057: ledger, owner surfaces, then atomic owner carries,
/// are the last features, and only while the internal switch is on; off, the
/// answer is r273.1's byte for byte.
fn add_input_ledger_feature(value: &mut Value, enabled: bool) {
    if !enabled {
        return;
    }
    if let Some(features) = value.get_mut("features").and_then(Value::as_object_mut) {
        features.insert("mentionGrantsV1".into(), Value::Bool(true));
        features.insert("mentionGrantsRecipientFilterV1".into(), Value::Bool(true));
        features.insert("mentionGrantsBatchV1".into(), Value::Bool(true));
        features.insert("inputDisposalV1".into(),Value::Bool(true));
        features.insert("requestAdmissionOccurrencesV1".into(),Value::Bool(true));
        features.insert("inputLedgerV1".into(), Value::Bool(true));
        features.insert("ownerInputNextupV1".into(), Value::Bool(true));
        features.insert("ownerIdleBusyTimelineV1".into(), Value::Bool(true));
        features.insert("ownerCarriesV1".into(), Value::Bool(true));
        features.insert("interruptSendManyV1".into(), Value::Bool(true));
    }
    if let Some(list) = value.get_mut("featureList").and_then(Value::as_array_mut) {
        list.push(Value::String("mention-grants-v1".into()));
        list.push(Value::String("mention-grants-recipient-filter-v1".into()));
        list.push(Value::String("mention-grants-batch-v1".into()));
        list.push(Value::String("input-disposal-v1".into()));
        list.push(Value::String(super::input_ledger::CAPABILITY.into()));
        list.push(Value::String(super::input_ledger::OWNER_INPUT_NEXTUP_CAPABILITY.into()));
        list.push(Value::String(super::input_ledger_wake::CAPABILITY.into()));
        list.push(Value::String(super::input_ledger::OWNER_CARRIES_CAPABILITY.into()));
        list.push(Value::String(super::input_interrupt_send::MANY_FEATURE.into()));
        list.push(Value::String(super::input_ledger::OWNER_IDLE_BUSY_TIMELINE_CAPABILITY.into()));
    }
}

/// r266: the Kimi Code runtime is offered only after installation (like
/// `dsh-runtime`); Kimi Profiles exist either way (`kimi-runtime-profiles`).
fn add_kimi_runtime_feature(value: &mut Value) {
    if let Some(features) = value.get_mut("features").and_then(Value::as_object_mut) {
        features.insert("kimiRuntime".into(), Value::Bool(true));
    }
    if let Some(list) = value.get_mut("featureList").and_then(Value::as_array_mut) {
        list.push(Value::String("kimi-runtime".into()));
    }
}

// Keep discovery of the expanded submit path separate from the original
// text-only capability. Neither survives a stopped dispatcher.
fn add_owner_ingress_features(value: &mut Value, running: bool, all: Option<&str>) {
    if !running {
        return;
    }
    let mut advertise = |key: &str, name: &str| {
        value["features"][key] = Value::Bool(true);
        if let Some(list) = value["featureList"].as_array_mut() {
            list.push(name.into());
        }
    };
    advertise("ownerIngressV1", super::owner_ingress::CAPABILITY);
    if let Some(name) = all {
        advertise("ownerIngressAllV1", name);
    }
}

fn supports_condition_wakes(kinds: &[&str]) -> bool {
    ["command", "processExit", "file", "http"].iter().all(|kind| kinds.contains(kind))
}

#[derive(Default)]
struct RuntimeFeatures {
    jobs: super::human_jobs::JobCapabilities,
    dsh_installed: bool,
    pa_agent_ready: bool,
}

/// Client builds have no daemon. Keep all target and build features in the
/// same order as discovery, without claiming any verified local runtimes.
pub(super) fn schema_feature_list() -> Vec<&'static str> {
    management_features(RuntimeFeatures::default()).1
}

fn management_features(
    runtime: RuntimeFeatures,
) -> (serde_json::Map<String, Value>, Vec<&'static str>) {
    let RuntimeFeatures {
        jobs,
        dsh_installed,
        pa_agent_ready,
    } = runtime;
    let mut features = serde_json::Map::new();
    for (_, key) in MANAGEMENT_FEATURES {
        features.insert((*key).to_string(), Value::Bool(true));
    }
    let mut feature_list = MANAGEMENT_FEATURES.iter().map(|(name, _)| *name).collect::<Vec<_>>();
    // Per-kind discovery remains authoritative. Even on a complete host,
    // each handler must pass the current permission and resource checks.
    if supports_condition_wakes(crate::asks::continuation::runtime::WAKE_KINDS) {
        features.insert("delegationContinuationConditionsV1".into(), Value::Bool(true));
        feature_list.push("delegation-continuation-conditions-v1");
    }
    if !crate::browser_relay::files::host_supports(MANAGEMENT_FEATURES) {
        features.remove("browserTaskFilesV1");
        features.remove("browserTaskFilesTransferDeadlineV1");
        feature_list.retain(|name| !matches!(*name,
            crate::browser_relay::files::CAPABILITY | crate::browser_relay::files::TRANSFER_DEADLINE));
    }
    features.insert("personalAssistantsAgentV1".into(),Value::Bool(pa_agent_ready));
    if !pa_agent_ready {feature_list.retain(|name|*name!=crate::personal_assistants::runtime_policy::FEATURE);}
    let cross_host_scope = crate::personal_assistants::CROSS_HOST_SCOPE_AVAILABLE;
    features.insert(
        "personalAssistantsCrossHostScopeV1".into(),
        Value::Bool(cross_host_scope),
    );
    if cross_host_scope {
        feature_list.push(crate::personal_assistants::CROSS_HOST_SCOPE_FEATURE);
    }
    features.insert("personalAssistantsCommunicationsV1".into(), Value::Bool(true));
    feature_list.push(crate::personal_assistants::communications::FEATURE);
    feature_list.push(crate::personal_assistants::message_wake::FEATURE);
    // An optional runtime is offered only after installation. Its component
    // status separately explains a missing/broken Node without hiding repair.
    if dsh_installed {
        features.insert("dshRuntime".into(), Value::Bool(true));
        feature_list.push("dsh-runtime");
    }
    // profile-relay-runtimes (docs/development/profile-relay-runtimes.md):
    // every ACP runtime of this build sends requests to the profile's own
    // interface address, relays included. Until then profiles still carry
    // `providerInterfaces[].official` / `relayAccepted` and accept official
    // `interfaceBaseUrls`; relay addresses for such runtimes are refused.
    if crate::profiles::interface_urls::relay_runtimes_ready() {
        features.insert(crate::profiles::interface_urls::FEATURE_KEY.into(), Value::Bool(true));
        feature_list.push(crate::profiles::interface_urls::FEATURE);
    }
    if cfg!(target_os = "linux") && jobs.external {
        features.insert("jobExternal".into(), Value::Bool(true));
        feature_list.push("job-external");
    }
    // Verified mail only triggers scheduler verification: without the optional
    // `nci-qstat` build nothing can complete an NCI job, so the source is not advertised.
    if cfg!(all(target_os = "linux", feature = "nci-qstat")) && jobs.nci {
        features.insert("jobSourceNci".into(), Value::Bool(true));
        feature_list.push("job-source-nci");
    }
    #[cfg(all(target_os = "linux", feature = "nci-qstat"))]
    {
        features.insert("nciVerification".into(), Value::Bool(true));
        feature_list.push("nci-verification");
        // `POST /v2/nci-verification/key` (host-generated qstat key, never returned),
        // `GET /v2/nci-verification/helper`, `useGeneratedKey` in the config.
        features.insert("nciHostKeygen".into(), Value::Bool(true));
        feature_list.push("nci-host-keygen");
    }
    #[cfg(target_os = "linux")]
    {
        features.insert("inboundMail".into(), Value::Bool(true));
        feature_list.push("inbound-mail");
        // `GET /v2/inbound-mail` reports `address` / `nciMailTo*` and the config
        // accepts `address`; the effective address is what `prepare_remote` hands agents.
        features.insert("nciMailAddress".into(), Value::Bool(true));
        feature_list.push("nci-mail-address");
    }
    (features, feature_list)
}

fn capabilities_with_optional_dsh(
    jobs: super::human_jobs::JobCapabilities,
    dsh_installed: bool,
) -> Value {
    let (features, feature_list) = management_features(RuntimeFeatures {
        jobs,
        dsh_installed,
        pa_agent_ready: crate::personal_assistants::runtime_policy::verified_current_facade()
            .is_ok(),
    });
    json!({
        "contractVersion": 2,
        // Build identity (build_info.rs): {version (Cargo), release, commit,
        // builtAt, profile}. Replaces cutexVersion / gitSha (r224).
        "cutexBuild": crate::build_info::build_json(),
        "hostId": crate::platform::host::current_host_name(),
        // Random per cutex home; clients key a daemon by it (hostId is the
        // machine name and is shared by every cutex home on the machine).
        "instanceId": crate::management::instance::instance_id(),
        "instance": crate::config::instance::current_name()
            .map(|name| json!({ "name": name, "isolated": true })),
        "cutexMethodRegistryVersion": super::session::CUTEX_METHOD_REGISTRY_VERSION,
        "cutexMethods": super::session::CUTEX_METHOD_REGISTRY_METHODS,
        "features": features,
        "featureList": feature_list,
        "continuationWakeKinds": crate::asks::continuation::runtime::WAKE_KINDS,
        "continuationChildKinds": crate::asks::continuation::runtime::CHILD_KINDS,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_receipt_capabilities_require_a_live_dispatcher_and_ready_route() {
        for (running, ready) in [(false, false), (false, true), (true, false), (true, true)] {
            let mut value = json!({"features": {}, "featureList": []});
            let all = "owner-ingress-all-v1";
            add_owner_ingress_features(&mut value, running, ready.then_some(all));
            for (flag, name, available) in [
                ("ownerIngressV1", "owner-ingress-v1", running),
                ("ownerIngressAllV1", all, running && ready),
            ] {
                assert_eq!(value["features"].get(flag), available.then_some(&Value::Bool(true)));
                let count = value["featureList"].as_array().unwrap().iter().filter(|item| *item == name).count();
                assert_eq!(count, usize::from(available));
            }
        }
    }

    #[test]
    fn workflow_agent_proposal_advertises_approval_details() {
        let value = capabilities_with_optional_dsh(super::super::human_jobs::JobCapabilities::default(), false);
        assert_eq!(value["features"]["workflowAgentProposalV1"], true);
        assert!(value["featureList"].as_array().unwrap().iter().any(|feature| feature == "workflow-agent-proposal-v1"));
    }

    #[test]
    fn input_ledger_v1_is_last_and_only_while_the_switch_is_on() {
        let base = capabilities_with_optional_dsh(super::super::human_jobs::JobCapabilities::default(), true);
        let mut off = base.clone();
        add_kimi_runtime_feature(&mut off);
        let before = serde_json::to_string(&off).unwrap();
        add_input_ledger_feature(&mut off, false);
        assert_eq!(serde_json::to_string(&off).unwrap(), before, "off: byte for byte unchanged");
        let mut on = base;
        add_kimi_runtime_feature(&mut on);
        add_input_ledger_feature(&mut on, true);
        let list = on["featureList"].as_array().unwrap();
        assert_eq!(&list[list.len() - 6..], [json!("input-ledger-v1"), json!("owner-input-nextup-v1"), json!("input-skip-wait-v1"), json!("owner-carries-v1"), json!("interrupt-send-many-v1"), json!("owner-idle-busy-timeline-v1")]);
        assert_eq!(on["features"]["inputLedgerV1"], true);
        assert_eq!(on["features"]["ownerInputNextupV1"], true);
        assert_eq!(on["features"]["ownerCarriesV1"], true);
        assert_eq!(on["features"]["interruptSendManyV1"], true);
        assert_eq!(on["features"]["ownerIdleBusyTimelineV1"], true);
    }

    #[test]
    fn optional_dsh_is_advertised_only_after_installation() {
        for installed in [false, true, false] {
            let value = capabilities_with_optional_dsh(super::super::human_jobs::JobCapabilities::default(), installed);
            assert_eq!(value["featureList"].as_array().unwrap().iter().any(|feature| feature == "dsh-runtime"), installed);
            assert_eq!(value["features"].get("dshRuntime"), installed.then_some(&Value::Bool(true)));
            assert!(value["featureList"].as_array().unwrap().iter().any(|feature| feature == "components"));
            assert_eq!(value["features"]["liveTextDeltas"], true);
        }
    }

    #[test]
    fn runtime_create_permissions_v1_matches_manifest_and_host_capabilities() {
        let name = "runtime-create-permissions-v1";
        assert!(crate::components::index::capabilities().contains(name));
        for installed in [false, true] {
            let snapshot = capabilities_with_optional_dsh(Default::default(), installed);
            assert_eq!(snapshot["features"]["runtimeCreatePermissionsV1"], true);
            assert_eq!(
                snapshot["featureList"].as_array().unwrap().iter().filter(|flag| *flag == name).count(),
                1,
            );
        }
    }

    #[test]
    fn profile_relay_runtimes_follows_runtime_readiness() {
        use crate::profiles::interface_urls::{relay_runtimes_ready, FEATURE, FEATURE_KEY};
        for installed in [false, true] {
            let value = capabilities_with_optional_dsh(super::super::human_jobs::JobCapabilities::default(), installed);
            let listed = value["featureList"].as_array().unwrap().iter().any(|feature| feature == FEATURE);
            assert_eq!(listed, relay_runtimes_ready());
            assert_eq!(value["features"].get(FEATURE_KEY), relay_runtimes_ready().then_some(&Value::Bool(true)));
        }
        // This build: DSH (DEEPSEEK_BASE_URL) and Kimi Code (its provider's
        // base_url) read the profile's address, relays included.
        assert!(relay_runtimes_ready());
        let value = capabilities_with_optional_dsh(super::super::human_jobs::JobCapabilities::default(), false);
        assert!(value["featureList"].as_array().unwrap().iter().any(|feature| feature == FEATURE));
        assert_eq!(value["features"][FEATURE_KEY], true);
    }

    #[test]
    fn personal_assistants_cross_host_scope_feature_is_advertised() {
        let name = "personal-assistants-cross-host-scope-v1";
        assert_eq!(crate::personal_assistants::CROSS_HOST_SCOPE_FEATURE, name);
        let capabilities = capabilities_with_optional_dsh(Default::default(), false);
        assert!(capabilities["featureList"]
            .as_array()
            .unwrap()
            .iter()
            .any(|flag| flag == name));
        assert_eq!(
            capabilities["features"]["personalAssistantsCrossHostScopeV1"],
            true
        );
        assert_eq!(
            crate::personal_assistants::capabilities()["crossHostProjectScope"],
            true
        );
    }

    #[test]
    fn browser_files_capabilities_leave_owner_composer_attachment_gate_off() {
        let advertised = capabilities_resource();
        let names = advertised["featureList"].as_array().unwrap();
        let browser = names.iter().any(|name| name == "browser-task-files-v1");
        let binary = names.iter().any(|name| name == "file-transfer-binary-v1");
        // The old desktop and mobile composer both use this host feature to
        // enable ordinary owner attachments. Browser imports have their own gate.
        let owner_composer = names.iter().any(|name| name == "session-file-attachments-v1") && binary;
        assert!(browser && binary);
        assert!(!owner_composer);
        assert_eq!(advertised["features"]["browserTaskFilesV1"], true);
        assert_eq!(advertised["features"]["browserTaskFilesTransferDeadlineV1"], true);
        assert!(names.iter().any(|name| name == crate::browser_relay::files::TRANSFER_DEADLINE));
        assert!(advertised["features"].get("sessionFileAttachmentsV1").is_none());
    }

    #[test]
    fn capabilities_advertise_registry_and_features() {
        let memory = capabilities_resource();
        assert_eq!(memory["features"]["browserEditActionsV1"], true);
        assert!(memory["featureList"].as_array().unwrap().iter().any(|v| v == "browser-edit-actions-v1"));
        assert_eq!(memory["features"]["browserActionNavigationV1"], true);
        assert!(memory["featureList"].as_array().unwrap().iter().any(|v| v == "browser-action-navigation-v1"));
        assert_eq!(memory["features"]["memoryCreatedVersionV1"], true);
        assert!(memory["featureList"].as_array().unwrap().iter().any(|v| v=="memory-created-version-v1"));
        // r290 P6
        let board=capabilities_resource();
        for (name,key) in [("project-board-summary-v1","projectBoardSummaryV1"),("delegation-steps-v1","delegationStepsV1"),("delegation-quiet-v1","delegationQuietV1"),("project-director-progress-v1","projectDirectorProgressV1")] {
            assert_eq!(board["features"][key],true);assert!(board["featureList"].as_array().unwrap().iter().any(|v|v==name));
        }

        let dispositions=capabilities_resource();
        for feature in ["owner-ask-disposition-v1","owner-notify-direct-v1","agent-bus-owner-end-followup-v1"] {
            assert!(dispositions["featureList"].as_array().unwrap().iter().any(|item|item==feature));
        }

        let value = capabilities_resource();
        assert_eq!(value["contractVersion"], 2);
        assert_eq!(value["continuationWakeKinds"], json!(["after", "children", "command", "processExit", "file", "http"]));
        for missing in ["command", "processExit", "file", "http"] {
            let partial = crate::asks::continuation::runtime::WAKE_KINDS.iter().copied()
                .filter(|kind| *kind != missing).collect::<Vec<_>>();
            assert!(!supports_condition_wakes(&partial));
        }
        assert_eq!(value["continuationChildKinds"], json!(["delegation"]));
        for (flag, key) in [
            ("delegation-routing-v1", "delegationRoutingV1"),
            ("delegation-tree-stop-v1", "delegationTreeStopV1"),
            ("project-run-control-v1", "projectRunControlV1"),
            ("delegation-continuation-v1", "delegationContinuationV1"),
            ("delegation-continuation-conditions-v1", "delegationContinuationConditionsV1"),
            ("delegation-continuation-approval-v1", "delegationContinuationApprovalV1"),
            ("delegation-continuation-stall-v1", "delegationContinuationStallV1"),
            ("agent-activity-v1", "agentActivityV1"),
            ("agent-bus-message-settlement-v1", "agentBusMessageSettlementV1"),
            (
                crate::management::v2::agent_bus_settlement_model::STALE_ACK_FEATURE,
                "agentBusStaleAckSettlementV1",
            ),
            (
                super::super::question_answers::FEATURE,
                "userInputOptionsV1",
            ),
        ] {
            assert_eq!(value["features"][key], true);
            assert!(value["featureList"].as_array().unwrap().iter().any(|item| item == flag));
        }
        assert_eq!(value["features"]["approvalRuleExactNarrow"], true);
        assert!(value["featureList"].as_array().unwrap().iter().any(|flag| flag == "approval-rule-exact-narrow"));
        assert_eq!(value["cutexBuild"], crate::build_info::build_json());
        assert_eq!(value["cutexBuild"]["version"], env!("CARGO_PKG_VERSION"));
        assert!(value.get("cutexVersion").is_none() && value.get("gitSha").is_none());
        assert!(value["cutexMethods"]
            .as_array()
            .unwrap()
            .iter()
            .any(|method| method == "cutex/session/metadata/update"));
        for method in ["cutex/session/delete", "cutex/session/fork"] {
            assert!(value["cutexMethods"].as_array().unwrap().iter().any(|m| m == method));
        }
        for key in [
            "sessionConversationActivity",
            "proxyModes",
            "profileProxy",
            "includeHidden",
            "sessionMetadata",
            "agentAvatarColor",
            "sessionAvatarPictures",
            "personIdentity",
            "usersSelfProfile",
            "projectWorkspaceRoot",
            "humanCreateAgent",
            "humanAgentClaude",
            "humanAgentScratchCwd",
            "claudeToolDefaults",
            "imExposureRetired",
            "profileQuota",
            "quotaDisplayLabel",
            "profileAutoPick",
            "profilesApi",
            "settingsApi",
            "promptCacheKey",
            "userInstructions",
            "profileSwitch",
            "sessionHistoryRevert",
            "sessionFilesRevert",
            "profileModels",
            "profileModelVisibility",
            "projectMemory",
            "projectMemoryIndexV2",
            "usageLedger",
            "workspaceFs",
            "workspaceGit",
            "terminal",
            "codexConfig",
            "codexPlugins",
            "codexConfigOverlay",
            "scopedMcp",
            "subagentThreads",
            "offlineHistory",
            "historyPages",
            "offlineSubmit",
            "profileLogin",
            "services",
            "servicesV2",
            "servicesProxy",
            "servicesLifetime",
            "servicesPersistentApproval",
            "sessionDelete",
            "sessionDeleteEmptyOnArchive",
            "deleteKeepsRecoveryCopy",
            "sessionFork",
            "notes",
            "sideChat",
            "profileCreate",
            "profileDuplicate",
            "profileDelete",
            "profileRename",
            "profileSwitchFamily",
            "claudeAccountSwitch",
            "agentBusPerAgentAuth",
            "agentProjectBoundary",
            "agentExternalGrants",
            "agentToolRoles",
            "ownerApprovals",
            "ownerNotifyApprovalPagesV1",
            "approvalsLive",
            "approvalDecisionNotice",
            "profileNativeSubagents",
            "profileAgentApproval",
            "profileAgentTurnQuestions",
            "profileReasoningSummary",
            "profileUpdatePlan",
            "profileWebSearch",
            "profileToolSchemaCompat",
            "profileImageHistoryTrim",
            "projectEvents",
            "profilePresetsV2",
            "profileKeyCheckV2",
            "nativeR53",
            "profileSearchTool",
            "sessionLatestPlan",
            "claudeBackgroundTasks",
            "quickChatDefaultProfile",
            "claudeRuntimeFeatures",
            "managementClientTokens",
            "sessionAttachments",
            "fsDirBrowse",
            "agentAsks",
            "askGate",
            "askArtifacts",
            "bootstrapTokenUsage",
            "agentMessagesV2",
            "delegationViews",
            "runtimePackageUpgrade",
            "ownerMessages",
            "ownerNotifyDelete",
            "agentBusStuckMessages",
            "queueIdleStart",
            "queueReorder",
            "admissionOrder",
            "asksUpdatedBeforeCursorV1",
            "agentBusMessageContentV1",
            "admissionHiddenReceiptsV1",
            "inputOverflowDocuments",
            "recordArchive",
            "sessionStoreRetention",
            "notificationLevels",
            "profileProviderCategoryV2",
            "usagePriceCatalog",
            "usageCurrency",
            "usageExternalSources",
            "usageModelMap",
            "profileRenameLive",
            "runtimesView",
            "agentHarness",
            "projectOptionalDirector",
            "taskServiceRemoved",
            "claudeAccounts",
            "wakeBusyWait",
            "profilePlanLabel",
            "profilePlanLabelOverride",
            "artifacts",
            "artifactLibrary",
            "artifactAudience",
            "artifactArchive",
            "artifactShow",
            "claudeQuotaStaleCredentials",
            "quotaAttribution",
            "peers",
            "crossHostAsks",
            "crossHostTell",
            "crossHostTellWake",
            "peersV2",
            "browserRelayV1",
            "browserToolSurfaceV1",
            "browserOpenStagesV1",
            "browserErrorDetailV1",
            "browserActionEvidenceV1",
            "browserContentReadV1",
            "browserPageLinksV1",
            "browserScriptV1",
            "skillsArchive",
            "projectCreateWorkspaceRoot",
            "profileDeleteDetachArchived",
            "profileDeleteArchiveBatch",
            "profileDeleteIdFence",
            "sessionFastMode",
            "freshAgentAutoPermissions",
            "notificationPresetsNoLegacy",
            "profilePlanLabelClaude",
            "clientTokenRename",
            "userOwnToken",
            "userOwnDevices",
            "usageSourceZcode",
            "windowsSandboxReadiness",
            "peerOwnerProfile",
            "sessionSandboxExtras",
            "profileAvatar",
            "profileAvatarStyle",
            "profileAvatarStyleTheme32",
            "profileAvatarStyleImportIfUnset",
            "sessionAvatarMode",
            "sessionCreatedBy",
            "guidesPreferences",
            "profileImportCcSwitch",
            "hostOwnerPerson",
            "ownerDeviceNotice",
            "ownerLocalOnly",
            "deviceScope",
            "chatScopeSessionApprovals",
            "clientRemoteClose",
            "userHome",
            "userHomePagePins",
            "serviceTiles",
            "turnErrorSurface",
        ] {
            assert_eq!(value["features"][key], true, "{key}");
        }
        for removed in ["sessionTasks", "taskDetail"] {
            assert!(value["features"].get(removed).is_none(), "{removed}");
        }
        let list = value["featureList"].as_array().unwrap();
        assert!(list.iter().any(|name| name == "task-service-removed"));
        assert!(list.iter().any(|name| name == "wake-busy-wait"));
        for name in ["notes", "side-chat", "queue-reorder", "admission-order", "stop-holds-ridealongs", "admission-owner-yield", "admission-ridealong-detail", "turn-error-surface"] {
            assert!(list.iter().any(|listed| listed == name), "{name}");
        }
        assert!(list.iter().any(|name| name == "artifacts"));
        assert!(list.iter().any(|name| name == crate::artifacts::show::CAPABILITY));
        assert!(list.iter().any(|name| name == "browser-relay-v1"));
        assert!(list.iter().any(|name| name == "browser-idempotency-clear"));
        assert!(list.iter().any(|name| name == crate::browser_relay::model::CLICK_DIALOG_V1));
        assert!(!list.iter().any(|name| name == "session-tasks" || name == "task-detail"));
    }

    #[test]
    fn nci_verification_requires_the_optional_build_feature() {
        let value = capabilities_with_jobs(crate::management::v2::human_jobs::JobCapabilities::default());
        let enabled = cfg!(all(target_os = "linux", feature = "nci-qstat"));
        assert_eq!(value["features"]["nciVerification"].as_bool().unwrap_or(false), enabled);
        assert_eq!(value["featureList"].as_array().unwrap().iter().any(|v|v == "nci-verification"), enabled);
        assert_eq!(value["featureList"].as_array().unwrap().iter().any(|v|v == "nci-host-keygen"), enabled);
    }

    #[test]
    fn inbound_mail_is_discoverable_without_configuration() {
        let value = capabilities_with_jobs(crate::management::v2::human_jobs::JobCapabilities::default());
        assert_eq!(value["features"]["inboundMail"].as_bool().unwrap_or(false), cfg!(target_os = "linux"));
        assert_eq!(value["featureList"].as_array().unwrap().iter().any(|v| v == "inbound-mail"), cfg!(target_os = "linux"));
    }

    #[test]
    fn external_source_capability_requires_an_enabled_linux_runner() {
        for external in [false, true] {
            for nci in [false, true] {
                let value = capabilities_with_jobs(crate::management::v2::human_jobs::JobCapabilities { external, nci, notify_file: false });
                let features = value["featureList"].as_array().unwrap();
                assert_eq!(features.iter().any(|v| v == "job-external"), external && cfg!(target_os = "linux"));
                assert_eq!(value["features"]["jobExternal"].as_bool().unwrap_or(false), external && cfg!(target_os = "linux"));
                // Mail cannot complete NCI jobs without the optional verifier build.
                let nci_source = nci && cfg!(all(target_os = "linux", feature = "nci-qstat"));
                assert_eq!(features.iter().any(|v| v == "job-source-nci"), nci_source);
                assert_eq!(value["features"]["jobSourceNci"].as_bool().unwrap_or(false), nci_source);
            }
        }
    }

    #[test]
    fn job_service_feature_is_advertised_only_where_a_runner_exists() {
        let value = capabilities_resource();
        let listed = value["featureList"]
            .as_array()
            .unwrap()
            .iter()
            .any(|name| name == "job-service");
        assert_eq!(listed, cfg!(target_os = "linux"));
        assert_eq!(
            value["features"]["jobService"].as_bool().unwrap_or(false),
            cfg!(target_os = "linux")
        );
    }
}
