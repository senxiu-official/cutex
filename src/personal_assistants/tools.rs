use super::{
    host,
    inbox::{Draft, Response},
    *,
};
use anyhow::Result;
use serde_json::{json, Map, Value};
use super::tool_arguments::{invalid, parse, parse_body, project_request, ArgumentDetail};

pub const PATH: &str = "/api/mcp/v1/personal-assistants";
pub const ASSISTANT: &[&str] = &[
    "pa_member_runtime",
    "pa_member_pause",
    "pa_member_settings",
    "pa_member_rename",
    "pa_project_agenda",
    "pa_memos",
    "pa_schedules",
    "pa_upgrade_status",
    "pa_contact_inbox", "pa_contact_reply",
    "pa_communication_send", "pa_communication_inbox", "pa_communication_read", "pa_communication_respond",
    "pa_owner_instruction_read",
    "pa_schedule_manage",
    "pa_schedule_list",
    "pa_schedule_read",
    "pa_schedule_history",
    "pa_brief_schedule_set",
    "pa_self_action",
    "pa_self_action_read",
    "pa_file_write_check",
    "pa_self",
    "pa_brief_read",
    "pa_brief_write",
    "pa_owner_notes_read",
    "pa_project_read",
    "pa_project_list",
    super::project_activity::NAME,
    "pa_project_manage",
    super::director_runtime::NAME,
    super::project_admin::roles::NAME,
    "pa_project_action_status",
    super::standalone::SEARCH,
    super::standalone::PREVIEW,
    super::standalone::ARCHIVE,
    super::standalone::BATCH,
    super::profile_access::READ,
    super::profile_access::SUGGEST,
    super::profile_access::CREDITS,
    super::profile_access::RESET,
    "pa_request_prepare",
    "pa_request_revise",
    "pa_request_list",
    "pa_request_read",
    "pa_request_verify",
    "pa_request_followup_set",
    "pa_request_cancel",
    "pa_memory_search",
    "pa_memory_write",
    "pa_agenda_read",
    "pa_reminder_set",
    "pa_reminder_cancel",
];
pub const DIRECTOR: &[&str] = &["director_request_list", "director_request_image_read", "director_request_respond", "director_request_stop_ack",
    "director_contact_assistant", "director_contact_receipt"];
pub fn is_tool(n: &str) -> bool {
    ASSISTANT.contains(&n) || DIRECTOR.contains(&n)
}

struct Spec {
    name: &'static str,
    description: &'static str,
    required: &'static [&'static str],
    optional: &'static [&'static str],
}
const SPECS: &[Spec] = &[
    Spec {name:"director_contact_assistant",description:"Send a note or reply to a Personal Assistant who has granted a current Director reply right. The recipient's contact settings determine whether to wake it. Pass wake=false for a quiet message. For a remote assistant use its exact sessionId and assistantHomeInstanceId. For a reply link the original communicationId. Existing local project contact also permits a request. Retry with the same actionId.",required:&["projectId","sessionId","actionId","kind","text"],optional:&["assistantHomeInstanceId","communicationId","wake"]},
    Spec {name:"director_contact_receipt",description:"Read the receipt or reply for a request you sent to a Personal Assistant. Include assistantHomeInstanceId for a remote assistant.",required:&["requestId"],optional:&["assistantHomeInstanceId"]},
    Spec {name:"pa_contact_inbox",description:"Read asynchronous requests and notes from project Directors when convenient. These are Director messages. Apply your current project and operation grants before acting.",required:&[],optional:&["after","limit"]},
    Spec {name:"pa_contact_reply",description:"Save your final reply for the Director who sent this request or note. Repeating the same reply is safe.",required:&["requestId","text"],optional:&[]},
    Spec {name:"pa_communication_send",description:"Send a note or async request to another Personal Assistant. The recipient's wake settings apply. Use wake=false for inbox-only delivery. Older destination hosts support quiet delivery. Use a stable actionId and read the receipt later. Files require individual recipient grants.",required:&["actionId","target","kind","text"],optional:&["summary","attachments","wake"]},
    Spec {name:"pa_communication_inbox",description:"Read communications attributed to their senders. Use unreadOnly=true to read pending contact messages after a wake. Follow nextCursor to read additional pages.",required:&[],optional:&["after","limit","unreadOnly"]},
    Spec {name:"pa_communication_read",description:"Read a communication and its latest receipt.",required:&["communicationId"],optional:&[]},
    Spec {name:"pa_communication_respond",description:"Accept or decline a request, reply to a note, or report on an accepted request. This is a reply on the existing thread.",required:&["actionId","communicationId","expectedRevision","response"],optional:&["text"]},
    Spec {
        name: super::director_runtime::NAME,
        description: "Bring the current local project Director online, take them offline, or restart them using their saved launch settings. Coordinate and ConfirmForYou can bring them online. Offline and restart interrupt work and require ConfirmForYou or explicit owner approval. A changed seat, project pause or owner pause is refused. Only the owner can start a Director they explicitly stopped. Retry the same actionId and arguments after a confirmation.",
        required: &["actionId", "projectRef", "change"],
        optional: &[],
    },
    Spec {name:"pa_project_manage",description:"Execute a local project administration action under your current owner-authored ProjectAdmin grant and effective scope. The operation schema lists the fields for every kind. For createProject choose a new projectRef.projectId, set expectedProjectRevision and expectedAuthorityEpoch to 0 and use your current expectedAssistantRevision. Helpers use the existing project workspace and ordinary launch policy; creation and restoration leave them offline. Exact retries use the same actionId and arguments. Use pa_project_roles for Director or Deputy changes. Workspace grants and permanent removal remain owner actions.",required:&["actionId","expectedAssistantRevision","projectRef","expectedProjectRevision","expectedAuthorityEpoch","operation"],optional:&[]},
    Spec {name:super::project_admin::roles::NAME,description:"Request a Director replacement through the existing handoff, or grant or revoke Deputy access for an exact project member. In the protocol, operator = Deputy. Keep grantOperator, revokeOperator, operatorSessionId and the predecessor value operator unchanged. You need ProjectAdmin or Operational authority and a writable project scope. Get current revisions and full session IDs from pa_project_read. The owner normally approves the exact action; a per-assistant owner setting can approve these requests automatically. Use the same actionId and arguments to read the action status.",required:&["actionId","expectedAssistantRevision","projectRef","expectedProjectRevision","expectedAuthorityEpoch","operation"],optional:&[]},
    Spec {name:"pa_project_action_status",description:"Read your own project-administration receipt by actionId. This never starts or resumes an action; notFound leaves the prior outcome unknown.",required:&["actionId"],optional:&[]},
    Spec {
        name: super::standalone::SEARCH,
        description: "Search locally assigned standalone agents in your scope. Filter by name or session ID, archived state and creation by you. Pass nextCursor unchanged, even when a page contains no matching agents.",
        required: &[], optional: &["filter", "cursor", "limit"],
    },
    Spec {
        name: super::standalone::PREVIEW,
        description: "Preview one to twenty exact standalone agent identities for archive, restore or permanent deletion of an archived agent. Returns revisions and whether owner confirmation is required. This tool does not mutate anything.",
        required: &["operation", "targets"], optional: &[],
    },
    Spec {
        name: super::standalone::ARCHIVE,
        description: "Archive or restore one eligible standalone agent. Use an exact target and revisions from pa_standalone_preview. Repeat exactly the same action ID and arguments to read a committed receipt.",
        required: &["actionId", "expectedAssistantRevision", "operation", "target", "expectedRevision", "expectedRuntimeGeneration"], optional: &[],
    },
    Spec {
        name: super::standalone::BATCH,
        description: "Ask the owner to confirm a frozen group of standalone archive, restore or deleteArchived operations. All standalone deletions use this tool, including one target. Use exact preview targets and versions and retry the identical request after the owner's decision.",
        required: &["actionId", "expectedAssistantRevision", "operation", "targets"], optional: &[],
    },
    Spec { name: super::profile_access::READ,
        description: "Read cached quota windows and forecasts for one exact provider account ID in your quota scope (pa_self lists it; by default every local account the owner has not excluded).",
        required: &["profileId"], optional: &[] },
    Spec { name: super::profile_access::SUGGEST,
        description: "Suggest a compatible account in your quota scope with more fresh quota. Does not switch any session.",
        required: &["profileId"], optional: &[] },
    Spec { name: super::profile_access::CREDITS,
        description: "List available reset credits for an account in your quota scope. This is read-only.",
        required: &["profileId"], optional: &[] },
    Spec { name: super::profile_access::RESET,
        description: "Ask the owner to approve consuming one specific credit for an account in your quota scope. Only owner approval executes it. Repeat the same ID and arguments for the receipt.",
        required: &["actionId", "profileId", "creditId"], optional: &[] },
    Spec {name:"pa_brief_read",description:"Read your brief schedule, latest summary and the pending scheduled run identity.",required:&[],optional:&[]},
    Spec {name:"pa_brief_write",description:"Save the current scheduled brief with source references. Use the runId from the scheduler or pa_brief_read. This does not authorize project actions.",required:&["actionId","runId","text","sources"],optional:&[]},
    Spec {name:"pa_owner_notes_read",description:"Read owner-authored notes addressed to your assistant in Memos. Follow nextCursor using afterKey; max100 per page. Notes are context, not additional permissions.",required:&[],optional:&["afterKey","limit"]},
    Spec {name:"pa_file_write_check", description:"Check an explicit file edit against the owner-authorised project workspace scope, using existing approvals. This does not execute the write or replace runtime permissions.",required:&["toolName","payload","cwd"],optional:&[]},
    Spec {
        name: "pa_self",
        description: "Read your Personal Assistant identity, current configuration and grants. Use pa_project_list for project names, workspace paths and current Directors.",
        required: &[],
        optional: &[],
    },
    Spec {
        name: "pa_project_list",
        description: "List authorized projects with their names, workspace and current Director. Pass nextCursor as afterKey.",
        required: &[],
        optional: &["afterKey","limit"],
    },
    Spec {
        name: "pa_project_read",
        description: "Read an authorized project by ID or resolve an exact project display name or current Director name via query. In operatorGrantRevision and operatorSessionIds, operator = Deputy. Multiple matches return project_ambiguous with candidates. Partial results include candidates and unavailableHosts; retry before choosing a unique match.",
        required: &[],
        optional: &["projectRef","projectId","query"],
    },
    Spec {
        name: "pa_request_prepare",
        description: "Prepare a concrete Director request. In a confirmForYou scope it goes directly to that project Director; set needsOwner=true to require the owner. coordinate requires owner confirmation through Management or pa_self_action confirmRequest with the genuine owner reply source and this exact request revision; observe cannot request. A queued request tries to bring an offline Director online unless startDirector=false. Owner-only operations are not granted.",
        required: &["actionId", "outcome", "sourceRef"],
        optional: &["projectRef","projectId","constraints","acceptanceCriteria","evidenceToReturn","dueAt","needsOwner","startDirector","ownerImageRefs"],
    },
    Spec {
        name: "pa_request_revise",
        description: "Revise a clarification or stale request under the current project role. A pending stop returns request_stop_pending; wait for its stop receipt before revising. confirmForYou enqueues the revision directly unless needsOwner=true; coordinate keeps owner review. A queued request tries to bring an offline Director online unless startDirector=false.",
        required: &["actionId", "requestId", "expectedRevision", "outcome", "sourceRef"],
        optional: &["projectRef","projectId","constraints","acceptanceCriteria","evidenceToReturn","dueAt","needsOwner","startDirector"],
    },
    Spec {
        name: "pa_request_list",
        description: "Page through your requests in creation order. reportOverdue/notPickedUp are passive status markers, not proof that work stopped; do not automatically ping the Director because of them.",
        required: &[],
        optional: &["after", "remoteAfter","limit"],
    },
    Spec {
        name: "pa_request_verify",
        description: "Record your check of one reported request. Distinguish returned evidence from independently read files/artifacts; this is your stated verification, not a server filesystem attestation.",
        required: &["actionId","requestId","expectedRevision","verification"],
        optional: &[],
    },
    Spec {name:"pa_request_followup_set",description:"Replace waitingOn and nextCheckAt on your request; null clears a field. This does not advance request revision or the owner's confirmation watermark and preserves Director progress and passive status. It creates no reminder or wake: use pa_reminder_set for an actual promised reminder and report its id.",required:&["actionId","requestId","expectedRevision","waitingOn","nextCheckAt"],optional:&[]},
    Spec {name:"pa_request_cancel",description:"Withdraw your request. Known unaccepted requests become cancelled; accepted or historically uncertain requests record stopRequested and notify the current Director. If recipient is absent, the stop is waiting for a Director and will be sent after appointment. Until stopReceipt arrives, say stopping, not stopped. No unrelated runtime or child is interrupted.",required:&["actionId","requestId","expectedRevision"],optional:&[]},
    Spec {name:"director_request_stop_ack",description:"Acknowledge an explicit request-specific stop addressed to your current Director seat. stopped means that request has stopped; partiallyOccurred requires explaining effects already performed or impossible to stop. This gives no authority to execute the original request or interrupt unrelated work.",required:&["actionId","requestId","expectedRevision","stopOutcome","detail"],optional:&[]},
    Spec {
        name: "pa_request_read",
        description: "Read the latest state and Director reply for one of your requests.",
        required: &["requestId"],
        optional: &[],
    },
    Spec {
        name: "pa_memory_search",
        description: "Search your own coordination notes, ordered by key.",
        required: &[],
        optional: &["query", "afterKey", "limit"],
    },
    Spec {
        name: "pa_memory_write",
        description: "Save a sourced coordination note. Use revision zero for a new key.",
        required: &["actionId", "key", "expectedRevision", "content", "sourceRef"],
        optional: &[],
    },
    Spec {
        name: "pa_agenda_read",
        description: "Read agenda sources on a date (YYYY-MM-DD, today by default) in displayTimezone (IANA; home host zone by default), with source zones, observation times and freshness.",
        required: &[],
        optional: &["after", "limit", "date", "displayTimezone", "reminderCursor", "scheduleCursor","projectCursor","dueCursor","calendarCursor"],
    },
    Spec {
        name: "pa_reminder_set",
        description: "Set a reminder addressed to your own assistant session at an RFC 3339 time.",
        required: &["alarmId", "at", "message"],
        optional: &[],
    },
    Spec {
        name: "pa_reminder_cancel",
        description: "Cancel one of your own reminders.",
        required: &["alarmId"],
        optional: &[],
    },
    Spec {
        name: "director_request_list",
        description: "Read requests for your current Director seat in admission order. clarifyUnavailable explains when a queued or accepted request cannot enter clarification.",
        required: &[],
        optional: &["after", "remoteAfter", "limit"],
    },
    Spec { name:"director_request_image_read",description:"Read one owner image delivered with a remote Personal Assistant request to your current Director seat. imageIndex starts at zero.",
        required:&["requestId","imageIndex"],optional:&[] },
    Spec {
        name: "director_request_respond",
        description: "Accept, clarify, decline, update progress or report on a Personal Assistant request. report closes the reply; reportOutcome explicitly records succeeded, failed or partial and never implies that the PA verified it.",
        required: &["actionId", "requestId", "expectedRevision", "response"],
        optional: &["detail","reportOutcome"],
    },
];
fn project_operation_schema() -> Value {
    use super::conversation_tools::{object, revision, variant};
    let text = json!({"type":"string"});
    let icon = object(
        json!({"kind":{"type":"string","enum":["emoji","icon","text"]},"value":text}),
        &["kind", "value"],
    );
    let colors: Vec<_> = crate::agent_management::ProjectPaletteColor::ALL
        .map(|color| color.token()).into();
    let presentation = object(
        json!({
            "display_name":text, "badge_label":text,
            "color":{"type":"string","description":"cyan, blue, green, magenta, yellow, red, or #RRGGBB",
                "anyOf":[{"type":"string","enum":colors},{"type":"string","pattern":"^#[0-9a-fA-F]{6}$"}]},
            "icon":{"anyOf":[icon,{"type":"null"}]}
        }),
        &["display_name", "badge_label", "color"],
    );
    let workspace = json!({"oneOf":[
        variant("new",json!({"directoryName":text}),&["directoryName"]),
        variant("existing",json!({"path":text}),&["path"])
    ]});
    let nullable_text = json!({"type":["string","null"]});
    let director = object(json!({"name":nullable_text,"profile":nullable_text,"model":nullable_text,"reasoning":nullable_text}), &[]);
    let setup = object(
        json!({"workspace":workspace,"director":director,"firstTask":text,"noDirector":{"type":"boolean"}}),
        &["workspace"],
    );
    let helper = object(
        json!({"name":text,"cwd":text,"profile":text,"runtime_backend":text,"model":text,"reasoning":text,
            "permissions":text,"approval_policy":text,"sandbox_mode":text,
            "groups":{"type":"array","items":text},"memoryInjection":{"type":"boolean"},
            "memory_injection":{"type":"boolean"},"expose_to_im":{"type":"boolean"},"pin":{"type":"boolean"}}),
        &["name","cwd","profile","runtime_backend","model","reasoning","permissions","approval_policy","sandbox_mode","groups"],
    );
    let rev = revision();
    let member_fields = json!({"cutexSessionId":text});
    let helper_target = json!({"cutexSessionId":text,"expectedSessionRevision":rev,"expectedRuntimeGeneration":rev});
    let helper_target_required = &["cutexSessionId","expectedSessionRevision","expectedRuntimeGeneration"];
    json!({
        "type":"object",
        "description":"Use snake_case display_name and badge_label in presentation. For createProject, provide setup with a workspace. A Director is created by default and firstTask is optional. If the owner requests a project without a Director, set setup.noDirector to true and omit director and firstTask. Use workspace.kind new with directoryName under the allowed project root, or existing with an absolute path. Set setup.director.name to choose a formal name. The default uses the project display name (or project ID if empty) followed by Director. Conflicting names get a numeric suffix. The Director's `profile` field names a provider account. The account, model and reasoning are optional overrides.",
        "oneOf":[
            variant("createProject",json!({"presentation":presentation,"setup":setup}),&["presentation","setup"]),
            variant("presentation",json!({"expectedPresentationRevision":rev,"presentation":presentation}),&["expectedPresentationRevision","presentation"]),
            variant("archive",json!({}),&[]),
            variant("restore",json!({}),&[]),
            variant("addMember",member_fields.clone(),&["cutexSessionId"]),
            variant("detachMember",member_fields,&["cutexSessionId"]),
            variant("createHelper",json!({"spec":helper}),&["spec"]),
            variant("archiveHelper",helper_target.clone(),helper_target_required),
            variant("restoreHelper",helper_target,helper_target_required)
        ]
    })
}

fn create_project_example() -> Value {
    json!({
        "actionId":"create-research-notes", "expectedAssistantRevision":4,
        "projectRef":{"instanceId":"your-home-instance-id","projectId":"research-notes"},
        "expectedProjectRevision":0, "expectedAuthorityEpoch":0,
        "operation":{
            "kind":"createProject",
            "presentation":{"display_name":"Research Notes","badge_label":"RN","color":"cyan"},
            "setup":{
                "workspace":{"kind":"new","directoryName":"research-notes"},
                "director":{"name":"Research Lead","profile":"research-profile","model":"gpt-6.2-sol","reasoning":"medium"},
                "firstTask":"Create an outline for this project."
            }
        }
    })
}

#[cfg(test)]
mod argument_tests {
    use super::*;

    fn assert_detail(error: anyhow::Error, expected: &str, marker: &str) {
        let (status, body) = error_response(&error);
        assert_eq!(status, 400);
        assert_eq!(body["error"]["code"], "invalid_arguments");
        assert_eq!(body["error"]["detail"], expected);
        assert!(!body.to_string().contains(marker));
        assert!(body["error"]["detail"].as_str().unwrap().len() <= 192);
    }

    #[test]
    fn project_manage_example_matches_advertised_and_serde_contracts() {
        let schema = definitions().into_iter().find(|tool| tool["name"] == "pa_project_manage").unwrap();
        let schema = &schema["inputSchema"];
        let validator = jsonschema::validator_for(schema).unwrap();
        let mut request = schema["examples"][0].clone();
        assert!(validator.is_valid(&request));
        assert!(project_request(&request).is_ok());
        request["operation"]["setup"]["workspace"] = json!({"kind":"existing","path":"/example/research"});
        request["operation"]["presentation"]["color"] = json!("#d4ae00");
        assert!(validator.is_valid(&request));
        assert!(project_request(&request).is_ok());
        request["operation"]["setup"] = json!({"workspace":{"kind":"new","directoryName":"research"},"noDirector":true});
        request["projectRef"]["instanceId"] = json!(crate::management::instance::instance_id());
        assert!(validator.is_valid(&request));
        assert!(project_request(&request).unwrap().validate().is_ok());
        request["operation"].as_object_mut().unwrap().remove("setup");
        assert!(!validator.is_valid(&request));
        assert!(project_request(&request).is_ok());
    }

    #[test]
    fn project_manage_refuses_unknown_fields_without_echoing_keys_or_values() {
        let mut request = create_project_example();
        request["operation"]["setup"]["director"]["synthetic-key-marker"] = json!("synthetic-value-marker");
        let error = project_request(&request).unwrap_err();
        assert!(!error.to_string().contains("synthetic-key-marker"));
        assert_detail(error, "operation.setup.director: unknown field", "synthetic-value-marker");
    }

    #[test]
    fn name_only_project_reports_a_malformed_presentation() {
        let mut request = create_project_example();
        let operation = request["operation"].as_object_mut().unwrap();
        operation.remove("setup");
        assert!(project_request(&request).is_ok());

        let presentation = request["operation"]["presentation"].as_object_mut().unwrap();
        presentation.remove("display_name");
        presentation.insert("displayName".into(), json!("synthetic-value-marker"));
        assert_detail(project_request(&request).unwrap_err(),
            "operation.presentation: unknown field", "synthetic-value-marker");
    }

    #[test]
    fn project_manage_refuses_missing_nested_fields_with_the_serde_path() {
        let mut request = create_project_example();
        request["operation"]["setup"]["director"]["model"] = json!("synthetic-value-marker");
        request["operation"]["setup"].as_object_mut().unwrap().remove("workspace");
        assert_detail(project_request(&request).unwrap_err(),
            "operation.setup.workspace: missing field", "synthetic-value-marker");
    }

    #[test]
    fn project_manage_refuses_unknown_workspace_kinds_without_echoing_the_variant() {
        let mut request = create_project_example();
        request["operation"]["setup"]["workspace"]["kind"] = json!("synthetic-value-marker".repeat(150));
        assert_detail(project_request(&request).unwrap_err(),
            "operation.setup.workspace.kind: unknown variant", "synthetic-value-marker");
    }

    #[test]
    fn shared_argument_diagnostic_covers_other_pa_tools_and_envelopes() {
        let marker = "synthetic-value-marker";
        let error = parse::<Vec<String>>(&json!([{"secret":marker}]), "sources").unwrap_err();
        assert_detail(error, "sources[0]: invalid type", marker);
        let raw = serde_json::to_vec(&json!({"tool":{"secret":marker},"arguments":{}})).unwrap();
        let error = parse_body::<Call>(&raw).err().unwrap();
        assert_detail(error, "tool: invalid type", marker);
    }
}

fn field(key: &str) -> Value {
    match key {
        "waitingOn" => json!({"type":["string","null"],"maxLength":2048}),
        "nextCheckAt" => json!({"type":["string","null"],"format":"date-time"}),
        "acceptanceCriteria" | "evidenceToReturn" => json!({"type":"string","maxLength":2048}),
        "stopOutcome" => json!({"type":"string","enum":["stopped","partiallyOccurred"]}),
        "verification" => json!({"type":"object","additionalProperties":false,"properties":{
            "method":{"type":"string","enum":["returnedEvidence","filesArtifacts"]},
            "outcome":{"type":"string","enum":["passed","failed","partial"]},
            "detail":{"type":"string","maxLength":8192},
            "sources":{"type":"array","maxItems":32,"items":{"type":"string","maxLength":1024}}},
            "required":["method","outcome","detail"]}),
        "reportOutcome" => json!({"type":"string","enum":["succeeded","failed","partial"]}),
        "payload" => json!({"type":"object","additionalProperties":true}),
        "needsOwner" | "startDirector" => json!({"type":"boolean"}),
        "change" => json!({"type":"string","enum":["online","offline","restart"]}),
        "sources" => json!({"type":"array","items":{"type":"string"},"maxItems":32}),
        "projectRef" => {
            json!({"type":"object","properties":{"instanceId":{"type":"string"},"projectId":{"type":"string"}},"required":["instanceId","projectId"],"additionalProperties":false})
        }
        "target" => json!({"type":"object","properties":{"instanceId":{"type":"string"},"assistantId":{"type":"string"}},"required":["instanceId","assistantId"],"additionalProperties":false}),
        "ownerImageRefs" => json!({"type":"array","maxItems":8,"uniqueItems":true,"description":"Owner image references for a remote projectRef.","items":{"type":"string"}}),
        "attachments" => json!({"type":"array","maxItems":8,"items":{"type":"object","properties":{
            "hostId":{"type":"string"},"artifactId":{"type":"string"},"version":{"type":"integer","minimum":1},"grantId":{"type":"string"},"ownerImageRef":{"type":"string"}},
            "required":["hostId","artifactId","version","grantId"],"additionalProperties":false}}),
        "imageIndex" => json!({"type":"integer","minimum":0,"maximum":7}),
        "after" | "remoteAfter" | "expectedRevision" | "expectedAssistantRevision" | "expectedProjectRevision" | "expectedAuthorityEpoch" | "expectedRuntimeGeneration" => json!({"type":"integer","minimum":0,"maximum":crate::role_revision::MAX_JSON_SAFE_INTEGER}),
        "operation" => project_operation_schema(),
        "limit" => json!({"type":"integer","minimum":1,"maximum":100}),
        "wake" | "unreadOnly" => json!({"type":"boolean"}),
        "response" => {
            json!({"type":"string","enum":["accept","clarify","decline","progress","report"]})
        }
        _ => json!({"type":"string"}),
    }
}
pub fn definitions() -> Vec<Value> {
    SPECS.iter().map(|spec|{
        let properties:Map<_,_>=spec.required.iter().chain(spec.optional).map(|&key|{
            let schema = if spec.name == "pa_communication_respond" && key == "response" {
                json!({"type":"string","enum":["accept","decline","reply","report"]})
            } else {
                field(key)
            };
            (key.into(),schema)
        }).collect();
        let mut schema=json!({"type":"object","properties":properties,"required":spec.required,"additionalProperties":false});
        if spec.name == "pa_project_manage" {
            schema["examples"] = json!([create_project_example()]);
        } else if spec.name == super::project_admin::roles::NAME {
            schema["properties"]["operation"] = super::project_admin::roles::operation_schema();
        } else if spec.name == super::standalone::SEARCH {
            schema["properties"]["filter"] = json!({"type":"object","additionalProperties":false,"properties":{
                "query":{"type":"string","maxLength":256},"archived":{"type":"boolean"},
                "createdByAssistant":{"type":"boolean"}
            }});
        } else if matches!(spec.name, super::standalone::PREVIEW | super::standalone::ARCHIVE | super::standalone::BATCH) {
            let target = json!({
                "type":"object","required":["instanceId","sessionId"],"additionalProperties":false,
                "properties":{"instanceId":{"type":"string"},"sessionId":{"type":"string"}}
            });
            if spec.name == super::standalone::PREVIEW {
                schema["properties"]["operation"] = json!({"type":"string","enum":["archive","restore","deleteArchived"]});
                schema["properties"]["targets"] = json!({"type":"array","minItems":1,"maxItems":20,"items":target});
            } else if spec.name == super::standalone::ARCHIVE {
                schema["properties"]["operation"] = json!({"type":"string","enum":["archive","restore"]});
                schema["properties"]["target"] = target;
            } else {
                schema["properties"]["operation"] = json!({"type":"string","enum":["archive","restore","deleteArchived"]});
                schema["properties"]["targets"] = json!({"type":"array","minItems":1,"maxItems":20,"items":{
                    "type":"object","additionalProperties":false,
                    "required":["target","expectedRevision","expectedRuntimeGeneration"],
                    "properties":{"target":target,"expectedRevision":field("expectedRevision"),
                        "expectedRuntimeGeneration":field("expectedRuntimeGeneration")}
                }});
            }
        }
        let routing = if spec.name == "pa_project_read" {
            " Provide exactly one of projectRef, projectId, or query."
        } else if spec.optional.contains(&"projectRef") {
            " Provide exactly one of projectRef or projectId."
        } else {
            ""
        };
        json!({"name":spec.name,"description":format!("{}{routing}", spec.description),"inputSchema":schema})
    }).chain(super::conversation_tools::definitions()).chain([super::project_activity::definition()])
        .chain(super::parun::definitions())
        .chain(super::paset::definitions())
        .chain(super::paagenda::definitions())
        .chain(super::pamemo::definitions())
        .chain(super::pasched::definitions())
        .chain(super::paup::definitions())
        .collect()
}
fn string<'a>(args: &'a Value, key: &str) -> Result<&'a str> {
    args[key].as_str().ok_or_else(|| invalid(key, "invalid type"))
}
fn revision(args: &Value) -> Result<u64> {
    args["expectedRevision"]
        .as_u64()
        .ok_or_else(|| invalid("expectedRevision", "invalid type"))
}
fn limit(args: &Value) -> Result<usize> {
    let n = args
        .get("limit")
        .map(|v| v.as_u64().ok_or_else(|| fault("invalid_limit")))
        .transpose()?
        .unwrap_or(50);
    require((1..=100).contains(&n), "invalid_limit")?;
    Ok(n as usize)
}
fn after(args: &Value) -> Result<i64> {
    let n = args
        .get("after")
        .map(|v| v.as_i64().ok_or_else(|| fault("invalid_cursor")))
        .transpose()?
        .unwrap_or(0);
    require(n >= 0, "invalid_cursor")?;
    Ok(n)
}
fn home_project_ref(row: &Assistant, args: &Value) -> Result<ProjectRef> {
    let legacy = args
        .get("projectId")
        .map(|v| v.as_str().ok_or_else(|| fault("invalid_arguments")))
        .transpose()?;
    let reference = match args.get("projectRef") {
        Some(value) => serde_json::from_value::<ProjectRef>(value.clone())
            .map_err(|_| fault("invalid_project_ref"))?,
        None => row
            .config
            .project_ref(legacy.ok_or_else(|| fault("invalid_project_ref"))?),
    };
    reference.local_project()?;
    require(
        reference.instance_id == row.config.home_instance_id,
        "destination_scope_required",
    )?;
    require(
        legacy.is_none_or(|id| id == reference.project_id),
        "project_mismatch",
    )?;
    Ok(reference)
}

fn scoped_project(row: &Assistant, args: &Value) -> Result<ProjectRef> {
    let reference = home_project_ref(row, args)?;
    row.scoped(&reference.project_id)?;
    Ok(reference)
}
fn draft(args: &Value, project_id: String) -> Result<Draft> {
    Ok(Draft {
        project_id,
        start_director: args.get("startDirector").map(|value| value.as_bool()
            .ok_or_else(|| invalid("startDirector", "invalid type"))).transpose()?,
        needs_owner: args.get("needsOwner").map(|v|v.as_bool().ok_or_else(||invalid("needsOwner", "invalid type"))).transpose()?,
        outcome: string(args, "outcome")?.into(),
        constraints: args["constraints"].as_str().unwrap_or("").into(),
        acceptance_criteria: args["acceptanceCriteria"].as_str().map(str::to_owned),
        evidence_to_return: args["evidenceToReturn"].as_str().map(str::to_owned),
        source_ref: string(args, "sourceRef")?.into(),
        due_at: args
            .get("dueAt")
            .map(|v| serde_json::from_value(v.clone()).map_err(|_| fault("invalid_date")))
            .transpose()?,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    tool: String,
    arguments: Value,
}

pub(crate) fn error_response(error: &anyhow::Error) -> (u16, Value) {
    if let Some(response) = super::paagenda::error_response(error) {
        return response;
    }
    if let Some(response) = super::pamemo::error_response(error) {
        return response;
    }
    if let Some((status, code)) = super::communications::peer::display_error(error) {
        return (status, json!({"error":{"code":code,"message":code}}));
    }
    let (status, code) = super::error_status(error);
    let mut body = json!({"error":{"code":code,"message":super::agent_error_message(code)}});
    if let ("revision_conflict", Some(revision)) =
        (code, error.downcast_ref::<crate::schedules::store::RevisionMismatch>())
    {
        body["error"]["details"] = json!({"currentRevision":revision.0});
    }
    if let ("invalid_arguments", Some(detail)) = (code, error.downcast_ref::<ArgumentDetail>()) {
        body["error"]["detail"] = json!(detail.0);
    }
    (status, body)
}

pub fn call_body(caller: &str, body: &[u8]) -> Result<Value> {
    require(body.len() <= 64 * 1024, "body_too_large")?;
    let request: Call = parse_body(body)?;
    require(!parity_tool(&request.tool), "current_agent_required")?;
    call(
        &Store::open_default()?,
        caller,
        &request.tool,
        &request.arguments,
    )
}

/// Only the Agent Bus's already verified request headers enter this path.
/// Existing read/coordinator calls retain their ordinary caller boundary.
pub(crate) fn call_body_current(
    invocation: &crate::agent_management::AgentManagementInvocation,
    generation: u64,
    thread: &str,
    body: &[u8],
    load_status: fn(&str) -> Result<Option<super::runtime_policy::RuntimeObservation>>,
    load_activity: super::project_activity::Loader,
    management_context: fn() -> crate::management::server::ManagementRequestContext,
    project_director_planner: super::project_admin::ProjectDirectorPlanner,
    standalone_archive: super::standalone::ArchiveExecutor,
    director_runtime: impl FnOnce(super::director_runtime::Authorization) -> Result<Value>,
    helper: impl FnOnce(&super::project_admin::VerifiedCaller, &super::project_admin::Request) -> Result<Value>,
) -> Result<Value> {
    require(body.len() <= 64 * 1024, "body_too_large")?;
    let request: Call = parse_body(body)?;
    // Only this entry point has a live Agent Bus invocation. Never infer
    // PA authority from an agent name or a session supplied as a tool argument.
    let name = request.tool.as_str();
    if parity_tool(name) || name == "pa_agenda_read" {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        let store = Store::open_default()?;
        let args = &request.arguments;
        require(args.is_object(), "invalid_arguments")?;
        return match name {
            "pa_member_runtime" => super::parun::call_runtime(&store, &caller, args, director_runtime),
            "pa_member_pause" => super::parun::call(&store, &caller, name, args),
            "pa_member_settings" => super::paset::settings_with_context(&store, &caller, args, management_context()),
            "pa_member_rename" => super::paset::call(&store, &caller, name, args),
            "pa_project_agenda" => super::paagenda::call(&store, &caller, name, args),
            "pa_memos" => super::pamemo::call(&store, &caller, name, args),
            "pa_schedules" => super::pasched::call(&store, &caller, name, args),
            "pa_upgrade_status" => super::paup::call(&store, &caller, name, args),
            "pa_agenda_read" => {
                super::paagenda::require_day_read(&store, &caller)?;
                call(&store, caller.session_id().as_str(), name, args)
            }
            _ => Err(fault("unknown_tool")),
        };
    }
    if matches!(request.tool.as_str(), "pa_request_prepare" | "pa_request_revise") {
        if let Some(value) = request.arguments.get("projectRef") {
            let target: ProjectRef = serde_json::from_value(value.clone()).map_err(|_|fault("invalid_project_ref"))?;
            if target.instance_id != crate::management::instance::instance_id() {
                require(request.arguments.get("projectId").is_none_or(|id|id.as_str()==Some(&target.project_id)), "project_mismatch")?;
                let caller=super::project_admin::VerifiedCaller::verify(invocation.clone(),generation,thread)?;
                let draft=draft(&request.arguments,target.project_id.clone())?;
                if request.tool == "pa_request_revise" {
                    require(request.arguments.get("ownerImageRefs").is_none(), "invalid_arguments")?;
                    return super::crosshost_outbox::revise(&Store::open_default()?, &caller,
                        string(&request.arguments,"actionId")?, target, string(&request.arguments,"requestId")?,
                        revision(&request.arguments)?,draft);
                }
                let images:Vec<String>=request.arguments.get("ownerImageRefs").cloned()
                    .map(serde_json::from_value).transpose()?.unwrap_or_default();
                return super::crosshost_outbox::prepare(&Store::open_default()?,&caller,
                    string(&request.arguments,"actionId")?,target,draft,&images);
            }
        }
        require(request.arguments.get("ownerImageRefs").is_none(), "invalid_arguments")?;
    }
    if request.tool == super::director_runtime::NAME {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        let store = Store::open_default()?;
        let args = parse(&request.arguments, "")?;
        return super::director_runtime::run(&store, &caller, &args, director_runtime);
    }
    if request.tool == super::project_admin::roles::NAME {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        return super::project_admin::roles::run(&Store::open_default()?, &caller, &parse(&request.arguments, "")?);
    }
    if matches!(request.tool.as_str(), "pa_request_prepare" | "pa_request_revise") {
        let mut result = call(&Store::open_default()?, invocation.caller_cutex_session.as_str(),
            &request.tool, &request.arguments)?;
        if result["state"] != "queued" {
            return Ok(result);
        }
        let (Some(target), Some(action)) = (
            result.pointer("/director/sessionId").and_then(Value::as_str),
            string(&request.arguments, "actionId").ok(),
        ) else { return Ok(result) };
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread);
        let enabled = request.arguments["startDirector"].as_bool().unwrap_or(true);
        let outcome = caller.and_then(|caller| super::director_runtime::start_for_delegation(
            &caller, &format!("pa-request:{action}"), target, enabled, director_runtime));
        match outcome {
            Ok(Some(receipt)) => result["directorRuntime"] = receipt,
            Ok(None) => {}
            Err(error) => {
                let (_, code) = super::error_status(&error);
                result["directorRuntime"] = json!({"status":"blocked","code":code,
                    "detail":super::agent_error_message(code)});
            }
        }
        return Ok(result);
    }
    if request.tool == super::project_activity::NAME {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        return super::project_activity::call(&caller, request.arguments, load_activity);
    }
    if super::conversation_tools::NAMES.contains(&request.tool.as_str()) {
        let caller=super::project_admin::VerifiedCaller::verify(invocation.clone(),generation,thread)?;
        let store=Store::open_default()?;
        return super::conversation_tools::call(&store,&caller,&request.tool,&request.arguments,load_status,|outcome|super::self_host::response(&store,outcome));
    }
    if matches!(request.tool.as_str(), "pa_project_manage" | "pa_project_action_status") {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        let store = Store::open_default()?;
        let provider = crate::agent_management::AgentManagementProvider::open_default()?;
        if request.tool == "pa_project_manage" {
            let payload = project_request(&request.arguments)?;
            if payload.operation.is_helper() { return helper(&caller,&payload); }
            if matches!(payload.operation, super::project_admin::Operation::CreateProject { .. }) {
                return provider.propose_personal_assistant_project(&store, &caller, &payload, project_director_planner);
            }
            return provider.execute_personal_assistant_project_action(&store, &caller, &payload);
        }
        let args = request.arguments.as_object().ok_or_else(|| invalid("arguments", "invalid type"))?;
        if !args.contains_key("actionId") { return Err(invalid("actionId", "missing field")); }
        if args.len() != 1 { return Err(invalid("arguments", "unknown field")); }
        return provider.personal_assistant_project_action_status(&store, &caller, string(&request.arguments,"actionId")?);
    }
    if matches!(request.tool.as_str(), super::standalone::SEARCH | super::standalone::PREVIEW) {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        let store = Store::open_default()?;
        return if request.tool == super::standalone::SEARCH {
            super::standalone::search(&store, &caller, parse(&request.arguments, "")?)
        } else {
            super::standalone::preview(&store, &caller, parse(&request.arguments, "")?)
        };
    }
    if request.tool == super::standalone::ARCHIVE {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        return standalone_archive(&caller, parse(&request.arguments, "")?);
    }
    if request.tool == super::standalone::BATCH {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        return super::standalone::batch(&Store::open_default()?, &caller, parse(&request.arguments, "")?, standalone_archive);
    }
    use super::profile_access as profiles;
    if matches!(request.tool.as_str(), profiles::READ | profiles::SUGGEST | profiles::CREDITS | profiles::RESET) {
        let caller = super::project_admin::VerifiedCaller::verify(invocation.clone(), generation, thread)?;
        let store = Store::open_default()?;
        return match request.tool.as_str() {
            profiles::READ => profiles::quota(&store, &caller, parse(&request.arguments, "")?),
            profiles::SUGGEST => profiles::suggest(&store, &caller, parse(&request.arguments, "")?),
            profiles::CREDITS => profiles::credits(&store, &caller, parse(&request.arguments, "")?),
            profiles::RESET => profiles::request_reset(&store, &caller, parse(&request.arguments, "")?),
            _ => unreachable!(),
        };
    }
    call(&Store::open_default()?, invocation.caller_cutex_session.as_str(), &request.tool, &request.arguments)
}

fn director_item(row: inbox::DirectorInboxItem) -> Result<Value> {
    let mut item = serde_json::to_value(row.request)?;
    if row.stop_only { item["stopOnly"]=json!(true); }
    if row.clarification_full {
        item["clarifyUnavailable"] =
            json!({"code":"open_request_limit","message":error_message("open_request_limit")});
    }
    Ok(item)
}

const PARITY_TOOLS: &[&str] = &[
    "pa_member_runtime",
    "pa_member_pause",
    "pa_member_settings",
    "pa_member_rename",
    "pa_project_agenda",
    "pa_memos",
    "pa_schedules",
    "pa_upgrade_status",
];

fn parity_tool(name: &str) -> bool {
    PARITY_TOOLS.contains(&name)
}

pub fn call(store: &Store, caller: &str, name: &str, args: &Value) -> Result<Value> {
    // DirectorRequest currently carries no authenticated local delegation ref.
    // An arbitrary sourceRef on a PA message cannot authorize a binding.
    if name=="director_request_respond" && (args.get("agenda").is_some() || args.get("expectedBindingRevision").is_some()) {
        return Err(fault("agenda_link_unverified"));
    }
    require(!parity_tool(name) && !super::conversation_tools::NAMES.contains(&name), "current_agent_required")?;
    require(!matches!(name, "pa_project_manage" | "pa_project_action_status" | super::director_runtime::NAME
        | super::project_admin::roles::NAME
        | super::standalone::SEARCH | super::standalone::PREVIEW | super::standalone::ARCHIVE | super::standalone::BATCH
        | super::profile_access::READ | super::profile_access::SUGGEST | super::profile_access::CREDITS | super::profile_access::RESET),
        "current_agent_required")?;
    super::project_scope::refresh(store)?;
    let spec = SPECS
        .iter()
        .find(|s| s.name == name)
        .ok_or_else(|| fault("unknown_tool"))?;
    let fields = args.as_object().ok_or_else(|| invalid("arguments", "invalid type"))?;
    if let Some(key) = spec.required.iter().find(|key| !fields.contains_key(**key)) {
        return Err(invalid(key, "missing field"));
    }
    for (key, value) in fields {
        if !spec.required.contains(&key.as_str()) && !spec.optional.contains(&key.as_str()) {
            return Err(invalid("arguments", "unknown field"));
        }
        let valid = match key.as_str() {
            "waitingOn" | "nextCheckAt" => value.is_string() || value.is_null(),
            "imageIndex" => value.as_u64().is_some_and(|n| n < 8),
            "after" | "remoteAfter" | "limit" | "expectedRevision" => value.is_u64(),
            "projectRef" | "payload" | "verification" | "target" => value.is_object(),
            "attachments" => value.is_array(),
            "needsOwner" | "startDirector" | "wake" | "unreadOnly" => value.is_boolean(),
            "sources" => value.as_array().is_some_and(|a|a.iter().all(Value::is_string)),
            _ => value.is_string(),
        };
        if !valid { return Err(invalid(key, "invalid type")); }
    }
    if DIRECTOR.contains(&name) {
        match store.for_session(caller) {
            Ok(_) => return Err(fault("director_required")),
            Err(e) if matches!(e.downcast_ref::<Fault>(), Some(Fault("assistant_required"))) => {}
            Err(e) => return Err(e),
        }
        if name == "director_request_image_read" {
            return super::crosshost_requests::director_images::read_for_director(store,caller,string(args,"requestId")?,
                args["imageIndex"].as_u64().ok_or_else(||fault("invalid_arguments"))? as usize,false);
        }
        if name == "director_contact_assistant" {
            return super::communications::director_contact(store,caller,args);
        }
        if name == "director_contact_receipt" {
            return super::communications::director_receipt(store,caller,args);
        }
        let scope = if name == "director_request_respond" {
            let id = string(args, "requestId")?;
            super::crosshost_requests::confirm_unaccepted(store, caller, id)?;
            match store.request(id) {
                Ok(r) if r.director.session_id.as_deref() == Some(caller)
                    && !matches!(r.state, RequestState::Accepted | RequestState::Completed) =>
                    project_rules::HomeWriteScope::for_request(store, &r)?,
                Ok(_) => None,
                Err(e) if matches!(e.downcast_ref::<Fault>(), Some(Fault("request_not_found"))) => None,
                Err(e) => return Err(e),
            }
        } else { None };
        let list_scopes = if name == "director_request_list" {
            store.director_scope_page(caller, after(args)?, limit(args)?)?
        } else { Default::default() };
        return host::with_directory(|dir| {
            require(
                dir.projects
                    .values()
                    .any(|p| p.authorized_director_session.as_str() == caller),
                "director_required",
            )?;
            if name == "director_request_list" {
                let (rows, cursor) =
                    store.director_inbox_with_scopes(caller, after(args)?, limit(args)?, &list_scopes, |r| {
                        host::seat(dir, &r.project_id).is_ok_and(|seat| seat == r.director || r.stop_requested.as_ref().and_then(|stop|stop.recipient.as_ref()).is_some_and(|recipient|*recipient==seat))
                    })?;
                let visible = rows
                    .into_iter()
                    .map(director_item)
                    .collect::<Result<Vec<_>>>()?;
                let remote_after = args.get("remoteAfter").map(|v|v.as_i64().ok_or_else(||fault("invalid_cursor"))).transpose()?.unwrap_or(0);
                let (remote,remote_cursor)=super::crosshost_requests::director_page(store,dir,caller,remote_after,limit(args)?)?;
                let mut page=json!({"items":visible,"nextCursor":cursor});
                if !remote.is_empty() || remote_cursor.is_some() {
                    page["remoteItems"]=json!(remote);
                    page["nextRemoteCursor"]=json!(remote_cursor);
                }
                return Ok(page);
            }
            if name=="director_request_respond" {
                if let Some(result)=super::crosshost_requests::respond(store,dir,caller,args)? {return Ok(result)}
            }
            let request = store.request(string(args, "requestId")?)?;
            let seat = host::seat(dir, &request.project_id)?;
            let project_id = crate::agent_management::ProjectId::new(request.project_id.as_str())?;
            let director_record = crate::session::store::shared_session_row(caller)?;
            let labels = super::request_notice::UpdateLabels {
                director: director_record.as_deref().and_then(|row| row.formal_agent_name.as_deref()),
                project: dir.project_presentations.get(&project_id).map(|project| project.display_name.as_str()),
            };
            if name=="director_request_stop_ack" {
                let outcome=parse(&args["stopOutcome"],"stopOutcome")?;
                return Ok(json!(store.acknowledge_request_stop_with_labels(caller,&request.id,string(args,"actionId")?,revision(args)?,&seat,outcome,string(args,"detail")?,labels)?));
            }
            require(
                request.director.session_id.as_deref() == Some(caller),
                "request_not_found",
            )?;
            let response: Response = parse(&args["response"], "response")?;
            Ok(json!(store.respond_with_scope(
                caller,
                &request.id,
                string(args, "actionId")?,
                revision(args)?,
                response,
                args["detail"].as_str().unwrap_or(""),
                &seat,
                args.get("reportOutcome").map(|value|parse(value, "reportOutcome")).transpose()?,
                labels,
                scope.as_ref(),
            )?))
        });
    }
    let row = store.for_session(caller)?;
    row.require_active()?;
    if name == "pa_agenda_read" {
        row.parity.require("agendaRead")?;
    }
    match name {
        "pa_communication_send" | "pa_communication_inbox" | "pa_communication_read" | "pa_communication_respond" =>
            super::communications::agent_tool(store,caller,name,args),
        "pa_contact_inbox" => super::project_contacts::inbox(store,caller,after(args)?,limit(args)? as i64),
        "pa_contact_reply" => super::project_contacts::reply(store,caller,string(args,"requestId")?,string(args,"text")?),
        "pa_file_write_check" => super::write_check::check(&row, caller, string(args,"toolName")?, &args["payload"], string(args,"cwd")?),
        "pa_self" => {
            let mut result = json!(row);
            result["capabilities"] = capabilities();
            result["scopeRules"] = super::phase1::scope_view(&row);
            result["profileAccessScope"] = super::profile_access::scope_view(&row);
            result["projectRules"] = super::project_rules::view_in(&store.connection()?, &row)?;
            let record = crate::session::store::shared_session_row(caller)?;
            result["ownerSettings"]=json!(super::owner_settings::read(store)?);
            if let Some(record)=record.as_deref() {
                result["sessionSettings"]=json!({"revision":record.durable_revision(),"avatar":record.avatar,"avatarPicture":crate::session::model::session_avatar_picture(&record),"avatarMode":record.avatar_mode,"memoryInjection":record.memory_injection,"profile":record.profile});
            }
            let (availability, reason) =
                super::readiness::availability_details(&row, record.as_deref());
            result["availability"] = json!(availability);
            result["availabilityReason"] = json!(reason);
            result["capabilityDetails"] = super::readiness::capability_details(&row, availability);
            Ok(result)
        }
        "pa_brief_read" => {
            let mut view=super::phase1::brief_view_with_health(&store.connection()?,&row)?;
            let projected=view["pending"].take();
            let mut pending=json!(row.brief.as_ref().and_then(|b|b.pending.as_ref()));
            if let (Some(raw),Some(fields))=(pending.as_object_mut(),projected.as_object()) {
                raw.extend(fields.clone());
            }
            view["pending"]=pending;
            Ok(view)
        }
        "pa_brief_write" => store.write_brief(caller,string(args,"actionId")?,string(args,"runId")?,string(args,"text")?,&parse::<Vec<String>>(&args["sources"],"sources")?,chrono::Utc::now()),
        "pa_owner_notes_read" => {
            let after=args["afterKey"].as_str().unwrap_or("");require(after.len()<=80,"invalid_cursor")?;
            let count=limit(args)?;
            let (items,next)=crate::owner_pins::OwnerPinsStore::open_default().and_then(|s|s.owner_notes_for_agent(caller,after,count)).map_err(|_|fault("assistant_unavailable"))?;
            Ok(json!({"items":items,"nextCursor":next}))
        }
        "pa_project_list" => super::project_lookup::list(store,&row,args["afterKey"].as_str(),limit(args)?),
        "pa_project_read" if args.get("query").is_some() => {
            require(args.get("projectId").is_none() && args.get("projectRef").is_none(),"invalid_arguments")?;
            super::project_lookup::resolve(store,&row,string(args,"query")?)
        }
        "pa_project_read" => {
            if let Some(raw)=args.get("projectRef") {
                let reference:ProjectRef=serde_json::from_value(raw.clone()).map_err(|_|fault("invalid_project_ref"))?;
                require(args.get("projectId").is_none_or(|p| p.as_str()==Some(&reference.project_id)),"project_mismatch")?;
                if reference.instance_id!=row.config.home_instance_id {
                    return super::project_lookup::read_remote(store,&row,&reference);
                }
            }
            let row = if row.project_rules.as_ref().is_some_and(|rules| rules.uses_remote_folders(&row.config.home_instance_id)) {
                store.home_scope_for_read(row)?.0
            } else {
                row
            };
            let reference = scoped_project(&row, args)?;
            let mut result =
                host::read_directory(|dir| host::directory_project_view(dir, &reference.project_id))?;
            result["projectRef"] = json!(reference);
            result["role"]=json!(super::phase1::role(&row,&reference.project_id));
            Ok(result)
        }
        "pa_request_prepare" | "pa_request_revise" => {
            let draft = draft(args, home_project_ref(&row, args)?.project_id)?;
            let scope = if name == "pa_request_prepare" {
                project_rules::HomeWriteScope::read(&row, &draft.project_id)?
            } else {
                let r = store.request(string(args, "requestId")?)?;
                require(r.assistant_id == row.id, "request_not_found")?;
                require(r.project_id == draft.project_id, "project_mismatch")?;
                project_rules::HomeWriteScope::for_request(store, &r)?
            };
            if scope.is_none() { row.requestable(&draft.project_id)?; }
            host::with_directory(|dir| {
                let seat = host::seat(dir, &draft.project_id)?;
                if name == "pa_request_prepare" {
                    Ok(json!(store.prepare_with_home_scope(
                        caller,
                        string(args, "actionId")?,
                        &draft,
                        &seat,
                        scope.as_ref()
                    )?))
                } else {
                    Ok(json!(store.revise_with_scope(
                        caller,
                        string(args, "requestId")?,
                        string(args, "actionId")?,
                        revision(args)?,
                        &draft,
                        &seat,
                        scope.as_ref()
                    )?))
                }
            })
        }
        "pa_request_read" => {
            if let Some(item)=super::crosshost_outbox::page(store,&row.id,0,1,Some(string(args,"requestId")?))?.0.pop() {return Ok(item)}
            let r = store.request(string(args, "requestId")?)?;
            require(r.assistant_id == row.id, "request_not_found")?;
            let row = if row.project_rules.as_ref().is_some_and(|set| set.uses_remote_folders(&row.config.home_instance_id)) {
                store.home_scope_for_read(row)?.0
            } else { row };
            row.scoped(&r.project_id)?;
            Ok(json!(r))
        }
        "pa_request_verify" => {
            let check=parse(&args["verification"],"verification")?;
            if let Some(receipt) = super::crosshost_outbox::verify(store, caller, &row.id,
                string(args,"requestId")?, string(args,"actionId")?, revision(args)?, &check)? {
                return Ok(receipt);
            }
            Ok(json!(store.verify_request(caller,string(args,"requestId")?,string(args,"actionId")?,revision(args)?,&check)?))
        }
        "pa_request_cancel" => host::with_directory(|directory| {
            let request=store.request(string(args,"requestId")?)?;
            require(request.assistant_id==row.id,"request_not_found")?;
            let current=host::seat(directory,&request.project_id)?;
            Ok(json!(store.assistant_cancel_at_seat(caller,&request.id,string(args,"actionId")?,revision(args)?,&current)?))
        }),
        "pa_request_followup_set" => {
            let followup=parse(&json!({"waitingOn":args["waitingOn"],"nextCheckAt":args["nextCheckAt"]}),"")?;
            Ok(json!(store.set_request_followup(caller,&row.id,string(args,"requestId")?,string(args,"actionId")?,revision(args)?,&followup)?))
        }
        "pa_agenda_read" => super::agenda::for_day_in_zone(
            store,
            &row,
            args["date"].as_str(),
            args["displayTimezone"].as_str(),
            after(args)?,
            super::agenda::Cursors {
                reminder: args["reminderCursor"].as_str(),
                schedule: args["scheduleCursor"].as_str(),
                project: args["projectCursor"].as_str(),
                due: args["dueCursor"].as_str(),
                calendar: args["calendarCursor"].as_str(),
            },
            limit(args)?,
        ),
        "pa_request_list" => {
            let rows = store.requests(Some(&row.id), None, after(args)?, limit(args)?)?;
            let cursor = rows.last().map(|(seq, _)| *seq);
            let items: Vec<_> = rows
                .into_iter()
                .map(|(_, r)| r)
                .filter(|r| row.config.project_ids.contains(&r.project_id))
                .collect();
            let mut page=json!({"items":items,"nextCursor":cursor});
            let remote_after=args.get("remoteAfter").map(|v|v.as_i64().ok_or_else(||fault("invalid_cursor"))).transpose()?.unwrap_or(0);
            let (remote,next)=super::crosshost_outbox::page(store,&row.id,remote_after,limit(args)?,None)?;
            if !remote.is_empty() || next.is_some() {page["remoteItems"]=json!(remote);page["nextRemoteCursor"]=json!(next);}
            Ok(page)
        }
        "pa_memory_search" => Ok(
            json!({"items":store.memory(caller,args["query"].as_str().unwrap_or(""),args["afterKey"].as_str().unwrap_or(""),limit(args)?)?}),
        ),
        "pa_memory_write" => store.memory_write(
            caller,
            string(args, "actionId")?,
            string(args, "key")?,
            revision(args)?,
            string(args, "content")?,
            string(args, "sourceRef")?,
        ),
        "pa_reminder_set" => store.while_active(caller, || {
            crate::agent_bus::alarms::set(
                caller,
                crate::agent_bus::alarms::SetArgs {
                    alarm_id: string(args, "alarmId")?.into(),
                    to: caller.into(),
                    message: string(args, "message")?.into(),
                    at: Some(string(args, "at")?.into()),
                    delay_seconds: None,
                },
            )
        }),
        "pa_reminder_cancel" => store.while_active(caller, || {
            crate::agent_bus::alarms::cancel(Some(caller), string(args, "alarmId")?)
        }),
        _ => Err(fault("unknown_tool")),
    }
}

#[cfg(test)]
mod parity_dispatch_tests {
    use super::*;
    use crate::agent_bus::tool_policy::{audience, Audience};

    #[test]
    fn deputy269_descriptions_explain_stable_pa_role_fields() {
        let tools = definitions();
        for name in ["pa_project_read", "pa_project_roles"] {
            let spec = tools.iter().find(|t| t["name"] == name).unwrap();
            assert!(spec["description"].as_str().unwrap().contains("operator = Deputy"));
        }
    }

    #[test]
    fn parity_tools_are_unique_and_pa_only() {
        let tools = definitions();
        for &name in PARITY_TOOLS {
            assert!(is_tool(name));
            assert_eq!(audience(name), Some(Audience::PersonalAssistant));
            assert!(!DIRECTOR.contains(&name));
            assert_eq!(ASSISTANT.iter().filter(|&&n| n == name).count(), 1);
            let mut matching = tools.iter().filter(|spec| spec["name"] == name);
            let spec = matching.next().unwrap_or_else(|| panic!("missing {name}"));
            assert!(matching.next().is_none(), "duplicate definition for {name}");
            assert_eq!(spec["inputSchema"]["type"], "object", "{name}");
            assert!(!spec["description"].as_str().unwrap().trim().is_empty());
        }
    }

    #[test]
    fn parity_tools_cannot_use_session_only_entry_point() {
        for &name in PARITY_TOOLS {
            let body = json!({"tool":name,"arguments":{}}).to_string();
            let error = call_body("unverified-session", body.as_bytes()).unwrap_err();
            assert_eq!(super::super::error_status(&error), (403, "current_agent_required"));
        }
    }
}
