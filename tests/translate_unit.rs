use agent_client_protocol::v1::schema as v1;
use openresponses_rust::{MessageContent, Usage};
use ragents_acp::config::ANNOTATION_ROOT_SESSION_ID;
use ragents_acp::session_state::stable_acp_session_id;
use ragents_acp::translate::{
    build_permission_options, extract_tool_diff_contents, prompt_blocks_to_message_contents,
    system_prompt_to_string, tool_kind_for_name, usage_to_acp,
};
use ragents_protocol::{
    ActivationId, CapabilityRequest, ObjectMeta, PermissionDecision, PermissionRequest,
    PermissionRequestId, ResourceVersion, SchedulingMode, Session, SessionId, SessionMutSpec,
    SessionRole, SessionSpec, SessionStatus,
};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

#[test]
fn test_permissions_extension_forbids_allow_once_while_passive_allows_it() {
    let base_req = PermissionRequest {
        id: PermissionRequestId::generate(),
        session_id: SessionId::new("sess_1"),
        activation_id: ActivationId::new("act_1"),
        extension_id: Some("permissions".to_string()),
        capability: CapabilityRequest::FileWrite {
            path: PathBuf::from("/tmp/outside"),
        },
        original_path: None,
        reason: Some("Need write".to_string()),
        created_at: chrono::Utc::now(),
    };
    let explicit_opts = build_permission_options(&base_req);
    assert!(!explicit_opts
        .iter()
        .any(|(_, d)| *d == PermissionDecision::AllowOnce));
    assert!(explicit_opts
        .iter()
        .any(|(_, d)| *d == PermissionDecision::AllowSession));

    let mut passive_req = base_req;
    passive_req.extension_id = Some("file_editor".to_string());
    let passive_opts = build_permission_options(&passive_req);
    assert!(passive_opts
        .iter()
        .any(|(_, d)| *d == PermissionDecision::AllowOnce));
}

#[test]
fn test_diff_extraction_supports_write_and_multi_edits() {
    let write_diffs = extract_tool_diff_contents(
        "file_editor:write",
        Some(&serde_json::json!({"path": "/ws/a.rs", "content": "fn main() {}\n"})),
    );
    assert_eq!(write_diffs.len(), 1);
    assert!(matches!(write_diffs[0], v1::ToolCallContent::Diff(_)));

    let edit_diffs = extract_tool_diff_contents(
        "edit",
        Some(&serde_json::json!({
            "path": "/ws/a.rs",
            "edits": [
                {"old_text": "foo", "new_text": "bar"},
                {"old_text": "baz", "new_text": "qux"}
            ]
        })),
    );
    assert_eq!(edit_diffs.len(), 2);
}

#[test]
fn test_multimodal_prompt_translation_and_system_prompt_modes() {
    let blocks = vec![
        v1::ContentBlock::Text(v1::TextContent::new("look at this")),
        v1::ContentBlock::Image(v1::ImageContent::new("AAAA", "image/png")),
        v1::ContentBlock::Resource(v1::EmbeddedResource::new(
            v1::EmbeddedResourceResource::TextResourceContents(v1::TextResourceContents::new(
                "fn x() {}",
                "file:///ws/x.rs",
            )),
        )),
        v1::ContentBlock::ResourceLink(v1::ResourceLink::new("README", "file:///ws/README.md")),
    ];
    let out = prompt_blocks_to_message_contents(&blocks).unwrap();
    assert_eq!(out.len(), 4);
    assert!(matches!(out[0], MessageContent::InputText { .. }));
    assert!(matches!(
        out[1],
        MessageContent::InputImage {
            image_url: Some(ref u),
            ..
        } if u == "data:image/png;base64,AAAA"
    ));
    assert!(matches!(
        out[2],
        MessageContent::InputText { ref text } if text.contains("file:///ws/x.rs")
    ));
    assert!(matches!(
        out[3],
        MessageContent::InputText { ref text } if text.contains("file:///ws/README.md")
    ));

    let ok_sp = v1::SystemPrompt::new(vec![v1::ContentBlock::Text(v1::TextContent::new(
        "extra rule",
    ))]);
    assert_eq!(system_prompt_to_string(&ok_sp).unwrap(), "extra rule");

    let bad_sp = v1::SystemPrompt::new(vec![v1::ContentBlock::Text(v1::TextContent::new("x"))])
        .mode(v1::SystemPromptMode::Override);
    assert!(system_prompt_to_string(&bad_sp).is_err());
}

#[test]
fn test_usage_invariant_and_tool_kind_classification() {
    let u = Usage {
        input_tokens: 100,
        output_tokens: 25,
        total_tokens: 130,
        input_tokens_details: openresponses_rust::InputTokensDetails { cached_tokens: 10 },
        output_tokens_details: openresponses_rust::OutputTokensDetails {
            reasoning_tokens: 5,
        },
    };
    let (_uu, tu) = usage_to_acp(&u, Some("gpt-4.1"));
    assert_eq!(tu.usage.total_tokens, 125);
    assert_eq!(tu.usage.input_tokens, Some(100));
    assert_eq!(tu.usage.output_tokens, Some(25));
    assert_eq!(tu.model.as_deref(), Some("gpt-4.1"));

    assert_eq!(tool_kind_for_name("shell:shell"), v1::ToolKind::Execute);
    assert_eq!(tool_kind_for_name("file_editor:read"), v1::ToolKind::Read);
    assert_eq!(tool_kind_for_name("file_editor:edit"), v1::ToolKind::Edit);
    assert_eq!(tool_kind_for_name("browser:fetch"), v1::ToolKind::Fetch);
}

#[test]
fn test_stable_acp_session_id_prefers_root_annotation_and_falls_back_to_chain() {
    let make_sess = |id: &str, from: Option<&str>, next: Option<&str>, root_ann: Option<&str>| {
        let mut meta = ObjectMeta::new(id, ResourceVersion::new(1));
        if let Some(r) = root_ann {
            meta.annotations
                .insert(ANNOTATION_ROOT_SESSION_ID.to_string(), r.to_string());
        }
        let mut status = SessionStatus::initial(None, 0);
        status.compaction.role = SessionRole::Working;
        status.compaction.compacted_from_session_id = from.map(SessionId::new);
        status.compaction.continued_in_session_id = next.map(SessionId::new);
        Session {
            metadata: meta,
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating {
                    node_selector: BTreeMap::new(),
                },
                sources: vec![],
                producer: None,
            },
            mut_spec: SessionMutSpec::default(),
            status,
        }
    };

    // 1. CLI-created chain without annotation walks compacted_from_session_id backwards
    let cli_0 = make_sess("cli_0", None, Some("cli_1"), None);
    let cli_1 = make_sess("cli_1", Some("cli_0"), Some("cli_2"), None);
    let cli_2 = make_sess("cli_2", Some("cli_1"), None, None);
    let by_id = HashMap::from([("cli_0", &cli_0), ("cli_1", &cli_1), ("cli_2", &cli_2)]);
    assert_eq!(stable_acp_session_id(&cli_2, &by_id), "cli_0");

    // 2. ACP-created session prefers explicit acp.root_session_id directly
    let acp_2 = make_sess("acp_2", Some("acp_1"), None, Some("acp_root_0"));
    let empty_map = HashMap::new();
    assert_eq!(stable_acp_session_id(&acp_2, &empty_map), "acp_root_0");
}
