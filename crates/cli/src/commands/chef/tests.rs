use super::*;
use std::future::Future;
use std::task::{Context, Poll, Waker};
use tempfile::tempdir;

#[test]
fn starter_seed_request_is_write_request() {
    let request = starter_seed_request();

    assert_eq!(request["request_type"], "write");
    assert!(request["query"]["write"]["entries"][0]
        .get("for_each")
        .is_some());
    assert_eq!(request["parameter_types"]["data"]["array"], "object");
}

#[test]
fn starter_read_request_reads_users() {
    let request = starter_read_request();
    let root = &request["query"]["read"]["entries"][0]["query"]["root"];

    assert_eq!(request["request_type"], "read");
    assert_eq!(root["value_map"]["input"]["limit"]["count"]["literal"], 25);
    assert_eq!(
        root["value_map"]["input"]["limit"]["input"]["nodes_where"]["predicate"]["eq"]["right"]
            ["constant"]["string"],
        "User"
    );
}

/// The prompt teaches the pinned SDK's builder API, so every install it
/// asks for is that exact version (the one `ts_query` pins to the
/// checkout's `package.json`), never an unpinned latest.
#[test]
fn starter_prompt_installs_the_sdk_version_this_cli_pins() {
    let pinned = format!(
        "npm i {}@{}",
        crate::ts_query::SDK_PACKAGE,
        crate::ts_query::SDK_VERSION
    );
    for intent in [None, Some("Build a todo app")] {
        let prompt = starter_prompt(intent);
        assert!(!prompt.contains("{sdk_package}"), "{prompt}");
        let installs = prompt.matches("npm i @helix-db/").count();
        assert!(installs >= 2, "the prompt installs the SDK");
        assert_eq!(prompt.matches(&pinned).count(), installs, "{prompt}");
    }
}

/// The prompt's bulk-seed pattern declares typed row fields: the SDK
/// no longer accepts `param.object(<inner schema>)`.
#[test]
fn agent_prompt_seeds_rows_with_typed_fields() {
    assert!(AGENT_PROMPT_TEMPLATE
        .contains("param.array(param.object({ name: param.string(), email: param.string() }))"));
    assert!(!AGENT_PROMPT_TEMPLATE.contains("param.object(param."));
}

#[test]
fn starter_prompt_includes_user_intent() {
    let prompt = starter_prompt(Some("Build a todo app"));

    assert!(prompt.contains("Build a todo app"));
    assert!(prompt.contains("<user_intent>"));
    assert!(!prompt.contains("Personal CRM"));
}

#[test]
fn starter_prompt_falls_back_to_default_project() {
    let prompt = starter_prompt(None);

    assert!(prompt.contains("Personal CRM"));
    assert!(prompt.contains("Contact"));
    assert!(prompt.contains("WORKS_AT"));
}

#[test]
fn starter_prompt_treats_blank_intent_as_default() {
    let prompt = starter_prompt(Some("   "));

    assert!(prompt.contains("Personal CRM"));
}

#[test]
fn agent_prompt_substitutes_every_placeholder() {
    for intent in [Some("Build a recipe library"), None] {
        let prompt = starter_prompt(intent);
        assert!(!prompt.contains("{seed_state}"));
        assert!(!prompt.contains("{seed_step}"));
        assert!(!prompt.contains("{intent}"));
    }
}

#[test]
fn agent_prompt_seed_state_is_intent_aware() {
    // With a real intent, chef did NOT seed and wrote no example files.
    let with_intent = starter_prompt(Some("Build a recipe library"));
    assert!(with_intent.contains("empty"));
    assert!(with_intent.contains("seed the DB yourself"));
    assert!(!with_intent.contains("Seeded starter `User` nodes"));

    // Blank intent: chef seeded the demo and the JSON reference files exist.
    let blank = starter_prompt(None);
    assert!(blank.contains("Seeded starter `User` nodes"));
    assert!(blank.contains("examples/seed.json"));
}

#[test]
fn write_design_guide_creates_design_file() {
    let dir = env::temp_dir().join(format!(
        "helix-chef-test-design-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();

    write_design_guide(&dir).unwrap();

    let design = dir.join("DESIGN.md");
    assert!(design.exists());
    assert!(fs::read_to_string(&design).unwrap().contains("#FF5C01"));

    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn write_agent_prompt_creates_prompt_file() {
    let dir = env::temp_dir().join(format!(
        "helix-chef-test-prompt-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();

    write_agent_prompt(&dir, Some("Build a CRM")).unwrap();

    assert!(dir.join("HELIX_CHEF_PROMPT.md").exists());
    assert!(!dir.join("examples/seed.json").exists());
    assert!(!dir.join("examples/read_users.json").exists());

    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn write_example_queries_creates_seed_and_read_files() {
    let dir = env::temp_dir().join(format!(
        "helix-chef-test-examples-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();

    write_example_queries(&dir).unwrap();

    assert!(!dir.join("HELIX_CHEF_PROMPT.md").exists());
    assert!(dir.join("examples/seed.json").exists());
    assert!(dir.join("examples/read_users.json").exists());

    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn file_writers_report_filesystem_failures_without_partial_outputs() {
    let root = tempdir().unwrap();
    let not_a_directory = root.path().join("file");
    fs::write(&not_a_directory, "occupied").unwrap();

    assert!(write_agent_prompt(&not_a_directory, None).is_err());
    assert!(write_design_guide(&not_a_directory).is_err());
    assert!(write_example_queries(&not_a_directory).is_err());
    assert_eq!(fs::read_to_string(&not_a_directory).unwrap(), "occupied");
}

#[test]
fn example_query_writer_does_not_partially_write_when_examples_path_is_blocked() {
    let root = tempdir().unwrap();
    fs::write(root.path().join("examples"), "occupied").unwrap();

    assert!(write_example_queries(root.path()).is_err());
    assert_eq!(
        fs::read_to_string(root.path().join("examples")).unwrap(),
        "occupied"
    );
}

#[test]
fn run_quietly_restores_verbosity_when_cancelled() {
    let _lock = crate::output::MODE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let original = OutputMode::Human(Verbosity::Quiet);
    original.set();
    let mut future = Box::pin(run_quietly("pending", "never", || async {
        std::future::pending::<Result<()>>().await
    }));
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);

    assert!(matches!(future.as_mut().poll(&mut context), Poll::Pending));
    assert_eq!(Verbosity::current(), Verbosity::Silent);
    drop(future);
    assert_eq!(OutputMode::current(), original);
}

#[test]
fn run_quietly_restores_verbosity_after_success_and_error() {
    let _lock = crate::output::MODE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    OutputMode::Human(Verbosity::Normal).set();
    let mut success = Box::pin(run_quietly("success", "done", || async { Ok(()) }));
    assert!(matches!(
        success.as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(Verbosity::current(), Verbosity::Normal);

    let mut failure = Box::pin(run_quietly("failure", "never", || async {
        Err(eyre!("expected failure"))
    }));
    let Poll::Ready(Err(error)) = failure.as_mut().poll(&mut context) else {
        panic!("error future should complete immediately");
    };
    assert!(error.to_string().contains("expected failure"));
    assert_eq!(Verbosity::current(), Verbosity::Normal);
}

#[test]
fn chef_metric_covers_success_failure_truncation_and_setup_modes() {
    let success = chef_metric(
        "run",
        "started",
        true,
        Some(1),
        Some(SetupMode::Automatic),
        false,
        Some("Claude Code".to_string()),
        None,
        None,
        Some(10),
        Some(20),
    );
    assert!(matches!(success.outcome, EventOutcome::Succeeded));
    let failure = chef_metric(
        "run",
        "completed",
        false,
        None,
        Some(SetupMode::Manual),
        true,
        None,
        Some("agent"),
        Some("x".repeat(600)),
        None,
        None,
    );
    let EventOutcome::Failed { stage, message } = failure.outcome else {
        panic!("expected failed event");
    };
    assert_eq!(stage.as_deref(), Some("agent"));
    assert_eq!(message.len(), 500);
}

#[test]
fn build_agent_argv_claude_full_auto() {
    let argv = build_agent_argv(
        AgentKind::ClaudeCode,
        PermissionMode::FullAuto,
        "HELIX_CHEF_PROMPT.md",
        Path::new("/tmp/proj"),
    );
    assert!(!argv.iter().any(|a| a == "--bare"));
    assert_eq!(argv[0], "--append-system-prompt-file");
    assert_eq!(argv[1], "HELIX_CHEF_PROMPT.md");
    assert!(argv.iter().any(|a| a == "--dangerously-skip-permissions"));
    assert!(!argv.iter().any(|a| a == "--permission-mode"));
    // Streaming output for progress visibility.
    assert!(argv.iter().any(|a| a == "--output-format"));
    assert!(argv.iter().any(|a| a == "stream-json"));
    assert!(argv.iter().any(|a| a == "--verbose"));
    // -p keeps Claude headless instead of launching its TUI.
    let p_index = argv.iter().position(|a| a == "-p").expect("-p present");
    assert_eq!(argv[p_index + 1], AGENT_USER_PROMPT);
    assert_eq!(argv.last().unwrap(), AGENT_USER_PROMPT);
}

#[test]
fn build_agent_argv_claude_scoped() {
    let argv = build_agent_argv(
        AgentKind::ClaudeCode,
        PermissionMode::Scoped,
        "HELIX_CHEF_PROMPT.md",
        Path::new("/tmp/proj"),
    );
    assert!(!argv.iter().any(|a| a == "--bare"));
    assert!(argv.iter().any(|a| a == "--permission-mode"));
    assert!(argv.iter().any(|a| a == "acceptEdits"));
    assert!(!argv.iter().any(|a| a == "--dangerously-skip-permissions"));
    assert!(argv.iter().any(|a| a == "--output-format"));
    assert!(argv.iter().any(|a| a == "stream-json"));
    assert!(argv.iter().any(|a| a == "--verbose"));
    assert!(argv.iter().any(|a| a == "-p"));
    assert_eq!(argv.last().unwrap(), AGENT_USER_PROMPT);
}

#[test]
fn build_agent_argv_codex_full_auto() {
    let argv = build_agent_argv(
        AgentKind::OpenAiCodex,
        PermissionMode::FullAuto,
        "HELIX_CHEF_PROMPT.md",
        Path::new("/tmp/proj"),
    );
    assert_eq!(argv[0], "exec");
    assert!(argv
        .iter()
        .any(|a| a == "--dangerously-bypass-approvals-and-sandbox"));
    assert!(!argv.iter().any(|a| a == "--sandbox"));
    assert!(argv.last().unwrap().contains("HELIX_CHEF_PROMPT.md"));
}

#[test]
fn build_agent_argv_codex_scoped() {
    let argv = build_agent_argv(
        AgentKind::OpenAiCodex,
        PermissionMode::Scoped,
        "HELIX_CHEF_PROMPT.md",
        Path::new("/tmp/proj"),
    );
    assert_eq!(argv[0], "exec");
    assert!(argv.iter().any(|a| a == "--sandbox"));
    assert!(argv.iter().any(|a| a == "workspace-write"));
    assert!(argv.iter().any(|a| a == "--ask-for-approval"));
    assert!(argv.iter().any(|a| a == "on-request"));
    assert!(!argv
        .iter()
        .any(|a| a == "--dangerously-bypass-approvals-and-sandbox"));
}

#[test]
fn build_agent_argv_opencode_full_auto() {
    let argv = build_agent_argv(
        AgentKind::OpenCode,
        PermissionMode::FullAuto,
        "HELIX_CHEF_PROMPT.md",
        Path::new("/tmp/proj"),
    );
    assert_eq!(argv[0], "run");
    assert_eq!(argv[1], "--dir");
    assert_eq!(argv[2], "/tmp/proj");
    assert!(argv.iter().any(|a| a == "--dangerously-skip-permissions"));
}

#[test]
fn build_agent_argv_opencode_scoped() {
    let argv = build_agent_argv(
        AgentKind::OpenCode,
        PermissionMode::Scoped,
        "HELIX_CHEF_PROMPT.md",
        Path::new("/tmp/proj"),
    );
    assert_eq!(argv[0], "run");
    assert_eq!(argv[1], "--dir");
    assert!(!argv.iter().any(|a| a == "--dangerously-skip-permissions"));
}

#[test]
fn build_agent_argv_cursor_full_auto() {
    let argv = build_agent_argv(
        AgentKind::CursorAgent,
        PermissionMode::FullAuto,
        "HELIX_CHEF_PROMPT.md",
        Path::new("/tmp/proj"),
    );
    assert_eq!(argv[0], "-p");
    let output_format = argv
        .iter()
        .position(|a| a == "--output-format")
        .expect("--output-format present");
    assert_eq!(argv[output_format + 1], "text");
    assert!(argv.iter().any(|a| a == "--trust"));
    assert!(argv.iter().any(|a| a == "--force"));
    assert!(argv.iter().any(|a| a == "--approve-mcps"));
    let workspace = argv
        .iter()
        .position(|a| a == "--workspace")
        .expect("--workspace present");
    assert_eq!(argv[workspace + 1], "/tmp/proj");
    assert!(argv.last().unwrap().contains("HELIX_CHEF_PROMPT.md"));
    assert!(argv.last().unwrap().contains(AGENT_USER_PROMPT));
}

#[test]
fn build_agent_argv_cursor_scoped() {
    let argv = build_agent_argv(
        AgentKind::CursorAgent,
        PermissionMode::Scoped,
        "HELIX_CHEF_PROMPT.md",
        Path::new("/tmp/proj"),
    );
    assert!(!argv.iter().any(|a| a == "-p"));
    assert!(!argv.iter().any(|a| a == "--output-format"));
    assert!(argv.iter().any(|a| a == "--trust"));
    assert!(argv.iter().any(|a| a == "--workspace"));
    assert!(!argv.iter().any(|a| a == "--force"));
    assert!(!argv.iter().any(|a| a == "--yolo"));
    assert!(!argv.iter().any(|a| a == "--approve-mcps"));
    assert!(argv.last().unwrap().contains("HELIX_CHEF_PROMPT.md"));
}

// ---------- Claude stream-json event parsing ----------

#[test]
fn format_tool_use_covers_all_named_tools_and_missing_required_fields() {
    for (name, input, expected) in [
        (
            "Edit",
            serde_json::json!({"file_path": "examples/seed.json", "old_string": "x", "new_string": "y"}),
            "✎ Editing examples/seed.json",
        ),
        (
            "Read",
            serde_json::json!({"file_path": "helix.toml"}),
            "📖 Reading helix.toml",
        ),
        (
            "Bash",
            serde_json::json!({"command": "rm -rf /tmp/x", "description": "Clean up tmp dir"}),
            "💻 Clean up tmp dir",
        ),
        (
            "Bash",
            serde_json::json!({"command": "ls -la"}),
            "💻 ls -la",
        ),
        (
            "TodoWrite",
            serde_json::json!({"todos": [{"content": "a"}, {"content": "b"}]}),
            "📋 Updating tasks (2)",
        ),
        ("TodoWrite", serde_json::json!({}), "📋 Updating tasks"),
        ("SomethingNew", serde_json::json!({}), "🔧 SomethingNew"),
        (
            "mcp__helixdb-docs__search",
            serde_json::json!({}),
            "🔌 MCP: mcp__helixdb-docs__search",
        ),
        (
            "Write",
            serde_json::json!({"file_path":"src/main.rs"}),
            "✎ Writing src/main.rs",
        ),
        (
            "Glob",
            serde_json::json!({"pattern":"**/*.rs"}),
            "🔍 Glob **/*.rs",
        ),
        (
            "Grep",
            serde_json::json!({"pattern":"TODO"}),
            "🔍 Grep TODO",
        ),
        (
            "WebSearch",
            serde_json::json!({"query":"HelixDB"}),
            "🌐 Searching: HelixDB",
        ),
        (
            "WebFetch",
            serde_json::json!({"url":"https://example.com"}),
            "🌐 Fetch https://example.com",
        ),
    ] {
        assert_eq!(format_tool_use(name, &input).as_deref(), Some(expected));
    }
    assert!(format_tool_use("Edit", &serde_json::json!({})).is_none());
    assert!(parse_claude_stream_line("not-json").is_none());
    assert!(parse_claude_stream_line(r#"{"message":"missing type"}"#).is_none());
}

#[test]
fn claude_progress_preserves_multiple_events_and_ignores_non_errors() {
    let event: ClaudeEvent = serde_json::from_value(serde_json::json!({
        "type":"assistant",
        "message":{"content":[
            {"type":"text","text":"hidden"},
            {"type":"tool_use","name":"Read","input":{"file_path":"one.rs"}},
            {"type":"tool_use","name":"Write","input":{"file_path":"two.rs"}},
            {"type":"unknown"}
        ]}
    }))
    .unwrap();
    assert_eq!(
        format_claude_event(&event),
        vec!["📖 Reading one.rs", "✎ Writing two.rs"]
    );

    let event: ClaudeEvent = serde_json::from_value(serde_json::json!({
        "type":"user",
        "message":{"content":[
            {"type":"tool_result","is_error":false},
            {"type":"tool_result","is_error":true}
        ]}
    }))
    .unwrap();
    assert_eq!(format_claude_event(&event), vec!["✗ tool error"]);
}

#[test]
fn parse_claude_event_unknown_type_falls_through() {
    let line = r#"{"type": "stream_event", "event": {"type": "message_start"}}"#;
    let event: ClaudeEvent = serde_json::from_str(line).unwrap();
    assert!(matches!(event, ClaudeEvent::Other));
    assert!(format_claude_event(&event).is_empty());
}

#[test]
fn parse_claude_stream_line_routes_result_before_catch_all_event() {
    let line = r####"{"type": "result", "is_error": false, "duration_ms": 1000, "result": "### What you built\nA memory app."}"####;

    match parse_claude_stream_line(line).expect("result line should parse") {
        ClaudeStreamLine::Result(result) => {
            assert_eq!(format_result_stats(&result), "(1.0s)");
            assert_eq!(
                result.result.as_deref(),
                Some("### What you built\nA memory app.")
            );
        }
        ClaudeStreamLine::Event(_) => panic!("result line was swallowed as ClaudeEvent::Other"),
    }
}

#[test]
fn parse_claude_stream_line_routes_progress_events() {
    let line = r#"{"type": "system", "subtype": "api_retry"}"#;

    match parse_claude_stream_line(line).expect("event line should parse") {
        ClaudeStreamLine::Event(event) => {
            assert_eq!(format_claude_event(&event), vec!["⟳ Retrying API call..."]);
        }
        ClaudeStreamLine::Result(_) => panic!("progress event parsed as result"),
    }
}

#[test]
fn parse_result_event_success() {
    let line =
        r#"{"type": "result", "is_error": false, "duration_ms": 37200, "total_cost_usd": 0.412}"#;
    let result: ResultEvent = serde_json::from_str(line).unwrap();
    assert!(!result.is_error);
    assert_eq!(result.duration_ms, Some(37200));
    assert_eq!(result.total_cost_usd, Some(0.412));
    let stats = format_result_stats(&result);
    assert_eq!(stats, "(37.2s, $0.412)");
}

#[test]
fn parse_result_event_empty_stats_when_no_fields() {
    let line = r#"{"type": "result", "is_error": true}"#;
    let result: ResultEvent = serde_json::from_str(line).unwrap();
    assert!(result.is_error);
    assert_eq!(format_result_stats(&result), "");
}

#[test]
fn format_result_stats_duration_only() {
    let result = ResultEvent {
        is_error: false,
        duration_ms: Some(1500),
        total_cost_usd: None,
        result: None,
    };
    assert_eq!(format_result_stats(&result), "(1.5s)");
}

#[test]
fn parse_result_event_missing_text_is_none() {
    let line = r#"{"type": "result", "is_error": false}"#;
    let result: ResultEvent = serde_json::from_str(line).unwrap();
    assert!(result.result.is_none());
}
