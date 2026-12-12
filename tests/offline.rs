use std::process::Command;

use serde_json::Value;

#[test]
fn schema_dump_works_without_credentials_and_visible_tools_fit_budget() {
    let output = Command::new(env!("CARGO_BIN_EXE_feno-mcp-discord"))
        .arg("--tools-json")
        .env_clear()
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    let tools: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
    let mut hidden = feno_plugin_sdk::chat::tools();
    hidden.extend(feno_mcp_discord::read_tools());
    assert_eq!(tools, hidden);
    let visible: Vec<_> = tools
        .into_iter()
        .filter(|tool| !tool["name"].as_str().unwrap().starts_with("feno_chat."))
        .collect();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0]["name"], "read_thread_messages");
    assert_eq!(visible[0]["annotations"]["readOnlyHint"], true);
    feno_plugin_sdk::testing::assert_tools_token_budget(&visible, 600);
}
