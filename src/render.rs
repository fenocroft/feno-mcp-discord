use anyhow::{Result, ensure};
use feno_plugin_sdk::chat::{FinishRunArgs, PromptApprovalArgs, UpsertStatusArgs};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::snowflake;

// Budget UTF-16 code units as well as characters for Discord client limits.
pub(crate) fn clip(text: &str, limit: usize) -> &str {
    let mut units = 0;
    for (index, character) in text.char_indices() {
        units += character.len_utf16();
        if units > limit {
            return &text[..index];
        }
    }
    text
}

fn literal(text: &str, limit: usize) -> String {
    let mut value = String::new();
    let mut units = 0;
    for character in text.chars() {
        let escape = "\\`*_~|[]()>#+-!<>".contains(character);
        units += character.len_utf16() + usize::from(escape);
        if units > limit {
            break;
        }
        if escape {
            value.push('\\');
        }
        value.push(character);
    }
    if value.trim().is_empty() {
        return "—".into();
    }
    value
}

fn fenced(language: &str, text: &str, limit: usize) -> String {
    let open = format!("```{language}\n");
    let close = "\n```";
    // Break embedded code fences without inserting Markdown escapes into the code itself.
    let mut body = String::new();
    let mut backticks = 0;
    for character in clip(text, limit).chars() {
        if character == '`' {
            if backticks == 2 {
                body.push('\u{200b}');
                backticks = 0;
            }
            backticks += 1;
        } else {
            backticks = 0;
        }
        body.push(character);
    }
    format!(
        "{open}{}{close}",
        clip(&body, limit - open.len() - close.len())
    )
}

pub(crate) fn custom_id(action: &str, id: &str) -> Result<String> {
    let prefix = format!("feno:{action}:");
    ensure!(
        !id.is_empty()
            && prefix.len() + id.len() < 100
            && id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'),
        "invalid run or approval ID for Discord"
    );
    Ok(prefix + id)
}

fn button(style: u8, label: &str, action: &str, id: &str) -> Result<Value> {
    Ok(json!({"type": 2, "style": style, "label": label, "custom_id": custom_id(action, id)?}))
}

fn row(buttons: Vec<Value>) -> Value {
    json!({"type": 1, "components": buttons})
}

fn field(name: &str, value: impl Into<String>, inline: bool) -> Value {
    json!({"name": name, "value": value.into(), "inline": inline})
}

fn color(state: &str) -> u32 {
    match state {
        "WAITING_APPROVAL" => 0xfee75c,
        "COMPLETED" => 0x57f287,
        "FAILED" | "CANCELLED" => 0xed4245,
        _ => 0x5865f2,
    }
}

pub(crate) fn status(req: &UpsertStatusArgs) -> Result<Value> {
    let components = if req.show_cancel_button {
        vec![row(vec![button(4, "Cancel Run", "cancel", &req.run_id)?])]
    } else {
        vec![]
    };
    Ok(json!({
        "allowed_mentions": {"parse": []},
        "embeds": [{
            "title": format!("feno [{}] {}", literal(&req.short_code, 32), literal(&req.agent_id, 160)),
            "description": literal(&req.goal, 2048),
            "color": color(&req.state),
            "fields": [
                field("State", literal(&req.state, 100), true),
                field("Step", format!("{} / {}", req.step_current, req.step_budget), true),
                field("Cache Hit", format!("{}%", req.cache_hit_pct), true),
                field("Mode", req.mode.as_str(), true),
                field("Active Tool", literal(req.active_tool.as_deref().unwrap_or(""), 1024), false)
            ]
        }],
        "components": components
    }))
}

pub(crate) fn thread_name(req: &UpsertStatusArgs) -> String {
    let goal = clip(&req.goal, 200)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let name = format!("feno [{}] {goal}", clip(&req.short_code, 32));
    clip(&name, 100).trim_end().to_owned()
}

pub(crate) fn approval(req: &PromptApprovalArgs) -> Result<Value> {
    let mut users = Vec::new();
    // 83 maximum-width snowflakes with mention syntax and separators fit within
    // Discord's 2000-character message content limit.
    for actor in &req.mention_actor_ids {
        let user = snowflake(actor)?.to_string();
        if !users.contains(&user) {
            users.push(user);
            if users.len() == 83 {
                break;
            }
        }
    }
    let content = users
        .iter()
        .map(|user| format!("<@{user}>"))
        .collect::<Vec<_>>()
        .join(" ");
    let description = req
        .diff_preview
        .as_deref()
        .filter(|diff| !diff.is_empty())
        .map_or_else(
            || "Review this action before allowing the run to continue.".into(),
            |diff| fenced("diff", diff, 4096),
        );
    Ok(json!({
        "content": content,
        "allowed_mentions": {"parse": [], "users": users},
        "embeds": [{
            "title": format!("feno [{}] Approval required", literal(&req.short_code, 32)),
            "description": description,
            "color": color("WAITING_APPROVAL"),
            "fields": [
                field("Agent", literal(&req.agent_id, 100), true),
                field("Tool", literal(&req.tool_name, 200), true),
                field("Arguments", fenced("json", &req.tool_args_preview, 500), false),
                field("Risk", literal(&req.risk_summary, 850), false)
            ]
        }],
        "components": [row(vec![
            button(3, "Approve", "approve", &req.approval_id)?,
            button(4, "Deny", "deny", &req.approval_id)?,
            button(2, "Deny with Note…", "deny_modal", &req.approval_id)?
        ])]
    }))
}

pub(crate) fn finish(req: &FinishRunArgs) -> Value {
    json!({
        "allowed_mentions": {"parse": []},
        "embeds": [{
            "title": format!("feno [{}] {}", literal(&req.short_code, 32), literal(&req.agent_id, 160)),
            "description": if req.summary_markdown.trim().is_empty() { "—" } else { clip(&req.summary_markdown, 4096) },
            "color": color(&req.state),
            "fields": [field("State", literal(&req.state, 100), true)]
        }],
        "components": []
    })
}

pub(crate) fn nonce(payload: &mut Value, kind: &str, channel: u64, id: &str) {
    let hash = Sha256::digest(format!("{kind}:{channel}:{id}"));
    payload["nonce"] = json!(format!("{:x}", hash)[..24]);
    payload["enforce_nonce"] = json!(true);
}
