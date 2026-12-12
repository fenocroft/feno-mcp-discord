use anyhow::{Result, ensure};
use feno_mcp_discord::{Discord, read_tools};

#[tokio::main]
async fn main() -> Result<()> {
    if std::env::args().any(|arg| arg == "--tools-json") {
        let mut tools = feno_plugin_sdk::chat::tools();
        tools.extend(read_tools());
        println!("{}", serde_json::to_string(&tools)?);
        return Ok(());
    }

    feno_plugin_sdk::init_tracing();
    let value = std::env::var("DISCORD_BOT_TOKEN")
        .map_err(|_| anyhow::anyhow!("DISCORD_BOT_TOKEN is required"))?;
    let token = value.trim().strip_prefix("Bot ").unwrap_or(value.trim());
    ensure!(
        !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
        "DISCORD_BOT_TOKEN must contain a bot token"
    );
    let allowlist = match std::env::var("DISCORD_ALLOWED_GUILD_IDS") {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => anyhow::bail!("DISCORD_ALLOWED_GUILD_IDS must be valid UTF-8"),
    };
    feno_plugin_sdk::serve_chat(Discord::new(token, allowlist.as_deref())?).await
}
