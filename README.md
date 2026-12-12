# Feno Discord MCP adapter

`feno-mcp-discord` connects `fenod` to a Discord bot over stdio MCP. It uses
Discord Gateway v10 and REST over outbound TLS. The adapter needs no inbound
ports or local database; `fenod` owns run bindings, authorization, and status
edit scheduling.

## Set up Discord

1. Create a bot application in the [Discord Developer Portal](https://discord.com/developers/applications).
   Enable **Message Content Intent** on the **Bot** page. The adapter subscribes
   to `GUILD_MESSAGES`, `DIRECT_MESSAGES`, and `MESSAGE_CONTENT`.
2. Install the bot in your server with the `bot` scope. Grant **View Channel**,
   **Send Messages**, **Embed Links**, **Read Message History**, **Add
   Reactions**, **Create Public Threads**, and **Send Messages in Threads**
   in the channels you want to use.
3. Provide `DISCORD_BOT_TOKEN` through the daemon's environment. Optionally set
   `DISCORD_ALLOWED_GUILD_IDS` to comma-separated Discord server IDs. The
   allowlist applies to Gateway events and REST tool targets in guilds; DMs
   are still available and subject to `fenod` RBAC.

## Configure `fenod`

This example reads the token from `FENO_DISCORD_BOT_TOKEN` in the daemon's
environment. Replace the example snowflakes with your channel and user IDs
(Discord **Developer Mode** enables **Copy ID**).

```toml
[mcp_plugins.discord]
transport = "stdio"
command = "/usr/bin/feno-mcp-discord"
chat_platform = "discord"
supports_live_edits = true
# Set DISCORD_ALLOWED_GUILD_IDS in the daemon environment before enabling this:
# env_passthrough = ["DISCORD_ALLOWED_GUILD_IDS"]

[mcp_plugins.discord.env_from_host]
DISCORD_BOT_TOKEN = "FENO_DISCORD_BOT_TOKEN"

[chat.rbac]
approvers = ["discord:184920112233445566"]
steerers = ["discord:184920112233445567"]
```

In an existing agent's configuration, add a Discord channel for runs started
elsewhere. Attach the read tool only to agents that may read Discord history:

```toml
[agents.chat]
announce_channels = ["discord:1209384756102938"]
mention_approvers_on_gate = true

[[agents.mcp]]
plugin = "discord"
expose_tools = ["read_thread_messages"]
readonly_tools = ["read_thread_messages"]
```

Mention the bot in a channel with a prompt to start a run. Reply in the run's
thread to steer it. The status card shows progress and offers **Cancel Run**;
an approval card offers **Approve**, **Deny**, and **Deny with Note…**. Discord
only permits public (or announcement) threads attached to a parent message.
Use channel permissions to control who can see those threads. DMs keep the
status, approvals, and completion in the same conversation.

The only model-visible tool is `read_thread_messages(channel_or_thread_id,
limit)`. It returns up to 50 recent messages (20 by default), newest first,
with message IDs, author snowflakes, timestamps, and text. It can read channels
the bot can access within the configured guild scope; Discord channel
permissions control which channels are accessible. `fenod` alone calls the four
reserved `feno_chat.*` tools. Thread-message reactions use a bounded in-memory
lookup because `fenod` supplies the parent channel for acknowledgments. A
delayed reaction can fail after the adapter restarts or evicts that lookup;
steering and approval state remain in `fenod`.

## Build and verify

```sh
cargo build --release --locked
cargo test --locked
cargo run --locked -- --tools-json
```

`--tools-json` prints a JSON array of tool definitions without credentials or
network access. Tests use local mock Discord REST and Gateway servers and the
SDK's stdio harness. Runtime logs go to stderr.

## Container or native binary

Build locally with rootless Podman (or replace `podman` with `docker`). The first command after the build checks the schema without any credentials.

```sh
podman build -t localhost/feno-mcp-discord:local .
podman run --rm --network=none localhost/feno-mcp-discord:local --tools-json
# Export the variables described above before launching the connector.
podman run --rm -i --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --env DISCORD_BOT_TOKEN \
  localhost/feno-mcp-discord:local
```

Use `-i` without a TTY: MCP JSON-RPC uses stdin and stdout. The image runs as UID 65532. Pass secrets by environment variable name at runtime, never as build arguments.

For a release with a published image, `feno plugin install discord --method container` and `feno plugin enable discord --agent <agent-id> --method container` select the catalog's pinned GHCR image. Use `--method binary` for a native archive. Both modes expose the same tools and require the same host policy. See the [catalog guide](https://github.com/fenocroft/feno-plugins#native-and-container-delivery).
