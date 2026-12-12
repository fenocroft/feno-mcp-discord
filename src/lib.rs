mod gateway;
mod render;

use std::{
    collections::HashSet,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use feno_plugin_sdk::{
    async_trait,
    chat::{
        AckInputArgs, AckResult, ChatInboundEmitter, FenoChatPlugin, FinishRunArgs,
        MessageIdResult, PromptApprovalArgs, UpsertStatusArgs, UpsertStatusResult,
    },
};
use lru::LruCache;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use twilight_http::{
    Client,
    api_error::ApiError,
    error::ErrorType,
    request::{Request, channel::reaction::RequestReactionType},
    routing::Route,
};

#[derive(Clone)]
pub struct Discord {
    token: Arc<str>,
    http: Arc<Client>,
    allowed_guilds: Arc<Option<HashSet<u64>>>,
    channels: Arc<Mutex<LruCache<u64, Channel>>>,
    // fenod uses the parent channel in bindings and in ack_input. Retain the actual
    // Discord channel for reactions on incoming messages, keyed by parent and message.
    reaction_channels: Arc<Mutex<LruCache<(u64, u64), u64>>>,
    gateway_url: Option<String>,
}

#[derive(Clone, Copy, Deserialize)]
struct Channel {
    #[serde(rename = "type")]
    kind: u8,
    guild_id: Option<Snowflake>,
    parent_id: Option<Snowflake>,
}

impl Channel {
    fn is_thread(self) -> bool {
        matches!(self.kind, 10..=12)
    }

    fn is_dm(self) -> bool {
        matches!(self.kind, 1 | 3)
    }

    fn can_create_thread(self) -> bool {
        matches!(self.kind, 0 | 5)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
struct Snowflake(u64);

impl TryFrom<String> for Snowflake {
    type Error = anyhow::Error;
    fn try_from(value: String) -> Result<Self> {
        snowflake(&value).map(Self)
    }
}

impl From<Snowflake> for String {
    fn from(value: Snowflake) -> Self {
        value.0.to_string()
    }
}

fn snowflake(value: &str) -> Result<u64> {
    ensure!(
        value
            .as_bytes()
            .first()
            .is_some_and(|b| matches!(b, b'1'..=b'9'))
            && value.bytes().all(|b| b.is_ascii_digit()),
        "expected a Discord snowflake"
    );
    value.parse().context("invalid Discord snowflake")
}

#[derive(Deserialize)]
struct Created {
    id: Snowflake,
}

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("Discord REST returned HTTP {status} (code {code})")]
struct DiscordStatus {
    status: u16,
    code: u64,
}

fn discord_status(error: &anyhow::Error, status: u16, code: u64) -> bool {
    error
        .downcast_ref::<DiscordStatus>()
        .is_some_and(|response| response.status == status && response.code == code)
}

impl Discord {
    pub fn new(token: &str, allowed_guild_ids: Option<&str>) -> Result<Self> {
        Self::with_client(token, allowed_guild_ids, None, None)
    }

    fn with_client(
        token: &str,
        allowed_guild_ids: Option<&str>,
        http_proxy: Option<String>,
        gateway_url: Option<String>,
    ) -> Result<Self> {
        let allowed_guilds = allowed_guild_ids
            .map(|list| {
                list.split(',')
                    .map(|id| snowflake(id.trim()))
                    .collect::<Result<HashSet<_>>>()
            })
            .transpose()
            .context("invalid DISCORD_ALLOWED_GUILD_IDS")?;
        let mut http = Client::builder().token(token.to_owned());
        if let Some(proxy) = http_proxy {
            http = http.proxy(proxy, true);
        }
        Ok(Self {
            token: Arc::from(token),
            http: Arc::new(http.build()),
            allowed_guilds: Arc::new(allowed_guilds),
            channels: Arc::new(Mutex::new(LruCache::new(NonZeroUsize::new(512).unwrap()))),
            reaction_channels: Arc::new(Mutex::new(LruCache::new(
                NonZeroUsize::new(4096).unwrap(),
            ))),
            gateway_url,
        })
    }

    fn guild_allowed(&self, guild: Option<Snowflake>) -> bool {
        match (self.allowed_guilds.as_ref(), guild) {
            (Some(allowed), Some(guild)) => allowed.contains(&guild.0),
            _ => true,
        }
    }

    async fn rest(
        &self,
        route: Route<'_>,
        body: Option<&Value>,
        authorize: bool,
    ) -> Result<twilight_http::response::Response<Value>> {
        let mut request = Request::builder(&route).use_authorization_token(authorize);
        if let Some(body) = body {
            request = request.json(body);
        }
        let request = request
            .build()
            .map_err(|_| anyhow!("invalid Discord REST request"))?;
        tokio::time::timeout(Duration::from_secs(10), self.http.request(request))
            .await
            .map_err(|_| anyhow!("Discord REST request timed out"))?
            .map_err(|error| match error.kind() {
                ErrorType::Response { status, error, .. } => DiscordStatus {
                    status: status.get(),
                    code: match error {
                        ApiError::General(error) => error.code,
                        _ => 0,
                    },
                }
                .into(),
                ErrorType::Unauthorized => anyhow!("Discord bot token was rejected"),
                _ => anyhow!("Discord REST request failed"),
            })
    }

    async fn json<T: DeserializeOwned>(&self, route: Route<'_>, body: Option<&Value>) -> Result<T> {
        let response = self.rest(route, body, true).await?;
        let bytes = tokio::time::timeout(Duration::from_secs(10), response.bytes())
            .await
            .map_err(|_| anyhow!("Discord REST response timed out"))?
            .map_err(|_| anyhow!("could not read Discord REST response"))?;
        ensure!(
            bytes.len() <= 8 * 1024 * 1024,
            "Discord REST response too large"
        );
        serde_json::from_slice(&bytes).map_err(|_| anyhow!("invalid Discord REST response"))
    }

    async fn channel(&self, id: u64) -> Result<Channel> {
        let cached = self.channels.lock().unwrap().get(&id).copied();
        let channel: Channel = match cached {
            Some(channel) => channel,
            None => {
                let channel = self
                    .json(Route::GetChannel { channel_id: id }, None)
                    .await?;
                self.channels.lock().unwrap().put(id, channel);
                channel
            }
        };
        ensure!(
            channel.is_dm() || (channel.guild_id.is_some() && self.guild_allowed(channel.guild_id)),
            "Discord channel is outside the allowed guilds"
        );
        Ok(channel)
    }

    async fn thread(&self, parent: u64, candidate: u64) -> Result<bool> {
        match self.channel(candidate).await {
            Ok(channel) => {
                ensure!(
                    channel.is_thread() && channel.parent_id.is_some_and(|id| id.0 == parent),
                    "Discord thread does not belong to the requested channel"
                );
                Ok(true)
            }
            Err(error) if discord_status(&error, 404, 10003) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn destination(&self, channel: u64, thread: Option<&str>) -> Result<u64> {
        self.channel(channel).await?;
        let Some(thread) = thread.map(snowflake).transpose()? else {
            return Ok(channel);
        };
        if thread != channel {
            ensure!(
                self.thread(channel, thread).await?,
                "Discord thread no longer exists"
            );
        }
        Ok(thread)
    }

    async fn create_message(&self, channel: u64, body: &Value) -> Result<u64> {
        let result: Created = self
            .json(
                Route::CreateMessage {
                    channel_id: channel,
                },
                Some(body),
            )
            .await?;
        Ok(result.id.0)
    }

    async fn edit_message(&self, channel: u64, message: u64, body: &Value) -> Result<()> {
        self.rest(
            Route::UpdateMessage {
                channel_id: channel,
                message_id: message,
            },
            Some(body),
            true,
        )
        .await?;
        Ok(())
    }

    async fn create_thread(&self, channel: u64, root: u64, name: &str) -> Result<u64> {
        let result: Result<Created> = self
            .json(
                Route::CreateThreadFromMessage {
                    channel_id: channel,
                    message_id: root,
                },
                Some(&json!({"name": name})),
            )
            .await;
        match result {
            Ok(thread) => Ok(thread.id.0),
            // Discord's thread ID is the same as its starter message ID. Recover
            // if another tool call succeeded or its REST response was lost.
            Err(error) if discord_status(&error, 400, 160004) => {
                ensure!(
                    self.thread(channel, root).await?,
                    "could not find existing Discord thread"
                );
                Ok(root)
            }
            Err(error) => Err(error),
        }
    }
}

pub fn read_tools() -> Vec<Value> {
    vec![json!({
        "name": "read_thread_messages",
        "description": "Read recent messages from a Discord channel or thread.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "channel_or_thread_id": {"type": "string", "pattern": "^[1-9][0-9]{0,19}$"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 20}
            },
            "required": ["channel_or_thread_id"],
            "additionalProperties": false
        },
        "annotations": {"readOnlyHint": true}
    })]
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArgs {
    channel_or_thread_id: Snowflake,
    limit: Option<u16>,
}

#[derive(Deserialize)]
struct ReadMessage {
    id: Snowflake,
    author: ReadAuthor,
    content: String,
    timestamp: String,
}

#[derive(Deserialize)]
struct ReadAuthor {
    id: Snowflake,
}

#[async_trait]
impl FenoChatPlugin for Discord {
    fn tools(&self) -> Vec<Value> {
        read_tools()
    }

    async fn call(&self, name: &str, arguments: Value) -> Result<Value> {
        ensure!(name == "read_thread_messages", "unknown Discord read tool");
        let args: ReadArgs = serde_json::from_value(arguments)
            .map_err(|_| anyhow!("invalid read_thread_messages arguments"))?;
        let limit = args.limit.unwrap_or(20);
        ensure!((1..=50).contains(&limit), "limit must be between 1 and 50");
        let channel_id = args.channel_or_thread_id.0;
        self.channel(channel_id).await?;
        let messages: Vec<ReadMessage> = self
            .json(
                Route::GetMessages {
                    after: None,
                    around: None,
                    before: None,
                    channel_id,
                    limit: Some(limit),
                },
                None,
            )
            .await?;
        let messages: Vec<_> = messages
            .into_iter()
            .take(usize::from(limit))
            .map(|message| {
                json!({
                    "message_id": message.id,
                    "actor_id": message.author.id,
                    "content": render::clip(&message.content, 4000),
                    "timestamp": render::clip(&message.timestamp, 64)
                })
            })
            .collect();
        Ok(json!({"messages": messages}))
    }

    async fn start_listener(&self, emitter: ChatInboundEmitter) -> Result<()> {
        let adapter = self.clone();
        tokio::spawn(async move { adapter.listen(emitter).await });
        Ok(())
    }

    async fn upsert_status(&self, req: UpsertStatusArgs) -> Result<UpsertStatusResult> {
        let channel = snowflake(&req.channel_id)?;
        let existing_thread = req.thread_id.as_deref().map(snowflake).transpose()?;
        let old_status = req.status_msg_id.as_deref().map(snowflake).transpose()?;
        let mut body = render::status(&req)?;
        let info = self.channel(channel).await?;
        let thread = if info.can_create_thread() {
            // For a root mention fenod initially uses the triggering message ID as a
            // provisional thread ID. It may or may not be a Discord channel yet.
            if let Some(thread) = existing_thread
                && self.thread(channel, thread).await?
            {
                Some(thread)
            } else {
                None
            }
        } else {
            ensure!(
                info.is_dm() || info.is_thread(),
                "Discord channel cannot host a run thread"
            );
            Some(channel)
        };
        let status = match old_status {
            Some(message) => {
                self.edit_message(channel, message, &body).await?;
                message
            }
            None => {
                render::nonce(&mut body, "status", channel, &req.run_id);
                self.create_message(channel, &body).await?
            }
        };
        let thread = match thread {
            Some(thread) => thread,
            None => {
                self.create_thread(channel, status, &render::thread_name(&req))
                    .await?
            }
        };
        Ok(UpsertStatusResult {
            thread_id: thread.to_string(),
            status_msg_id: status.to_string(),
        })
    }

    async fn prompt_approval(&self, req: PromptApprovalArgs) -> Result<MessageIdResult> {
        let mut body = render::approval(&req)?;
        let channel = self
            .destination(snowflake(&req.channel_id)?, req.thread_id.as_deref())
            .await?;
        render::nonce(&mut body, "approval", channel, &req.approval_id);
        let message = self.create_message(channel, &body).await?;
        Ok(MessageIdResult::new(message.to_string()))
    }

    async fn finish_run(&self, req: FinishRunArgs) -> Result<MessageIdResult> {
        let channel = snowflake(&req.channel_id)?;
        let message = req.status_msg_id.as_deref().map(snowflake).transpose()?;
        let destination = self.destination(channel, req.thread_id.as_deref()).await?;
        let mut body = render::finish(&req);
        if let Some(message) = message
            && let Err(error) = self.edit_message(channel, message, &body).await
            && !discord_status(&error, 404, 10008)
        {
            return Err(error);
        }
        render::nonce(&mut body, "finish", destination, &req.run_id);
        let message = self.create_message(destination, &body).await?;
        Ok(MessageIdResult::new(message.to_string()))
    }

    async fn ack_input(&self, req: AckInputArgs) -> Result<AckResult> {
        let parent = snowflake(&req.channel_id)?;
        let message_id = snowflake(&req.message_id)?;
        let emoji = match req.reaction.as_str() {
            "eyes" => "👀",
            "white_check_mark" => "✅",
            "no_entry" => "⛔",
            _ => anyhow::bail!("unsupported Discord acknowledgment reaction"),
        };
        let channel_id = self
            .reaction_channels
            .lock()
            .unwrap()
            .get(&(parent, message_id))
            .copied()
            .unwrap_or(parent);
        self.channel(channel_id).await?;
        self.rest(
            Route::CreateReaction {
                channel_id,
                emoji: &RequestReactionType::Unicode { name: emoji },
                message_id,
            },
            None,
            true,
        )
        .await?;
        Ok(AckResult::default())
    }
}

#[cfg(test)]
#[path = "../tests/wire/mod.rs"]
mod tests;
