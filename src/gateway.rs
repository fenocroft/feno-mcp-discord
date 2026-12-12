use std::time::Duration;

use anyhow::{Context, Result, ensure};
use feno_plugin_sdk::chat::{ChatInboundEmitter, InboundChatAction, InboundChatParams};
use futures_util::{StreamExt, stream};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tracing::instrument::WithSubscriber;
use twilight_gateway::{ConfigBuilder, Intents, Message, Shard, ShardId};
use twilight_http::routing::Route;

use crate::{Discord, Snowflake, render};

#[derive(Deserialize)]
struct Dispatch {
    t: String,
    d: Value,
}

#[derive(Deserialize)]
struct User {
    id: Snowflake,
    #[serde(default)]
    bot: bool,
}

#[derive(Deserialize)]
struct MessageRef {
    id: Snowflake,
    author: Option<User>,
}

#[derive(Deserialize)]
struct MessageReference {
    message_id: Option<Snowflake>,
}

#[derive(Deserialize)]
struct IncomingMessage {
    id: Snowflake,
    channel_id: Snowflake,
    guild_id: Option<Snowflake>,
    #[serde(rename = "type")]
    kind: u8,
    webhook_id: Option<Snowflake>,
    author: User,
    #[serde(default)]
    mentions: Vec<User>,
    content: String,
    message_reference: Option<MessageReference>,
    referenced_message: Option<MessageRef>,
}

#[derive(Deserialize)]
struct Interaction {
    id: Snowflake,
    #[serde(rename = "type")]
    kind: u8,
    token: String,
    guild_id: Option<Snowflake>,
    channel_id: Option<Snowflake>,
    channel: Option<InteractionChannel>,
    message: Option<MessageRef>,
    member: Option<Member>,
    user: Option<User>,
    data: Option<InteractionData>,
}

#[derive(Deserialize)]
struct InteractionChannel {
    id: Snowflake,
}

#[derive(Deserialize)]
struct Member {
    user: User,
}

#[derive(Deserialize)]
struct InteractionData {
    custom_id: String,
    component_type: Option<u8>,
    #[serde(default)]
    components: Vec<Value>,
}

fn mention_prompt(text: &str, bot: u64) -> Option<String> {
    ["<@", "<@!"].iter().find_map(|prefix| {
        let mention = format!("{prefix}{bot}>");
        let (before, after) = text.split_once(&mention)?;
        let prompt = format!("{} {}", before.trim_end(), after.trim_start());
        let prompt = prompt.trim();
        (!prompt.is_empty()).then(|| prompt.to_string())
    })
}

fn denial_note(components: &[Value]) -> Option<&str> {
    components
        .iter()
        .flat_map(|component| {
            // Discord currently emits a Label with one component. Support replay
            // of older Action Row modals, too.
            component["component"]
                .as_object()
                .map(|_| &component["component"])
                .into_iter()
                .chain(component["components"].as_array().into_iter().flatten())
        })
        .find(|component| component["type"] == 4 && component["custom_id"] == "note")
        .and_then(|component| component["value"].as_str())
}

impl Discord {
    pub(crate) async fn listen(self, emitter: ChatInboundEmitter) {
        let (messages, message_rx) = mpsc::channel(256);
        let (interactions, interaction_rx) = mpsc::channel(64);
        tokio::select! {
            _ = emitter.closed() => {}
            _ = self.gateway_dispatch(messages, interactions) => {}
            _ = async {
                let mut message_rx = message_rx;
                while let Some((message, bot)) = message_rx.recv().await {
                    if let Err(error) = self.handle_message(message, bot, &emitter).await {
                        tracing::warn!(%error, "Could not relay Discord message");
                    }
                }
            } => {}
            _ = stream::unfold(interaction_rx, |mut rx| async move {
                rx.recv().await.map(|value| (value, rx))
            }).for_each_concurrent(8, |interaction| async {
                if let Err(error) = self.handle_interaction(interaction, &emitter).await {
                    tracing::warn!(%error, "Could not relay Discord interaction");
                }
            }) => {}
        }
    }

    async fn gateway_dispatch(
        &self,
        messages: mpsc::Sender<(IncomingMessage, u64)>,
        interactions: mpsc::Sender<Interaction>,
    ) {
        let intents = Intents::GUILD_MESSAGES | Intents::DIRECT_MESSAGES | Intents::MESSAGE_CONTENT;
        let mut config = ConfigBuilder::new(self.token.to_string(), intents);
        if let Some(url) = &self.gateway_url {
            config = config.proxy_url(url.clone());
        }
        let mut shard = Shard::with_config(ShardId::ONE, config.build());
        let mut bot_id = None;
        while let Some(frame) = shard.next().await {
            let text = match frame {
                Ok(Message::Text(text)) => text,
                Ok(Message::Close(frame)) => {
                    if let Some(frame) = frame {
                        tracing::warn!(code = frame.code, "Discord Gateway closed the connection");
                    }
                    continue;
                }
                // Do not log raw Twilight errors; they can contain a whole frame.
                Err(_) => {
                    tracing::warn!("Discord Gateway receive failed");
                    continue;
                }
            };
            let Ok(dispatch) = serde_json::from_str::<Dispatch>(&text) else {
                continue;
            };
            match dispatch.t.as_str() {
                "READY" => {
                    bot_id = serde_json::from_value::<User>(dispatch.d["user"].clone())
                        .ok()
                        .map(|user| user.id.0);
                }
                "MESSAGE_CREATE" => {
                    if let Some(bot) = bot_id
                        && let Ok(message) = serde_json::from_value::<IncomingMessage>(dispatch.d)
                        && self.guild_allowed(message.guild_id)
                        && !message.author.bot
                        && message.author.id.0 != bot
                        && message.webhook_id.is_none()
                        && matches!(message.kind, 0 | 19)
                        && !message.content.trim().is_empty()
                        && messages.try_send((message, bot)).is_err()
                    {
                        tracing::warn!("Discord message queue full");
                    }
                }
                "INTERACTION_CREATE" => {
                    if let Ok(interaction) = serde_json::from_value::<Interaction>(dispatch.d)
                        && self.guild_allowed(interaction.guild_id)
                        && matches!(interaction.kind, 3 | 5)
                        && interactions.try_send(interaction).is_err()
                    {
                        tracing::warn!("Discord interaction queue full");
                    }
                }
                _ => {}
            }
        }
        tracing::error!("Discord Gateway stopped; check the bot token and Message Content intent");
    }

    async fn location(&self, actual: u64, guild: Option<Snowflake>) -> Result<(u64, Option<u64>)> {
        if guild.is_none() {
            return Ok((actual, Some(actual)));
        }
        let channel = self.channel(actual).await?;
        if channel.is_thread() {
            let parent = channel.parent_id.context("Discord thread has no parent")?;
            Ok((parent.0, Some(actual)))
        } else {
            Ok((actual, None))
        }
    }

    async fn handle_message(
        &self,
        message: IncomingMessage,
        bot: u64,
        emitter: &ChatInboundEmitter,
    ) -> Result<()> {
        let actual = message.channel_id.0;
        let (channel, thread) = self.location(actual, message.guild_id).await?;
        let reply_to = message
            .message_reference
            .and_then(|reference| reference.message_id);
        let quotes_bot = message
            .referenced_message
            .is_some_and(|reference| reference.author.is_some_and(|user| user.id.0 == bot));
        let prompt = if (thread.is_none() || message.guild_id.is_none())
            && message.mentions.iter().any(|user| user.id.0 == bot)
        {
            mention_prompt(&message.content, bot)
        } else {
            None
        };
        let action = if let Some(prompt) = prompt {
            InboundChatAction::Trigger {
                agent_id: None,
                mode: None,
                prompt,
            }
        } else if thread.is_some() || quotes_bot {
            InboundChatAction::ThreadMessage {
                text: message.content,
            }
        } else {
            return Ok(());
        };
        self.remember_reaction_channel(channel, actual, message.id);
        emitter
            .emit(InboundChatParams {
                platform: Some("discord".into()),
                actor_id: message.author.id.into(),
                channel_id: channel.to_string(),
                thread_id: thread.map(|id| id.to_string()),
                source_msg_id: message.id.into(),
                reply_to_msg_id: reply_to.map(String::from),
                action,
            })
            .await
    }

    async fn handle_interaction(
        &self,
        interaction: Interaction,
        emitter: &ChatInboundEmitter,
    ) -> Result<()> {
        let Some(data) = interaction.data else {
            return Ok(());
        };
        let Some((action, id)) = data
            .custom_id
            .strip_prefix("feno:")
            .and_then(|id| id.split_once(':'))
        else {
            return Ok(());
        };
        let Some(user) = interaction
            .member
            .map(|member| member.user)
            .or(interaction.user)
        else {
            return Ok(());
        };
        if user.bot
            || render::custom_id(action, id).is_err()
            || (interaction.kind == 3 && data.component_type != Some(2))
        {
            return Ok(());
        }
        let source = interaction.message.map(|message| message.id);
        let Some(actual) = interaction
            .channel_id
            .or(interaction.channel.map(|channel| channel.id))
        else {
            return Ok(());
        };
        let outcome = match (interaction.kind, action) {
            (3, "deny_modal") => {
                let body = json!({
                    "type": 9,
                    "data": {
                        "custom_id": render::custom_id("deny_modal", id)?,
                        "title": "Deny with Note",
                        "components": [{
                            "type": 18,
                            "label": "Denial note",
                            "component": {
                                "type": 4, "custom_id": "note", "style": 2,
                                "required": true, "min_length": 1, "max_length": 4000
                            }
                        }]
                    }
                });
                return self
                    .respond(interaction.id, &interaction.token, &body)
                    .await;
            }
            (3, "cancel") => InboundChatAction::CancelRun {
                run_id: id.to_owned(),
            },
            (3, "approve" | "deny") => InboundChatAction::ApprovalDecision {
                approval_id: id.to_owned(),
                approved: action == "approve",
                note: None,
            },
            (5, "deny_modal") => {
                let note =
                    denial_note(&data.components).context("Discord modal is missing its note")?;
                InboundChatAction::ApprovalDecision {
                    approval_id: id.to_owned(),
                    approved: false,
                    note: Some(render::clip(note, 4000).to_owned()),
                }
            }
            _ => return Ok(()),
        };
        // Acknowledge Discord before resolving channel metadata and relaying to fenod.
        self.respond(interaction.id, &interaction.token, &json!({"type": 6}))
            .await?;
        let (channel, thread) = self.location(actual.0, interaction.guild_id).await?;
        let message = source.unwrap_or(interaction.id);
        self.remember_reaction_channel(channel, actual.0, message);
        emitter
            .emit(InboundChatParams {
                platform: Some("discord".into()),
                actor_id: user.id.into(),
                channel_id: channel.to_string(),
                thread_id: thread.map(|id| id.to_string()),
                source_msg_id: message.into(),
                reply_to_msg_id: None,
                action: outcome,
            })
            .await
    }

    fn remember_reaction_channel(&self, parent: u64, actual: u64, message: Snowflake) {
        if parent != actual {
            self.reaction_channels
                .lock()
                .unwrap()
                .put((parent, message.0), actual);
        }
    }

    async fn respond(&self, id: Snowflake, token: &str, body: &Value) -> Result<()> {
        ensure!(
            !token.is_empty()
                && token.len() <= 1024
                && token
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_.=+".contains(&c)),
            "invalid Discord interaction token"
        );
        // Twilight includes the request path in its tracing span; for this route
        // the path contains the short-lived interaction credential.
        let callback = self
            .rest(
                Route::InteractionCallback {
                    interaction_id: id.0,
                    interaction_token: token,
                    with_response: false,
                },
                Some(body),
                false,
            )
            .with_subscriber(tracing::Dispatch::none());
        tokio::time::timeout(Duration::from_millis(2500), callback)
            .await
            .context("Discord interaction callback timed out")??;
        Ok(())
    }
}
