use std::time::Duration;

use feno_plugin_sdk::testing::{StdioHarness, spawn_chat};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle, time::timeout};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path, query_param},
};

use super::*;

const BOT: &str = "18446744073709551614";
const ACTOR: &str = "18446744073709551615";
const RUN: &str = "01JF8Q9M2P7X4R3K8QC25B0V3M";
const APPROVAL: &str = "01JF8Q9M2P7X43P4194PNGBVTX";

async fn mount(
    http: &MockServer,
    verb: &str,
    endpoint: &str,
    response: ResponseTemplate,
    times: u64,
) {
    Mock::given(method(verb))
        .and(path(format!("/api/v10/{endpoint}")))
        .and(header("authorization", "Bot synthetic-discord-bot-token"))
        .respond_with(response)
        .expect(times)
        .mount(http)
        .await;
}

async fn channel_mock(
    http: &MockServer,
    id: &str,
    kind: u8,
    guild: Option<&str>,
    parent: Option<&str>,
) {
    mount(
        http,
        "GET",
        &format!("channels/{id}"),
        ResponseTemplate::new(200)
            .set_body_json(json!({"id": id, "type": kind, "guild_id": guild, "parent_id": parent})),
        1,
    )
    .await;
}

async fn gateway_mock() -> (String, mpsc::Sender<(&'static str, Value)>, JoinHandle<()>) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", server.local_addr().unwrap());
    let resume_url = url.clone();
    let (tx, mut frames) = mpsc::channel::<(&str, Value)>(16);
    let task = tokio::spawn(async move {
        let (socket, _) = server.accept().await.unwrap();
        let mut socket = accept_hdr_async(socket, |req: &Request, res: Response| {
            assert_eq!(req.uri().query(), Some("v=10&encoding=json"));
            Ok(res)
        })
        .await
        .unwrap();
        socket
            .send(Message::text(
                json!({"op": 10, "d": {"heartbeat_interval": 60000}}).to_string(),
            ))
            .await
            .unwrap();
        loop {
            let frame = socket.next().await.unwrap().unwrap();
            let payload: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            if payload["op"] == 2 {
                assert_eq!(payload["d"]["intents"], 512 | 4096 | 32768);
                assert_eq!(payload["d"]["token"], "Bot synthetic-discord-bot-token");
                break;
            }
            assert_eq!(payload["op"], 1);
            socket
                .send(Message::text(r#"{"op":11,"d":null}"#))
                .await
                .unwrap();
        }
        socket.send(Message::text(json!({
            "op": 0, "s": 1, "t": "READY",
            "d": {"session_id": "synthetic", "resume_gateway_url": resume_url, "user": {"id": BOT, "bot": true}}
        }).to_string())).await.unwrap();
        let mut sequence = 1;
        while let Some((name, data)) = frames.recv().await {
            sequence += 1;
            socket
                .send(Message::text(
                    json!({"op": 0, "s": sequence, "t": name, "d": data}).to_string(),
                ))
                .await
                .unwrap();
        }
    });
    (url, tx, task)
}

async fn recv(harness: &mut StdioHarness) -> Value {
    timeout(Duration::from_secs(5), harness.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn rpc(harness: &mut StdioHarness, id: u64, name: &str, args: Value) -> Value {
    harness
        .send(&json!({
            "jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": name, "arguments": args}
        }))
        .await
        .unwrap();
    let response = recv(harness).await;
    assert_eq!(response["id"], id, "{response:#}");
    assert!(response.get("error").is_none(), "{response:#}");
    let result = &response["result"];
    assert_ne!(result["isError"], true, "{response:#}");
    result["structuredContent"].clone()
}

fn status_args() -> Value {
    json!({
        "channel_id": "101", "thread_id": null, "status_msg_id": null, "run_id": RUN,
        "short_code": "0V3M", "agent_id": "agent", "mode": "mutating", "state": "RUNNING",
        "goal": "Refactor *cache*\n safely", "step_current": 2, "step_budget": 10, "active_tool": "`tool`",
        "cache_hit_pct": 87, "show_cancel_button": true
    })
}

fn interaction(id: &str, kind: u8, channel: &str, source: &str, data: Value) -> Value {
    json!({
        "id": id, "type": kind, "application_id": BOT, "token": format!("mock-token-{id}"),
        "guild_id": "91", "channel": {"id": channel}, "message": {"id": source},
        "member": {"nick": "Unauthenticated display name", "user": {"id": ACTOR, "username": "mutable"}},
        "data": data
    })
}

fn notification(
    actor: &str,
    thread: Option<&str>,
    source: &str,
    reply: Option<&str>,
    action: Value,
) -> Value {
    json!({
        "jsonrpc": "2.0", "method": "notifications/feno.chat.inbound",
        "params": {"platform": "discord", "actor_id": actor, "channel_id": "101", "thread_id": thread,
            "source_msg_id": source, "reply_to_msg_id": reply, "action": action}
    })
}

#[tokio::test]
async fn discord_chat_duplex_wire_contract() {
    let http = MockServer::start().await;
    let (ws, gateway, gateway_task) = gateway_mock().await;
    let adapter = Discord::with_client(
        "synthetic-discord-bot-token",
        Some("91"),
        Some(http.address().to_string()),
        Some(ws),
    )
    .unwrap();
    channel_mock(&http, "101", 0, Some("91"), None).await;
    channel_mock(&http, "201", 11, Some("91"), Some("101")).await;
    mount(
        &http,
        "POST",
        "channels/101/messages",
        ResponseTemplate::new(200).set_body_json(json!({"id":"201"})),
        1,
    )
    .await;
    mount(
        &http,
        "POST",
        "channels/101/messages/201/threads",
        ResponseTemplate::new(200).set_body_json(json!({"id":"201"})),
        1,
    )
    .await;
    mount(
        &http,
        "PATCH",
        "channels/101/messages/201",
        ResponseTemplate::new(200),
        2,
    )
    .await;
    mount(
        &http,
        "POST",
        "channels/201/messages",
        ResponseTemplate::new(200).set_body_json(json!({"id":"401"})),
        2,
    )
    .await;
    for emoji in ["%F0%9F%91%80", "%E2%9C%85", "%E2%9B%94"] {
        mount(
            &http,
            "PUT",
            &format!("channels/201/messages/301/reactions/{emoji}/@me"),
            ResponseTemplate::new(204),
            1,
        )
        .await;
    }
    for id in ["501", "502", "503", "504", "505"] {
        Mock::given(method("POST"))
            .and(path(format!(
                "/api/v10/interactions/{id}/mock-token-{id}/callback"
            )))
            .and(|req: &wiremock::Request| !req.headers.contains_key("authorization"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&http)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/api/v10/channels/201/messages"))
        .and(query_param("limit", "50"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
            "id": "301", "author": {"id": ACTOR, "username": "mutable"},
            "content": "Use the old name.", "timestamp": "2026-05-06T14:00:00Z",
            "attachments": [{"url": "https://example.invalid/not-returned"}]
        }])))
        .expect(1)
        .mount(&http)
        .await;

    let mut harness = spawn_chat(adapter);
    harness.initialize().await.unwrap();
    harness
        .send(&json!({"jsonrpc":"2.0", "id":1, "method":"tools/list"}))
        .await
        .unwrap();
    let listed = recv(&mut harness).await;
    let mut expected = feno_plugin_sdk::chat::tools();
    expected.extend(read_tools());
    assert_eq!(listed["id"], 1);
    let listed = listed["result"]["tools"].as_array().unwrap();
    assert_eq!(listed.len(), expected.len());
    assert!(
        expected
            .iter()
            .all(|tool| listed.iter().any(|entry| entry["name"] == tool["name"]))
    );
    let mut status = status_args();
    let binding = rpc(&mut harness, 11, "feno_chat.upsert_status", status.clone()).await;
    assert_eq!(binding, json!({"thread_id":"201", "status_msg_id":"201"}));

    status["thread_id"] = binding["thread_id"].clone();
    status["status_msg_id"] = binding["status_msg_id"].clone();
    status["state"] = json!("WAITING_APPROVAL");
    status["step_current"] = json!(3);
    assert_eq!(
        rpc(&mut harness, 12, "feno_chat.upsert_status", status).await,
        binding
    );

    let diff = format!("+ `````` ``` ```\n- prior\n+ {}", "🧪".repeat(3000));
    let approval = json!({
        "channel_id":"101", "thread_id":"201", "run_id":RUN, "short_code":"0V3M",
        "approval_id":APPROVAL, "agent_id":"agent", "tool_name":"deploy",
        "tool_args_preview":"{\"mode\":\"```\"}", "risk_summary":"@everyone **review**",
        "diff_preview": diff, "mention_actor_ids":[ACTOR, ACTOR]
    });
    assert_eq!(
        rpc(&mut harness, 13, "feno_chat.prompt_approval", approval).await,
        json!({"message_id":"401"})
    );

    gateway.send(("MESSAGE_CREATE", json!({
        "id": "300", "channel_id": "101", "guild_id": "91", "type": 0, "author": {"id": ACTOR},
        "mentions": [{"id": BOT, "bot": true}], "content": format!("<@!{BOT}> refactor cache")
    }))).await.unwrap();
    assert_eq!(
        recv(&mut harness).await,
        notification(
            ACTOR,
            None,
            "300",
            None,
            json!({"kind": "trigger", "agent_id": null, "mode": null, "prompt": "refactor cache"})
        )
    );

    gateway.send(("MESSAGE_CREATE", json!({
        "id": "666", "channel_id": "777", "guild_id": "92", "type": 0, "author": {"id": ACTOR},
        "mentions": [{"id": BOT}], "content": format!("<@{BOT}> blocked")
    }))).await.unwrap();
    gateway.send(("MESSAGE_CREATE", json!({
        "id": "667", "channel_id": "101", "guild_id": "91", "type": 0, "author": {"id": "668", "bot": true},
        "mentions": [{"id": BOT}], "content": format!("<@{BOT}> ignored bot")
    }))).await.unwrap();
    gateway.send(("MESSAGE_CREATE", json!({
        "id":"301", "channel_id":"201", "guild_id":"91", "type":19,
        "author":{"id":ACTOR, "username":"mutable"}, "content":"Use the old name.",
        "message_reference":{"message_id":"401"}, "referenced_message":{"id":"401", "author":{"id": BOT, "bot": true}}
    }))).await.unwrap();
    assert_eq!(
        recv(&mut harness).await,
        notification(
            ACTOR,
            Some("201"),
            "301",
            Some("401"),
            json!({"kind":"thread_message","text":"Use the old name."})
        )
    );

    for (id, reaction) in ["eyes", "white_check_mark", "no_entry"]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            rpc(
                &mut harness,
                20 + id as u64,
                "feno_chat.ack_input",
                json!({"channel_id":"101", "message_id":"301", "reaction":reaction})
            )
            .await,
            json!({"ok":true})
        );
    }

    let mut blocked = interaction(
        "507",
        3,
        "777",
        "401",
        json!({"component_type": 2, "custom_id": format!("feno:approve:{APPROVAL}")}),
    );
    blocked["guild_id"] = json!("92");
    gateway.send(("INTERACTION_CREATE", blocked)).await.unwrap();
    for (id, action, approved) in [("501", "approve", true), ("502", "deny", false)] {
        gateway
            .send((
                "INTERACTION_CREATE",
                interaction(
                    id,
                    3,
                    "201",
                    "401",
                    json!({"component_type":2, "custom_id":format!("feno:{action}:{APPROVAL}")}),
                ),
            ))
            .await
            .unwrap();
        assert_eq!(
            recv(&mut harness).await,
            notification(
                ACTOR,
                Some("201"),
                "401",
                None,
                json!({"kind":"approval_decision", "approval_id":APPROVAL, "approved":approved, "note":null})
            )
        );
    }
    gateway
        .send((
            "INTERACTION_CREATE",
            interaction(
                "503",
                3,
                "201",
                "401",
                json!({"component_type":2, "custom_id":format!("feno:deny_modal:{APPROVAL}")}),
            ),
        ))
        .await
        .unwrap();
    gateway.send(("INTERACTION_CREATE", interaction("504", 5, "201", "401",
        json!({"custom_id":format!("feno:deny_modal:{APPROVAL}"),
            "components":[{"type":18,"component":{"type":4,"custom_id":"note","value":"Wait for review."}}]
        })))).await.unwrap();
    assert_eq!(
        recv(&mut harness).await,
        notification(
            ACTOR,
            Some("201"),
            "401",
            None,
            json!({"kind":"approval_decision", "approval_id":APPROVAL, "approved":false, "note":"Wait for review."})
        )
    );
    gateway
        .send((
            "INTERACTION_CREATE",
            interaction(
                "505",
                3,
                "101",
                "201",
                json!({"component_type":2, "custom_id":format!("feno:cancel:{RUN}")}),
            ),
        ))
        .await
        .unwrap();
    assert_eq!(
        recv(&mut harness).await,
        notification(
            ACTOR,
            None,
            "201",
            None,
            json!({"kind":"cancel_run","run_id":RUN})
        )
    );

    let result = rpc(&mut harness, 31, "feno_chat.finish_run", json!({
        "channel_id":"101", "thread_id":"201", "status_msg_id":"201", "run_id":RUN,
        "short_code":"0V3M", "agent_id":"agent", "state":"COMPLETED", "summary_markdown":"Refactored `cache`."
    })).await;
    assert_eq!(result, json!({"message_id":"401"}));
    harness.send(&json!({
        "jsonrpc":"2.0", "id":32, "method":"tools/call",
        "params":{"name":"read_thread_messages", "arguments":{"channel_or_thread_id":"201", "limit":50}}
    })).await.unwrap();
    gateway
        .send((
            "MESSAGE_CREATE",
            json!({
                "id":"303", "channel_id":"201", "guild_id":"91", "type":0,
                "author":{"id":ACTOR}, "content":"One more detail."
            }),
        ))
        .await
        .unwrap();
    let mut first = recv(&mut harness).await;
    let mut second = recv(&mut harness).await;
    if second["id"] == 32 {
        std::mem::swap(&mut first, &mut second);
    }
    assert_eq!(first["id"], 32, "{first:#}");
    assert_eq!(
        first["result"]["structuredContent"],
        json!({"messages":[{"message_id":"301","actor_id":ACTOR,"content":"Use the old name.","timestamp":"2026-05-06T14:00:00Z"}]})
    );
    assert_eq!(
        second,
        notification(
            ACTOR,
            Some("201"),
            "303",
            None,
            json!({
                "kind":"thread_message", "text":"One more detail."
            })
        )
    );
    harness.shutdown().await.unwrap();
    drop(gateway);
    gateway_task.await.unwrap();

    let requests = http.received_requests().await.unwrap();
    let bodies = |verb, endpoint: &str| -> Vec<Value> {
        requests
            .iter()
            .filter(|req| {
                req.method.as_str() == verb && req.url.path() == format!("/api/v10/{endpoint}")
            })
            .map(|req| req.body_json().unwrap())
            .collect()
    };
    let status = &bodies("POST", "channels/101/messages")[0];
    assert_eq!(
        status["embeds"][0],
        json!({
            "title":"feno [0V3M] agent", "description":"Refactor \\*cache\\*\n safely", "color":0x5865f2,
            "fields":[
                {"name":"State","value":"RUNNING","inline":true},
                {"name":"Step","value":"2 / 10","inline":true},
                {"name":"Cache Hit","value":"87%","inline":true},
                {"name":"Mode","value":"mutating","inline":true},
                {"name":"Active Tool","value":"\\`tool\\`","inline":false}
            ]
        })
    );
    assert_eq!(
        status["components"],
        json!([{"type":1,"components":[{"label":"Cancel Run","style":4,
        "type":2,"custom_id":format!("feno:cancel:{RUN}")}]}])
    );
    assert_eq!(status["allowed_mentions"], json!({"parse":[]}));
    assert_eq!(status["enforce_nonce"], true);
    assert_eq!(status["nonce"].as_str().unwrap().len(), 24);
    assert_eq!(
        bodies("POST", "channels/101/messages/201/threads"),
        [json!({"name":"feno [0V3M] Refactor *cache* safely"})]
    );

    let edits = bodies("PATCH", "channels/101/messages/201");
    assert_eq!(edits[0]["embeds"][0]["color"], 0xfee75c);
    assert_eq!(edits[0]["embeds"][0]["fields"][1]["value"], "3 / 10");
    assert_eq!(edits[1]["embeds"][0]["color"], 0x57f287);
    assert_eq!(edits[1]["embeds"][0]["description"], "Refactored `cache`.");
    assert_eq!(edits[1]["embeds"][0]["fields"][0]["value"], "COMPLETED");
    assert_eq!(edits[1]["components"], json!([]));

    let messages = bodies("POST", "channels/201/messages");
    assert_eq!(messages[1]["embeds"], edits[1]["embeds"]);
    assert_eq!(messages[1]["allowed_mentions"], json!({"parse":[]}));
    let approval = &messages[0];
    assert_eq!(approval["content"], format!("<@{ACTOR}>"));
    assert_eq!(
        approval["allowed_mentions"],
        json!({"parse":[],"users":[ACTOR]})
    );
    assert_eq!(
        approval["embeds"][0]["fields"][3]["value"],
        "@everyone \\*\\*review\\*\\*"
    );
    let diff = approval["embeds"][0]["description"].as_str().unwrap();
    assert!(diff.starts_with("```diff\n+ ``\u{200b}`"));
    assert!(diff.ends_with("\n```"));
    assert!(diff.encode_utf16().count() <= 4096);
    assert_eq!(diff.matches("```").count(), 2);
    let buttons = approval["components"][0]["components"].as_array().unwrap();
    for (button, (action, label, style)) in buttons.iter().zip([
        ("approve", "Approve", 3),
        ("deny", "Deny", 4),
        ("deny_modal", "Deny with Note…", 2),
    ]) {
        assert_eq!(
            *button,
            json!({"type":2,"style":style,"label":label,"custom_id":format!("feno:{action}:{APPROVAL}")})
        );
        assert!(button["custom_id"].as_str().unwrap().len() < 100);
    }
    assert_eq!(buttons.len(), 3);
    assert_eq!(
        bodies("POST", "interactions/503/mock-token-503/callback"),
        [json!({
            "type":9, "data":{"title":"Deny with Note","custom_id":format!("feno:deny_modal:{APPROVAL}"),
                "components":[{"type":18,"label":"Denial note","component":{"type":4,"custom_id":"note",
                    "style":2,"required":true,"min_length":1,"max_length":4000}}]
            }
        })]
    );
    for id in ["501", "502", "504", "505"] {
        assert_eq!(
            bodies(
                "POST",
                &format!("interactions/{id}/mock-token-{id}/callback")
            ),
            [json!({"type":6})]
        );
    }
    assert!(
        requests
            .iter()
            .all(|req| !req.url.path().contains("/777") && !req.url.path().contains("/507"))
    );
    http.verify().await;
}

#[tokio::test]
async fn retries_attached_threads_and_accepts_provisional_origin_message_ids() {
    let http = MockServer::start().await;
    let adapter = Discord::with_client(
        "synthetic-discord-bot-token",
        None,
        Some(http.address().to_string()),
        None,
    )
    .unwrap();
    channel_mock(&http, "101", 0, Some("91"), None).await;
    channel_mock(&http, "201", 11, Some("91"), Some("101")).await;
    mount(
        &http,
        "GET",
        "channels/300",
        ResponseTemplate::new(404).set_body_json(json!({"code":10003,"message":"Unknown Channel"})),
        2,
    )
    .await;
    mount(
        &http,
        "POST",
        "channels/101/messages",
        ResponseTemplate::new(200).set_body_json(json!({"id":"201"})),
        2,
    )
    .await;
    mount(
        &http,
        "POST",
        "channels/101/messages/201/threads",
        ResponseTemplate::new(400).set_body_json(
            json!({"code":160004,"message":"A thread has already been created for this message"}),
        ),
        2,
    )
    .await;
    let mut args = status_args();
    args["thread_id"] = json!("300");
    for _ in 0..2 {
        let result = adapter
            .upsert_status(serde_json::from_value(args.clone()).unwrap())
            .await
            .unwrap();
        assert_eq!(result.thread_id, "201");
        assert_eq!(result.status_msg_id, "201");
    }
    let requests = http.received_requests().await.unwrap();
    let messages: Vec<Value> = requests
        .iter()
        .filter(|r| r.url.path().ends_with("/messages"))
        .map(|r| r.body_json().unwrap())
        .collect();
    assert_eq!(messages[0]["nonce"], messages[1]["nonce"]);
    http.verify().await;
}

#[tokio::test]
async fn rejects_invalid_read_and_disallowed_guilds() {
    let http = MockServer::start().await;
    let adapter = Discord::with_client(
        "synthetic-discord-bot-token",
        Some("91, 93"),
        Some(http.address().to_string()),
        None,
    )
    .unwrap();
    channel_mock(&http, "101", 0, Some("92"), None).await;
    for args in [
        json!({"channel_or_thread_id":"101", "limit":51}),
        json!({"channel_or_thread_id":"101", "limit":0}),
        json!({"channel_or_thread_id":"../101", "limit":50}),
        json!({"channel_or_thread_id":"101", "extra":true}),
        json!({"channel_or_thread_id":"101", "limit":1}),
    ] {
        assert!(adapter.call("read_thread_messages", args).await.is_err());
    }
    assert!(
        adapter
            .upsert_status(serde_json::from_value(status_args()).unwrap())
            .await
            .is_err()
    );
    assert_eq!(http.received_requests().await.unwrap().len(), 1);
    for list in ["", "91,", "non-snowflake", "18446744073709551616"] {
        assert!(Discord::new("synthetic-discord-bot-token", Some(list)).is_err());
    }
    assert!(render::custom_id("approve", &"A".repeat(90)).is_err());
    assert!(render::custom_id("approve", "bad:id").is_err());
    http.verify().await;
}

#[tokio::test]
async fn dm_keeps_status_in_the_conversation() {
    let http = MockServer::start().await;
    let adapter = Discord::with_client(
        "synthetic-discord-bot-token",
        Some("91"),
        Some(http.address().to_string()),
        None,
    )
    .unwrap();
    channel_mock(&http, "101", 1, None, None).await;
    mount(
        &http,
        "POST",
        "channels/101/messages",
        ResponseTemplate::new(200).set_body_json(json!({"id":"201"})),
        1,
    )
    .await;
    let mut args = status_args();
    args["thread_id"] = json!("300");
    args["show_cancel_button"] = json!(false);
    let result = adapter
        .upsert_status(serde_json::from_value(args).unwrap())
        .await
        .unwrap();
    assert_eq!(result.thread_id, "101");
    assert_eq!(result.status_msg_id, "201");
    let requests = http.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    let status: Value = requests[1].body_json().unwrap();
    assert_eq!(status["components"], json!([]));
    http.verify().await;
}

#[test]
fn approval_mentions_fit_discord_message_limit() {
    let actors: Vec<_> = (u64::MAX - 99..=u64::MAX)
        .map(|id| id.to_string())
        .collect();
    let args = PromptApprovalArgs {
        channel_id: "101".into(),
        thread_id: Some("201".into()),
        run_id: RUN.into(),
        short_code: "0V3M".into(),
        approval_id: APPROVAL.into(),
        agent_id: "agent".into(),
        tool_name: "deploy".into(),
        tool_args_preview: "{}".into(),
        risk_summary: "Review this action.".into(),
        diff_preview: None,
        mention_actor_ids: actors,
    };
    let rendered = render::approval(&args).unwrap();
    assert!(rendered["content"].as_str().unwrap().len() <= 2000);
    assert_eq!(
        rendered["allowed_mentions"]["users"]
            .as_array()
            .unwrap()
            .len(),
        83
    );
}
