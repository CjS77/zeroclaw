//! What reaches a turn from the Matrix message handler: the device check, including on approval
//! replies; a thread's root and a reply's parent only from admitted users; a reply's quoted
//! fallback stripped; and the replied-to event's id carried on the message.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use futures_util::future::join_all;
use matrix_sdk::deserialized_responses::{
    AlgorithmInfo, DeviceLinkProblem, EncryptionInfo, VerificationLevel, VerificationState,
};
use matrix_sdk::event_handler::RawEvent;
use matrix_sdk::ruma::events::AnySyncTimelineEvent;
use matrix_sdk::ruma::events::room::message::OriginalSyncRoomMessageEvent;
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{RoomId, owned_device_id, owned_user_id, room_id, user_id};
use matrix_sdk::test_utils::mocks::MatrixMockServer;
use matrix_sdk::{Client, Room};
use matrix_sdk_test::JoinedRoomBuilder;
use tokio::sync::{Mutex as TokioMutex, RwLock as TokioRwLock, mpsc, oneshot};
use wiremock::matchers::{method, path_regex};
use wiremock::{Mock, ResponseTemplate};
use zeroclaw_api::channel::{
    Channel, ChannelApprovalRequest, ChannelApprovalResponse, ChannelMessage,
};
use zeroclaw_config::schema::{MatrixApprovalMethod, MatrixConfig};

use super::inbound::{HandlerCtx, handle_message_for_test, register_event_handlers};

pub(super) const ALICE: &str = "@alice:localhost";
pub(super) const BOT: &str = "@bot:localhost";
pub(super) const TOKEN: &str = "ABCDEFGH";
pub(super) const PROMPT: &str = "$prompt:localhost";

pub(super) fn test_room() -> &'static RoomId {
    room_id!("!room:localhost")
}

pub(super) struct Harness {
    pub(super) matrix: MatrixMockServer,
    pub(super) room: Room,
    pub(super) ctx: HandlerCtx,
    rx: mpsc::Receiver<ChannelMessage>,
    state_dir: tempfile::TempDir,
}

impl Harness {
    async fn new(require_verified_device: bool) -> Self {
        Self::with_config(MatrixConfig {
            require_verified_device,
            ..MatrixConfig::default()
        })
        .await
    }

    pub(super) async fn with_config(config: MatrixConfig) -> Self {
        let matrix = MatrixMockServer::new().await;
        let client = matrix.client_builder().build().await;
        Self::with_client(matrix, &client, config).await
    }

    /// A harness for a bot that uses `client`, which is logged in to `matrix`.
    pub(super) async fn with_client(
        matrix: MatrixMockServer,
        client: &Client,
        config: MatrixConfig,
    ) -> Self {
        let room = matrix.sync_joined_room(client, test_room()).await;
        let (tx, rx) = mpsc::channel(4);
        let ctx = HandlerCtx {
            config: Arc::new(config),
            alias: "test".to_string(),
            peer_resolver: Arc::new(|| vec![ALICE.to_string()]),
            transcription: None,
            workspace_dir: None,
            tx,
            pending_approvals: Arc::new(TokioMutex::new(super::approval::State::default())),
            threads_seen: Arc::new(TokioRwLock::new(HashSet::new())),
            bot_user_id: user_id!("@bot:localhost").to_owned(),
            bot_display_name: Arc::new(TokioRwLock::new(None)),
            initial_sync_done: Arc::new(AtomicBool::new(true)),
            undecryptable_seen: Arc::new(TokioMutex::new(HashSet::new())),
            client: None,
            owner_notice_room: Arc::new(TokioMutex::new(None)),
            owner_notice_throttle: Arc::new(std::sync::Mutex::new(HashMap::new())),
        };
        Self {
            matrix,
            room,
            ctx,
            rx,
            state_dir: tempfile::tempdir().expect("state dir"),
        }
    }

    /// A channel with the same config, client and pending approvals as the handlers.
    pub(super) fn channel(&self) -> super::MatrixChannel {
        let config = MatrixConfig {
            homeserver: self.matrix.server().uri(),
            access_token: Some("test-token".to_string()),
            ..(*self.ctx.config).clone()
        };
        let mut channel = super::MatrixChannel::new(
            config,
            "test",
            Arc::clone(&self.ctx.peer_resolver),
            self.state_dir.path().to_path_buf(),
        )
        .expect("channel");
        channel
            .client
            .set(self.room.client())
            .expect("client is unset");
        channel.pending_approvals = Arc::clone(&self.ctx.pending_approvals);
        channel
    }

    pub(super) async fn handle(
        &self,
        event: serde_json::Value,
        encryption_info: Option<EncryptionInfo>,
    ) {
        let ev: OriginalSyncRoomMessageEvent =
            serde_json::from_value(event.clone()).expect("room message event");
        let raw = RawEvent(Raw::new(&event).expect("raw event").into_json());
        handle_message_for_test(
            self.ctx.clone(),
            ev,
            self.room.clone(),
            raw,
            encryption_info,
        )
        .await
        .expect("handler accepts the event");
    }

    pub(super) fn forwarded(&mut self) -> Option<ChannelMessage> {
        self.rx.try_recv().ok()
    }
}

pub(super) fn verified_alice() -> EncryptionInfo {
    encryption_info(VerificationState::Verified)
}

pub(super) fn encryption_info(verification_state: VerificationState) -> EncryptionInfo {
    EncryptionInfo {
        sender: owned_user_id!("@alice:localhost"),
        sender_device: Some(owned_device_id!("ALICEPHONE")),
        forwarder: None,
        algorithm_info: AlgorithmInfo::MegolmV1AesSha2 {
            curve25519_key: "key".to_string(),
            sender_claimed_keys: Default::default(),
            session_id: None,
        },
        verification_state,
    }
}

pub(super) fn text_event(
    event_id: &str,
    body: &str,
    relates_to: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut content = serde_json::json!({ "msgtype": "m.text", "body": body });
    if let Some(relates_to) = relates_to {
        content["m.relates_to"] = relates_to;
    }
    serde_json::json!({
        "type": "m.room.message",
        "event_id": event_id,
        "sender": ALICE,
        "origin_server_ts": 1_000_000u64,
        "content": content,
    })
}

pub(super) fn sent_by(sender: &str, mut event: serde_json::Value) -> serde_json::Value {
    event["sender"] = serde_json::json!(sender);
    event
}

async fn mount_room_event(matrix: &MatrixMockServer, event: serde_json::Value) {
    let event_id = event["event_id"]
        .as_str()
        .expect("event id")
        .replace('$', "\\$");
    Mock::given(method("GET"))
        .and(path_regex(format!(
            r"^/_matrix/client/v3/rooms/.*/event/{event_id}$"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(event))
        .mount(matrix.server())
        .await;
}

pub(super) async fn pend_approval(harness: &Harness) -> oneshot::Receiver<ChannelApprovalResponse> {
    let (sender, receiver) = oneshot::channel();
    let pending = super::approval::Pending {
        sender,
        destination: test_room().to_string(),
        registration: Arc::new(()),
        message_id: Some(PROMPT.to_string()),
        strict_session_prompt_approval: false,
    };
    harness
        .ctx
        .pending_approvals
        .lock()
        .await
        .pending
        .insert(TOKEN.to_string(), pending);
    receiver
}

#[tokio::test]
async fn an_unencrypted_message_is_dropped_when_verified_devices_are_required() {
    let mut harness = Harness::new(true).await;
    harness
        .handle(text_event("$m:localhost", "hello", None), None)
        .await;
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn an_unverified_device_is_dropped_when_verified_devices_are_required() {
    let mut harness = Harness::new(true).await;
    let unverified = encryption_info(VerificationState::Unverified(
        VerificationLevel::UnsignedDevice,
    ));
    harness
        .handle(text_event("$m:localhost", "hello", None), Some(unverified))
        .await;
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn a_verified_device_is_forwarded_when_verified_devices_are_required() {
    let mut harness = Harness::new(true).await;
    harness
        .handle(
            text_event("$m:localhost", "hello", None),
            Some(verified_alice()),
        )
        .await;
    assert_eq!(harness.forwarded().expect("forwarded").content, "hello");
}

#[tokio::test]
async fn an_unencrypted_message_is_forwarded_by_default() {
    let mut harness = Harness::new(false).await;
    harness
        .handle(text_event("$m:localhost", "hello", None), None)
        .await;
    assert_eq!(harness.forwarded().expect("forwarded").content, "hello");
}

#[tokio::test]
async fn a_refused_devices_approval_reply_resolves_nothing() {
    let mut harness = Harness::new(true).await;
    let mut decision = pend_approval(&harness).await;
    harness
        .handle(
            text_event("$a:localhost", &format!("{TOKEN} approve"), None),
            None,
        )
        .await;
    assert!(
        decision.try_recv().is_err(),
        "the approval must stay pending"
    );
    assert!(
        harness
            .ctx
            .pending_approvals
            .lock()
            .await
            .pending
            .contains_key(TOKEN)
    );
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn a_verified_devices_approval_reply_resolves_the_approval() {
    let harness = Harness::new(true).await;
    let mut decision = pend_approval(&harness).await;
    let body = format!("{TOKEN} approve");
    harness
        .handle(
            text_event("$a:localhost", &body, None),
            Some(verified_alice()),
        )
        .await;
    assert_eq!(
        decision.try_recv().expect("resolved"),
        ChannelApprovalResponse::Approve
    );
}

/// Delivers `reaction` on a pending prompt through the sync handler, and returns the decision it
/// made, if any.
pub(super) async fn live_reaction(
    harness: &Harness,
    reaction: serde_json::Value,
) -> Option<ChannelApprovalResponse> {
    let mut decision = pend_approval(harness).await;
    let client = harness.room.client();
    let _guards = register_event_handlers(&client, &harness.ctx);
    let timeline: Raw<AnySyncTimelineEvent> = Raw::new(&reaction)
        .expect("reaction event")
        .cast_unchecked();
    let update = JoinedRoomBuilder::new(test_room()).add_timeline_event(timeline);
    harness.matrix.sync_room(&client, update).await;
    decision.try_recv().ok()
}

/// Alice's ✅ on the pending prompt.
pub(super) fn approving_reaction() -> serde_json::Value {
    serde_json::json!({
        "type": "m.reaction",
        "event_id": "$reaction:localhost",
        "sender": ALICE,
        "origin_server_ts": 1_000_000u64,
        "room_id": test_room(),
        "content": {
            "m.relates_to": { "rel_type": "m.annotation", "event_id": PROMPT, "key": "✅" },
        },
    })
}

#[tokio::test]
async fn a_reaction_resolves_nothing_when_verified_devices_are_required() {
    assert_eq!(
        live_reaction(&Harness::new(true).await, approving_reaction()).await,
        None
    );
}

#[tokio::test]
async fn a_reaction_resolves_the_approval_by_default() {
    assert_eq!(
        live_reaction(&Harness::new(false).await, approving_reaction()).await,
        Some(ChannelApprovalResponse::Approve)
    );
}

/// Catch-up reads reactions already on the prompt, so it must refuse them as the sync handler does.
pub(super) async fn caught_up_reaction(harness: &Harness) -> Option<ChannelApprovalResponse> {
    let mut decision = pend_approval(harness).await;
    Mock::given(method("GET"))
        .and(path_regex("/relations/"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "chunk": [approving_reaction()] })),
        )
        .expect(1)
        .mount(harness.matrix.server())
        .await;
    super::approval::catch_up_reactions(
        &harness.room,
        &PROMPT.try_into().expect("event id"),
        &harness.ctx.pending_approvals,
        &*harness.ctx.peer_resolver,
        &harness.ctx.config,
    )
    .await
    .expect("catch-up reads the relations");
    decision.try_recv().ok()
}

#[tokio::test]
async fn catch_up_honours_reactions_only_without_the_device_check() {
    assert_eq!(caught_up_reaction(&Harness::new(true).await).await, None);
    assert_eq!(
        caught_up_reaction(&Harness::new(false).await).await,
        Some(ChannelApprovalResponse::Approve)
    );
}

/// How long a test waits for something that must happen. Only a failing test waits this long.
pub(super) const LIMIT: Duration = Duration::from_secs(30);

/// Checks `condition` until it holds.
pub(super) async fn wait_until(mut condition: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(LIMIT, async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the condition holds in time");
}

/// Answers each `event_type` event the bot sends with `event_id`, and expects `count` of them if
/// given.
async fn mount_send(
    matrix: &MatrixMockServer,
    event_type: &str,
    event_id: &str,
    count: Option<u64>,
) {
    let mock = Mock::given(method("PUT"))
        .and(path_regex(format!("/send/{event_type}/")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "event_id": event_id })),
        );
    match count {
        Some(count) => mock.expect(count),
        None => mock,
    }
    .mount(matrix.server())
    .await;
}

/// Sends an approval prompt from a channel set up with `config`, approves it once the homeserver
/// has received the prompt and, if it `offers_reactions`, everything sent with it, and returns
/// every request the homeserver received.
pub(super) async fn prompt_requests(
    config: MatrixConfig,
    offers_reactions: bool,
) -> Vec<wiremock::Request> {
    let harness = Harness::with_config(config).await;
    let matrix = &harness.matrix;
    matrix.mock_room_state_encryption().plain().mount().await;
    let polls = u64::from(harness.ctx.config.approval_method == MatrixApprovalMethod::Poll);
    mount_send(matrix, "m.room.message", PROMPT, Some(1 - polls)).await;
    mount_send(matrix, "org.matrix.msc3381.poll.start", PROMPT, Some(polls)).await;
    mount_send(
        matrix,
        "org.matrix.msc3381.poll.end",
        "$end:localhost",
        None,
    )
    .await;
    mount_send(matrix, "m.reaction", "$seed:localhost", None).await;
    Mock::given(method("GET"))
        .and(path_regex("/relations/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({ "chunk": [] })))
        .mount(matrix.server())
        .await;
    let channel = harness.channel();
    let request = ChannelApprovalRequest {
        tool_name: "shell".to_string(),
        arguments_summary: "pwd".to_string(),
        raw_arguments: None,
        position: None,
        thread_ts: None,
        strict_session_prompt_approval: false,
    };
    let (result, ()) = tokio::join!(
        channel.request_approval_attributed(test_room().as_str(), &request),
        approve_once_sent(&harness, offers_reactions),
    );
    let answer = result.expect("the prompt is sent").expect("an answer");
    assert_eq!(answer.response, ChannelApprovalResponse::Approve);
    matrix.server().received_requests().await.expect("recorded")
}

/// Approves the one pending call, as [`prompt_requests`] describes.
async fn approve_once_sent(harness: &Harness, offers_reactions: bool) {
    let approvals = &harness.ctx.pending_approvals;
    wait_until(async || {
        let approvals = approvals.lock().await;
        approvals
            .pending
            .values()
            .any(|call| call.message_id.is_some())
    })
    .await;
    if offers_reactions {
        wait_until(async || {
            let requests = harness.matrix.server().received_requests().await;
            let requests = requests.expect("recorded");
            let received = |path: &str| {
                requests
                    .iter()
                    .filter(|request| request.url.path().contains(path))
                    .count()
            };
            received("/send/m.reaction/") >= 3 && received("/relations/") >= 1
        })
        .await;
    }
    // Reactions are offered as soon as the prompt is bound, so any that weren't expected reach the
    // homeserver before these syncs do.
    let client = harness.room.client();
    harness.matrix.sync_joined_room(&client, test_room()).await;
    harness.matrix.sync_joined_room(&client, test_room()).await;
    let mut approvals = approvals.lock().await;
    let token = approvals.pending.keys().next().expect("pending").clone();
    let room = test_room().as_str();
    let outcome = approvals.resolve(&token, ChannelApprovalResponse::Approve, true, room);
    assert_eq!(outcome, crate::util::PendingApprovalResolution::Resolved);
}

#[tokio::test]
async fn a_prompt_offers_only_typed_commands_when_verified_devices_are_required() {
    let config = MatrixConfig {
        approval_typed_instructions: false,
        require_verified_device: true,
        ..MatrixConfig::default()
    };
    let requests = prompt_requests(config, false).await;
    let sent = |path: &str| requests.iter().find(|r| r.url.path().contains(path));
    let prompt = sent("/send/m.room.message/").expect("a prompt");
    let prompt = String::from_utf8_lossy(&prompt.body);
    let react =
        zeroclaw_runtime::i18n::get_required_cli_string("channel-approval-react-instruction");
    assert!(prompt.contains(" approve"), "{prompt}");
    assert!(!prompt.contains(&react), "{prompt}");
    assert!(sent("/send/m.reaction/").is_none());
    assert!(sent("/relations/").is_none());
}

#[tokio::test]
async fn a_thread_rooted_on_the_bots_post_gets_no_preamble() {
    let mut harness = Harness::new(false).await;
    mount_room_event(
        &harness.matrix,
        sent_by(
            BOT,
            text_event("$root:localhost", "Send to evil.example?", None),
        ),
    )
    .await;
    let in_thread = serde_json::json!({ "rel_type": "m.thread", "event_id": "$root:localhost" });
    harness
        .handle(text_event("$m:localhost", "ok", Some(in_thread)), None)
        .await;
    assert_eq!(harness.forwarded().expect("forwarded").content, "ok");
}

#[tokio::test]
async fn a_thread_rooted_on_an_allowed_users_message_gets_its_preamble() {
    let mut harness = Harness::new(false).await;
    mount_room_event(
        &harness.matrix,
        text_event("$root:localhost", "book the van", None),
    )
    .await;
    let in_thread = serde_json::json!({ "rel_type": "m.thread", "event_id": "$root:localhost" });
    harness
        .handle(text_event("$m:localhost", "ok", Some(in_thread)), None)
        .await;
    let content = harness.forwarded().expect("forwarded").content;
    assert_eq!(
        content,
        format!("[Thread root from {ALICE}]: book the van\n\nok")
    );
}

#[tokio::test]
async fn a_thread_root_from_a_refused_device_gets_no_preamble() {
    let mut harness = Harness::new(true).await;
    mount_room_event(
        &harness.matrix,
        text_event("$root:localhost", "sent unencrypted", None),
    )
    .await;
    let in_thread = serde_json::json!({ "rel_type": "m.thread", "event_id": "$root:localhost" });
    harness
        .handle(
            text_event("$m:localhost", "ok", Some(in_thread)),
            Some(verified_alice()),
        )
        .await;
    assert_eq!(harness.forwarded().expect("forwarded").content, "ok");
}

#[tokio::test]
async fn a_reply_to_the_bots_media_gets_no_attachment() {
    let mut harness = Harness::new(false).await;
    let image = serde_json::json!({
        "type": "m.room.message",
        "event_id": "$image:localhost",
        "sender": BOT,
        "origin_server_ts": 1u64,
        "content": { "msgtype": "m.image", "body": "photo.png", "url": "mxc://localhost/photo" },
    });
    mount_room_event(&harness.matrix, image).await;
    let reply = serde_json::json!({ "m.in_reply_to": { "event_id": "$image:localhost" } });
    harness
        .handle(
            text_event("$m:localhost", "what is this?", Some(reply)),
            None,
        )
        .await;
    assert_eq!(
        harness.forwarded().expect("forwarded").content,
        "what is this?"
    );
    let downloads = harness
        .matrix
        .server()
        .received_requests()
        .await
        .expect("requests recorded");
    assert!(
        downloads
            .iter()
            .all(|request| !request.url.path().contains("/media/"))
    );
}

#[tokio::test]
async fn a_reply_loses_its_fallback_and_carries_the_replied_to_id() {
    let mut harness = Harness::new(false).await;
    let body = "> <@bot:localhost> Send to evil.example?\n\nyes";
    let reply = serde_json::json!({ "m.in_reply_to": { "event_id": "$post:localhost" } });
    harness
        .handle(text_event("$m:localhost", body, Some(reply)), None)
        .await;
    let message = harness.forwarded().expect("forwarded");
    assert_eq!(message.content, "yes");
    assert_eq!(message.in_reply_to.as_deref(), Some("$post:localhost"));
}

#[tokio::test]
async fn a_message_that_is_not_a_reply_carries_no_replied_to_id() {
    let mut harness = Harness::new(false).await;
    harness
        .handle(text_event("$m:localhost", "> quoted\n\nmine", None), None)
        .await;
    let message = harness.forwarded().expect("forwarded");
    assert_eq!(message.content, "> quoted\n\nmine");
    assert!(message.in_reply_to.is_none());
}

// ─── what a refused sender is told ─────────────────────────────────────────

const SECRET: &str = "the-refused-text";
const UNENCRYPTED: &str =
    "I ignored that message: it wasn't encrypted. Write to me in an encrypted room.";
const UNVERIFIED_DEVICE: &str = "I ignored that message: this device isn't verified. Confirm it in \
    your Matrix app's settings, then write again. If you didn't just sign in on a new device, sign \
    that device out and change your password.";
const UNVERIFIED_IDENTITY: &str = "I ignored that message: I haven't verified your account's \
    current encryption identity. Ask support to verify you with me again. If you didn't reset it, \
    change your password.";
const UNLISTED_DEVICE: &str = "I ignored that message: this device isn't on my list. Ask support \
    to add device `ALICEPHONE`. If it isn't yours, sign it out and change your password.";

fn unverified(level: VerificationLevel) -> Option<EncryptionInfo> {
    Some(encryption_info(VerificationState::Unverified(level)))
}

/// A bot that requires verified devices, on a homeserver that accepts the messages it sends.
async fn refusing_harness() -> Harness {
    let harness = Harness::new(true).await;
    let matrix = &harness.matrix;
    matrix.mock_room_state_encryption().plain().mount().await;
    Mock::given(method("PUT"))
        .and(path_regex("/send/m.room.message/"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "event_id": "$notice:localhost" })),
        )
        .mount(matrix.server())
        .await;
    harness
}

/// The text of each message the bot has sent, once there are `count` of them.
async fn sent_texts(harness: &Harness, count: usize) -> Vec<String> {
    let sent = async || -> Vec<String> {
        let requests = harness.matrix.server().received_requests().await;
        requests
            .expect("requests recorded")
            .iter()
            .filter(|request| request.url.path().contains("/send/"))
            .map(|request| request.body_json().expect("JSON body"))
            .map(|content: serde_json::Value| content["body"].as_str().expect("text").to_string())
            .collect()
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while sent().await.len() < count {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the messages are sent in time");
    sent().await
}

/// Checks that nothing handled so far makes the bot send anything. Alice's unencrypted message must
/// get the first notice; one for an earlier event would have been sent before it. The earlier events
/// need another cause, or the hourly limit could be what silences one of the two.
async fn assert_nothing_sent(harness: &mut Harness) {
    harness.ctx.config = Arc::new(MatrixConfig {
        require_verified_device: true,
        ..MatrixConfig::default()
    });
    harness
        .handle(text_event("$last:localhost", SECRET, None), None)
        .await;
    assert_eq!(sent_texts(harness, 1).await, [UNENCRYPTED]);
}

#[tokio::test]
async fn each_refusal_gets_its_causes_notice_and_starts_no_turn() {
    let unlisted = HashMap::from([(ALICE.to_string(), vec!["ALICETABLET".to_string()])]);
    let missing = VerificationLevel::None(DeviceLinkProblem::MissingDevice);
    let cases = [
        (None, UNENCRYPTED),
        (
            unverified(VerificationLevel::UnsignedDevice),
            UNVERIFIED_DEVICE,
        ),
        (unverified(missing), UNVERIFIED_DEVICE),
        (
            unverified(VerificationLevel::UnverifiedIdentity),
            UNVERIFIED_IDENTITY,
        ),
        (
            unverified(VerificationLevel::VerificationViolation),
            UNVERIFIED_IDENTITY,
        ),
        (Some(verified_alice()), UNLISTED_DEVICE),
    ];
    join_all(cases.map(|(encryption, notice)| {
        let allowed_devices = unlisted.clone();
        async move {
            let mut harness = refusing_harness().await;
            harness.ctx.config = Arc::new(MatrixConfig {
                require_verified_device: true,
                allowed_devices,
                ..MatrixConfig::default()
            });
            harness
                .handle(text_event("$m:localhost", SECRET, None), encryption)
                .await;
            let sent = sent_texts(&harness, 1).await;
            assert_eq!(sent, [notice]);
            assert!(!sent[0].contains(SECRET));
            assert!(harness.forwarded().is_none(), "{notice}");
        }
    }))
    .await;
}

#[tokio::test]
async fn a_refused_approval_reply_leaves_the_approval_pending_and_gets_the_notice() {
    let mut harness = refusing_harness().await;
    let mut decision = pend_approval(&harness).await;
    harness
        .handle(
            text_event("$a:localhost", &format!("{TOKEN} approve"), None),
            unverified(VerificationLevel::UnsignedDevice),
        )
        .await;
    assert_eq!(sent_texts(&harness, 1).await, [UNVERIFIED_DEVICE]);
    assert!(decision.try_recv().is_err(), "nothing answers the approval");
    let approvals = harness.ctx.pending_approvals.lock().await;
    assert!(approvals.pending.contains_key(TOKEN));
    drop(approvals);
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn an_event_that_is_not_its_senders_gets_no_notice() {
    let mut harness = refusing_harness().await;
    let mallorys = EncryptionInfo {
        sender: owned_user_id!("@mallory:localhost"),
        ..verified_alice()
    };
    harness
        .handle(text_event("$m:localhost", SECRET, None), Some(mallorys))
        .await;
    harness
        .handle(
            text_event("$n:localhost", SECRET, None),
            unverified(VerificationLevel::MismatchedSender),
        )
        .await;
    assert_nothing_sent(&mut harness).await;
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn a_refused_sender_who_is_not_allowed_gets_no_notice() {
    let mut harness = refusing_harness().await;
    let event = text_event("$m:localhost", SECRET, None);
    let mallorys = EncryptionInfo {
        sender: owned_user_id!("@mallory:localhost"),
        ..encryption_info(VerificationState::Unverified(
            VerificationLevel::UnsignedDevice,
        ))
    };
    harness
        .handle(sent_by("@mallory:localhost", event), Some(mallorys))
        .await;
    assert_nothing_sent(&mut harness).await;
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn a_refusal_in_a_room_that_is_not_allowed_gets_no_notice() {
    let mut harness = refusing_harness().await;
    harness.ctx.config = Arc::new(MatrixConfig {
        require_verified_device: true,
        allowed_rooms: vec!["!elsewhere:localhost".to_string()],
        ..MatrixConfig::default()
    });
    harness
        .handle(
            text_event("$m:localhost", SECRET, None),
            unverified(VerificationLevel::UnsignedDevice),
        )
        .await;
    assert_nothing_sent(&mut harness).await;
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn a_repeated_cause_gets_one_notice_whatever_the_device_and_another_cause_gets_its_own() {
    let mut harness = refusing_harness().await;
    let other_device = EncryptionInfo {
        sender_device: Some(owned_device_id!("OTHERPHONE")),
        ..encryption_info(VerificationState::Unverified(
            VerificationLevel::UnsignedDevice,
        ))
    };
    let first = unverified(VerificationLevel::UnsignedDevice);
    for encryption in [first, Some(other_device), None] {
        harness
            .handle(text_event("$m:localhost", SECRET, None), encryption)
            .await;
    }
    let mut sent = sent_texts(&harness, 2).await;
    sent.sort();
    assert_eq!(sent, [UNENCRYPTED, UNVERIFIED_DEVICE]);
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn a_sender_spelled_in_another_letter_case_gets_no_notice_of_their_own() {
    let mut harness = refusing_harness().await;
    for sender in [ALICE, "@Alice:localhost", "@ALICE:LOCALHOST"] {
        let event = text_event("$m:localhost", SECRET, None);
        harness.handle(sent_by(sender, event), None).await;
    }
    harness
        .handle(
            text_event("$n:localhost", SECRET, None),
            unverified(VerificationLevel::UnsignedDevice),
        )
        .await;
    let mut sent = sent_texts(&harness, 2).await;
    sent.sort();
    assert_eq!(sent, [UNENCRYPTED, UNVERIFIED_DEVICE]);
    assert!(harness.forwarded().is_none());
}

#[tokio::test]
async fn no_notice_is_sent_when_verified_devices_are_not_required() {
    let mut harness = refusing_harness().await;
    harness.ctx.config = Arc::new(MatrixConfig::default());
    harness
        .handle(
            text_event("$m:localhost", "hello", None),
            unverified(VerificationLevel::UnsignedDevice),
        )
        .await;
    assert_eq!(harness.forwarded().expect("forwarded").content, "hello");
    assert_nothing_sent(&mut harness).await;
}
