//! What an approval poll shows, which votes answer its call, and when the poll is closed.

use std::{
    collections::HashSet,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::{StreamExt, future::join_all, stream};
use matrix_sdk::{
    deserialized_responses::{VerificationLevel, VerificationState},
    ruma::{
        DeviceId, UserId, device_id,
        events::{AnySyncTimelineEvent, poll::unstable_response::UnstablePollResponseEventContent},
        owned_user_id, room_id,
        serde::Raw,
        user_id,
    },
    test_utils::mocks::{AnyRoomBuilder, MatrixMockServer},
};
use matrix_sdk_test::{JoinedRoomBuilder, LeftRoomBuilder, event_factory::EventFactory};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use wiremock::{
    Mock, Request, ResponseTemplate,
    matchers::{method, path_regex},
};
use zeroclaw_api::channel::{
    ApprovalPosition, ApprovalSource, AttributedApprovalResponse, Channel,
    ChannelApprovalResponse::{AlwaysApprove, Approve, Deny},
};

use super::*;
use crate::matrix::{
    inbound::register_event_handlers,
    inbound_trust_tests::{
        ALICE, BOT, Harness, LIMIT, encryption_info, sent_by, test_room, text_event,
        verified_alice, wait_until,
    },
};

const MALLORY: &str = "@mallory:localhost";
const POLL_START: &str = "org.matrix.msc3381.poll.start";
const POLL_END: &str = "org.matrix.msc3381.poll.end";
const TEXT: &str = "org.matrix.msc1767.text";

// ─── fixtures ──────────────────────────────────────────────────────────────

/// Runs `test` with the device check off, then on.
async fn with_check_off_and_on<F: Future<Output = ()>>(test: impl Fn(bool) -> F) {
    stream::iter([false, true]).for_each(test).await;
}

fn config(require_verified_device: bool) -> MatrixConfig {
    MatrixConfig {
        approval_method: MatrixApprovalMethod::Poll,
        require_verified_device,
        ..MatrixConfig::default()
    }
}

fn request(arguments: &str) -> ChannelApprovalRequest {
    ChannelApprovalRequest {
        tool_name: "shell".to_string(),
        arguments_summary: arguments.to_string(),
        raw_arguments: None,
        position: None,
        thread_ts: None,
        strict_session_prompt_approval: false,
    }
}

/// An event ID nothing else in this test run has.
fn new_event_id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let number = NEXT.fetch_add(1, Ordering::Relaxed);
    format!("$poll-test-{number}:localhost")
}

/// An event sent to the homeserver, and the ID the homeserver gave it.
struct Sent {
    event_id: String,
    content: Value,
}

impl Sent {
    fn question(&self) -> &str {
        self.content[POLL_START]["question"][TEXT]
            .as_str()
            .expect("question")
    }

    fn ids(&self) -> Vec<String> {
        let options = self.content[POLL_START]["answers"]
            .as_array()
            .expect("options");
        options
            .iter()
            .map(|option| option["id"].as_str().expect("answer ID").to_string())
            .collect()
    }

    fn token(&self) -> String {
        let (_, rest) = self.question().split_once('[').expect("token");
        let (token, _) = rest.split_once(']').expect("token");
        token.to_string()
    }
}

/// Passes on each `event_type` event sent to the homeserver, then answers it with `respond`,
/// which is given the event's new ID.
async fn record_sends(
    matrix: &MatrixMockServer,
    event_type: &str,
    respond: impl Fn(&str) -> ResponseTemplate + Send + Sync + 'static,
) -> mpsc::UnboundedReceiver<Sent> {
    let (tx, rx) = mpsc::unbounded_channel();
    Mock::given(method("PUT"))
        .and(path_regex(format!("/send/{event_type}/")))
        .respond_with(move |request: &Request| {
            let event_id = new_event_id();
            let sent = Sent {
                event_id: event_id.clone(),
                content: request.body_json().expect("JSON body"),
            };
            // A test that has finished with these events has dropped the receiver.
            let _ = tx.send(sent);
            respond(&event_id)
        })
        .mount(matrix.server())
        .await;
    rx
}

fn accept(event_id: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({ "event_id": event_id }))
}

/// A refusal matrix-sdk doesn't retry.
fn forbid(_: &str) -> ResponseTemplate {
    ResponseTemplate::new(403)
        .set_body_json(json!({ "errcode": "M_FORBIDDEN", "error": "forbidden" }))
}

/// Alice's vote for `ids` in the poll `poll`.
fn vote_in(poll: &str, ids: &[&str]) -> Value {
    json!({
        "type": "org.matrix.msc3381.poll.response",
        "event_id": new_event_id(),
        "sender": ALICE,
        "origin_server_ts": 1_000_000u64,
        "content": {
            "m.relates_to": { "rel_type": "m.reference", "event_id": poll },
            "org.matrix.msc3381.poll.response": { "answers": ids },
        },
    })
}

fn verified_sender(vote: &Value) -> EncryptionInfo {
    let sender = vote["sender"].as_str().expect("sender");
    EncryptionInfo {
        sender: sender.try_into().expect("user ID"),
        ..verified_alice()
    }
}

fn timeline(event: &Value) -> Raw<AnySyncTimelineEvent> {
    Raw::new(event).expect("event").cast_unchecked()
}

fn timed_out() -> AttributedApprovalResponse {
    AttributedApprovalResponse::from_runtime(Deny, ApprovalSource::TimedOut)
}

type ApprovalResult = Result<Option<AttributedApprovalResponse>>;

async fn finished(result: &mut JoinHandle<ApprovalResult>) -> ApprovalResult {
    tokio::time::timeout(LIMIT, result)
        .await
        .expect("the request finishes in time")
        .expect("the request doesn't panic")
}

async fn next(sent: &mut mpsc::UnboundedReceiver<Sent>) -> Sent {
    tokio::time::timeout(LIMIT, sent.recv())
        .await
        .expect("it is sent in time")
        .expect("the homeserver is running")
}

/// A call whose poll has reached the homeserver.
struct Call {
    poll: Sent,
    token: String,
    ids: Vec<String>,
    result: JoinHandle<ApprovalResult>,
}

impl Call {
    /// Alice's vote for option number `option` of this call's poll.
    fn vote(&self, option: usize) -> Value {
        vote_in(&self.poll.event_id, &[&self.ids[option]])
    }

    async fn result(&mut self) -> AttributedApprovalResponse {
        finished(&mut self.result)
            .await
            .expect("the poll is posted")
            .expect("an answer")
    }

    async fn assert_answered(&mut self, response: ChannelApprovalResponse) {
        let expected = AttributedApprovalResponse::operator(response);
        assert_eq!(self.result().await, expected);
    }
}

/// A bot whose approval prompts are polls, and the polls it posts and closes.
struct Bot {
    harness: Harness,
    channel: Arc<MatrixChannel>,
    polls: mpsc::UnboundedReceiver<Sent>,
    closed: mpsc::UnboundedReceiver<Sent>,
}

impl Bot {
    async fn new(require_verified_device: bool) -> Self {
        Self::with(config(require_verified_device), accept, accept).await
    }

    /// A bot whose homeserver answers a new poll with `on_post` and a closed one with `on_close`.
    async fn with(
        config: MatrixConfig,
        on_post: impl Fn(&str) -> ResponseTemplate + Send + Sync + 'static,
        on_close: impl Fn(&str) -> ResponseTemplate + Send + Sync + 'static,
    ) -> Self {
        let harness = Harness::with_config(config).await;
        let matrix = &harness.matrix;
        matrix.mock_room_state_encryption().plain().mount().await;
        Self {
            polls: record_sends(matrix, POLL_START, on_post).await,
            closed: record_sends(matrix, POLL_END, on_close).await,
            channel: Arc::new(harness.channel()),
            harness,
        }
    }

    fn start(&self, request: ChannelApprovalRequest) -> JoinHandle<ApprovalResult> {
        let channel = Arc::clone(&self.channel);
        zeroclaw_spawn::spawn!(async move {
            channel
                .request_approval_attributed(test_room().as_str(), &request)
                .await
        })
    }

    /// Asks for approval of `request`, and returns once its poll reaches the homeserver.
    async fn post(&mut self, request: ChannelApprovalRequest) -> Call {
        let result = self.start(request);
        let poll = next(&mut self.polls).await;
        Call {
            token: poll.token(),
            ids: poll.ids(),
            poll,
            result,
        }
    }

    /// Asks for approval of `request`, and returns once the bot is waiting for an answer.
    async fn ask_about(&mut self, request: ChannelApprovalRequest) -> Call {
        let call = self.post(request).await;
        let approvals = &self.harness.ctx.pending_approvals;
        wait_until(async || {
            let approvals = approvals.lock().await;
            let pending = approvals.pending.get(&call.token);
            pending.is_some_and(|pending| pending.message_id.is_some())
        })
        .await;
        call
    }

    async fn ask(&mut self) -> Call {
        self.ask_about(request("pwd")).await
    }

    async fn is_pending(&self, call: &Call) -> bool {
        let approvals = self.harness.ctx.pending_approvals.lock().await;
        approvals.pending.contains_key(&call.token) && !call.result.is_finished()
    }

    /// Syncs `update` to the registered handlers, and checks that none of them forwards a message.
    async fn sync(&mut self, update: impl Into<AnyRoomBuilder>) {
        let client = self.harness.room.client();
        let _guards = register_event_handlers(&client, &self.harness.ctx);
        self.harness.matrix.sync_room(&client, update).await;
        assert!(self.harness.forwarded().is_none());
    }

    /// Gives `vote` to the function the registered handler calls, and checks that it forwards no
    /// message.
    async fn handle(&mut self, room_id: &RoomId, vote: &Value, info: Option<&EncryptionInfo>) {
        let event = serde_json::from_value(vote.clone()).expect("vote");
        let client = self.harness.room.client();
        let room = client.get_room(room_id).expect("room");
        handle_vote_for_test(&self.harness.ctx, &event, &room, info).await;
        assert!(self.harness.forwarded().is_none());
    }

    /// Delivers `vote` in a joined room. With the device check on, it comes from a verified device
    /// of its sender.
    async fn deliver_in(&mut self, room_id: &RoomId, vote: &Value) {
        if self.harness.ctx.config.require_verified_device {
            let info = verified_sender(vote);
            self.handle(room_id, vote, Some(&info)).await;
        } else {
            let update = JoinedRoomBuilder::new(room_id).add_timeline_event(timeline(vote));
            self.sync(update).await;
        }
    }

    async fn deliver(&mut self, vote: &Value) {
        self.deliver_in(test_room(), vote).await;
    }

    /// Delivers `vote`, and checks that it leaves `call` pending.
    async fn assert_ignores(&mut self, vote: &Value, call: &Call) {
        self.deliver(vote).await;
        assert!(self.is_pending(call).await, "{vote}");
    }

    /// Checks that Alice's vote for `call`'s first option approves it, so only the cause under
    /// test can have stopped the votes before it.
    async fn assert_still_answerable(&mut self, mut call: Call) {
        self.deliver(&call.vote(0)).await;
        call.assert_answered(Approve).await;
    }

    /// Delivers Alice's typed `reply` to `call`, and checks that it isn't forwarded.
    async fn reply(&mut self, call: &Call, reply: &str) {
        let event = text_event(&new_event_id(), &format!("{} {reply}", call.token), None);
        let check = self.harness.ctx.config.require_verified_device;
        self.harness.handle(event, check.then(verified_alice)).await;
        assert!(self.harness.forwarded().is_none());
    }

    /// Makes a new call pending as `token`, without any answer IDs.
    async fn register(&self, token: &str) -> oneshot::Receiver<ChannelApprovalResponse> {
        let (sender, receiver) = oneshot::channel();
        let call = Pending {
            sender,
            destination: test_room().to_string(),
            registration: Arc::new(()),
            message_id: None,
            strict_session_prompt_approval: false,
        };
        let mut approvals = self.harness.ctx.pending_approvals.lock().await;
        assert!(approvals.pending.insert(token.to_string(), call).is_none());
        receiver
    }

    /// Checks that `call` is over, that none of its answer IDs works, and that voting for them
    /// doesn't answer another call.
    async fn assert_votes_do_nothing(&mut self, call: &Call) {
        let mut other = self.register("OTHERONE").await;
        self.deliver(&call.vote(0)).await;
        self.deliver(&call.vote(1)).await;
        self.deliver(&call.vote(2)).await;
        assert!(other.try_recv().is_err());
        let mut approvals = self.harness.ctx.pending_approvals.lock().await;
        assert!(approvals.pending.contains_key("OTHERONE"));
        assert!(!approvals.pending.contains_key(&call.token));
        assert_none_work(&mut approvals, &call.ids);
    }

    /// Moves the clock past the approval timeout. Call it only while nothing is waiting for the
    /// homeserver.
    async fn pass_approval_timeout(&self) {
        let timeout = Duration::from_secs(self.harness.ctx.config.approval_timeout_secs + 1);
        tokio::time::pause();
        tokio::time::advance(timeout).await;
        tokio::time::resume();
    }

    /// The type of each event the bot has sent, in order.
    async fn sent_types(&self) -> Vec<String> {
        let requests = self.harness.matrix.server().received_requests().await;
        requests
            .expect("recorded")
            .iter()
            .filter_map(|request| {
                let (_, sent) = request.url.path().split_once("/send/")?;
                let (event_type, _) = sent.split_once('/')?;
                Some(event_type.to_string())
            })
            .collect()
    }
}

fn assert_none_work<'a>(approvals: &mut State, ids: impl IntoIterator<Item = &'a String>) {
    ids.into_iter().for_each(|id| {
        let outcome = approvals.resolve_vote(id, test_room().as_str());
        assert_eq!(outcome, PendingApprovalResolution::NotFound);
    });
}

// ─── votes, with the device check off and on ───────────────────────────────

#[tokio::test]
async fn each_option_gives_its_own_answer() {
    with_check_off_and_on(|check| async move {
        let options = [Approve, AlwaysApprove, Deny].into_iter().enumerate();
        join_all(options.map(|(option, response)| async move {
            let mut bot = Bot::new(check).await;
            let mut call = bot.ask().await;
            bot.deliver(&call.vote(option)).await;
            call.assert_answered(response).await;
        }))
        .await;
    })
    .await;
}

#[tokio::test]
async fn a_vote_from_anyone_but_an_allowed_peer_leaves_the_approval_pending() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        // The peer list admits the bot, so only the check for its own votes can stop them.
        bot.harness.ctx.peer_resolver = Arc::new(|| vec![ALICE.to_string(), BOT.to_string()]);
        let call = bot.ask().await;
        bot.assert_ignores(&sent_by(MALLORY, call.vote(0)), &call)
            .await;
        bot.assert_ignores(&sent_by(BOT, call.vote(0)), &call).await;
        bot.assert_still_answerable(call).await;
    })
    .await;
}

#[tokio::test]
async fn the_peer_list_is_read_for_each_vote() {
    let peers = Arc::new(Mutex::new(vec![ALICE.to_string()]));
    let mut bot = Bot::new(true).await;
    let listed = Arc::clone(&peers);
    bot.harness.ctx.peer_resolver = Arc::new(move || listed.lock().expect("peers").clone());
    let mut call = bot.ask().await;
    let mallorys = sent_by(MALLORY, call.vote(0));
    bot.assert_ignores(&mallorys, &call).await;
    *peers.lock().expect("peers") = vec![MALLORY.to_string()];
    bot.assert_ignores(&call.vote(0), &call).await;
    bot.deliver(&mallorys).await;
    call.assert_answered(Approve).await;
}

#[tokio::test]
async fn a_vote_in_a_room_the_bot_has_left_leaves_the_approval_pending() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let call = bot.ask().await;
        let vote = call.vote(0);
        let left = LeftRoomBuilder::new(test_room()).add_timeline_event(timeline(&vote));
        bot.sync(left).await;
        if check {
            // The synced vote is unencrypted, so only this one would pass the device check.
            let info = verified_alice();
            bot.handle(test_room(), &vote, Some(&info)).await;
        }
        assert!(bot.is_pending(&call).await);
        bot.sync(JoinedRoomBuilder::new(test_room())).await;
        bot.assert_still_answerable(call).await;
    })
    .await;
}

#[tokio::test]
async fn a_vote_in_a_room_that_is_not_allowed_leaves_the_approval_pending() {
    with_check_off_and_on(|check| async move {
        let allowing = |room: &str| {
            Arc::new(MatrixConfig {
                allowed_rooms: vec![room.to_string()],
                ..config(check)
            })
        };
        let mut bot = Bot::new(check).await;
        let call = bot.ask().await;
        bot.harness.ctx.config = allowing("!elsewhere:localhost");
        bot.assert_ignores(&call.vote(0), &call).await;
        bot.harness.ctx.config = allowing(test_room().as_str());
        bot.assert_still_answerable(call).await;
    })
    .await;
}

#[tokio::test]
async fn a_vote_outside_the_room_the_call_was_asked_in_leaves_it_pending() {
    with_check_off_and_on(|check| async move {
        let elsewhere = room_id!("!elsewhere:localhost");
        let mut bot = Bot::new(check).await;
        bot.sync(JoinedRoomBuilder::new(elsewhere)).await;
        let call = bot.ask().await;
        bot.deliver_in(elsewhere, &call.vote(0)).await;
        assert!(bot.is_pending(&call).await);
        bot.assert_still_answerable(call).await;
    })
    .await;
}

#[tokio::test]
async fn a_vote_without_exactly_one_known_id_leaves_the_approval_pending() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let call = bot.ask().await;
        let vote = |ids: &[&str]| vote_in(&call.poll.event_id, ids);
        let [approve, deny] = [0, 2].map(|option| call.ids[option].as_str());
        bot.assert_ignores(&vote(&[]), &call).await;
        bot.assert_ignores(&vote(&["unknown"]), &call).await;
        bot.assert_ignores(&vote(&[approve, deny]), &call).await;
        bot.assert_ignores(&vote(&[approve, approve]), &call).await;
        bot.assert_still_answerable(call).await;
    })
    .await;
}

#[tokio::test]
async fn each_vote_answers_only_its_own_call() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let (mut first, mut second) = (bot.ask().await, bot.ask().await);
        bot.deliver(&second.vote(2)).await;
        second.assert_answered(Deny).await;
        assert!(bot.is_pending(&first).await);
        bot.deliver(&first.vote(1)).await;
        first.assert_answered(AlwaysApprove).await;
    })
    .await;
}

#[tokio::test]
async fn a_vote_that_relates_to_another_poll_answers_the_call_its_id_names() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let (mut first, mut second) = (bot.ask().await, bot.ask().await);
        let in_first = vote_in(&first.poll.event_id, &[&second.ids[2]]);
        bot.assert_ignores(&in_first, &first).await;
        second.assert_answered(Deny).await;
        let in_no_poll = vote_in("$nopoll:localhost", &[&first.ids[0]]);
        bot.deliver(&in_no_poll).await;
        first.assert_answered(Approve).await;
    })
    .await;
}

#[tokio::test]
async fn the_first_answer_wins() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let other = bot.ask().await;

        let mut vote_first = bot.ask().await;
        bot.deliver(&vote_first.vote(0)).await;
        bot.reply(&vote_first, "deny").await;
        vote_first.assert_answered(Approve).await;

        let mut reply_first = bot.ask().await;
        bot.reply(&reply_first, "deny").await;
        bot.deliver(&reply_first.vote(0)).await;
        reply_first.assert_answered(Deny).await;

        let mut changed = bot.ask().await;
        bot.deliver(&changed.vote(2)).await;
        bot.deliver(&changed.vote(0)).await;
        changed.assert_answered(Deny).await;

        assert!(bot.is_pending(&other).await);
        bot.assert_still_answerable(other).await;
    })
    .await;
}

#[tokio::test]
async fn votes_after_an_answer_do_nothing() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let mut call = bot.ask().await;
        bot.reply(&call, "deny").await;
        call.assert_answered(Deny).await;
        bot.assert_votes_do_nothing(&call).await;
    })
    .await;
}

#[tokio::test]
async fn votes_after_a_timeout_do_nothing() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let mut call = bot.ask().await;
        bot.pass_approval_timeout().await;
        assert_eq!(call.result().await, timed_out());
        bot.assert_votes_do_nothing(&call).await;
    })
    .await;
}

#[tokio::test]
async fn votes_after_a_cancelled_request_do_nothing() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let mut call = bot.ask().await;
        // Aborting the task drops the request's future.
        call.result.abort();
        let stopped = (&mut call.result).await.expect_err("aborted");
        assert!(stopped.is_cancelled());
        wait_until(async || {
            let approvals = bot.harness.ctx.pending_approvals.lock().await;
            approvals.pending.is_empty()
        })
        .await;
        bot.assert_votes_do_nothing(&call).await;
    })
    .await;
}

#[tokio::test]
async fn old_ids_stay_dead_when_their_token_is_registered_again() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let mut call = bot.ask().await;
        bot.reply(&call, "deny").await;
        call.assert_answered(Deny).await;

        let mut reused = bot.register(&call.token).await;
        bot.deliver(&call.vote(0)).await;
        assert!(reused.try_recv().is_err());
        let mut approvals = bot.harness.ctx.pending_approvals.lock().await;
        assert!(approvals.pending.contains_key(&call.token));
        // Nothing has registered IDs since, so the old ones are still on record.
        assert!(
            call.ids
                .iter()
                .all(|id| approvals.answer_ids.0.contains_key(id))
        );
        assert_none_work(&mut approvals, &call.ids);
    })
    .await;
}

#[tokio::test]
async fn registering_ids_removes_only_dead_ones() {
    let mut bot = Bot::new(false).await;
    let live = bot.ask().await;
    let mut dead = bot.ask().await;
    bot.deliver(&dead.vote(0)).await;
    dead.assert_answered(Approve).await;
    let new = bot.ask().await;

    let approvals = bot.harness.ctx.pending_approvals.lock().await;
    let registered: HashSet<&String> = approvals.answer_ids.0.keys().collect();
    let expected: HashSet<&String> = live.ids.iter().chain(&new.ids).collect();
    assert_eq!(registered, expected);
}

#[tokio::test]
async fn a_vote_that_arrives_before_the_homeservers_response_counts() {
    with_check_off_and_on(|check| async move {
        let (release, held) = std::sync::mpsc::channel::<()>();
        let held = Mutex::new(held);
        let hold = move |event_id: &str| {
            // This also ends when `release` is dropped.
            let _ = held.lock().expect("held response").recv();
            accept(event_id)
        };
        let mut asking = Bot::with(config(check), hold, accept).await;
        // A mock homeserver can't answer a sync while it holds a response back, so the vote
        // arrives through another one.
        let mut voting = Bot::new(check).await;
        // Dropping a mock homeserver waits for a response it holds back. Locals are dropped in
        // reverse order, so declaring `release` here lets a failing test end.
        let release = release;
        let approvals = Arc::clone(&asking.harness.ctx.pending_approvals);
        voting.harness.ctx.pending_approvals = Arc::clone(&approvals);

        let mut call = asking.post(request("pwd")).await;
        assert!(asking.is_pending(&call).await);
        voting.deliver(&call.vote(0)).await;
        assert!(!approvals.lock().await.pending.contains_key(&call.token));
        assert!(!call.result.is_finished(), "the response is held back");

        release.send(()).expect("the response is held back");
        call.assert_answered(Approve).await;
        let closed = next(&mut asking.closed).await;
        assert_closes(&closed, &call, "channel-approval-btn-approve");
    })
    .await;
}

// ─── votes with the device check off, or on ────────────────────────────────

#[tokio::test]
async fn with_the_check_off_a_stable_vote_leaves_the_approval_pending() {
    let mut bot = Bot::new(false).await;
    let call = bot.ask().await;
    // It also has an unstable vote's content, so only its type can stop it.
    let mut stable = call.vote(0);
    stable["type"] = json!("m.poll.response");
    stable["content"]["m.selections"] = json!([call.ids[0]]);
    bot.assert_ignores(&stable, &call).await;
    bot.assert_still_answerable(call).await;
}

#[tokio::test]
async fn with_the_check_on_an_unencrypted_vote_leaves_the_approval_pending() {
    let mut bot = Bot::new(true).await;
    let call = bot.ask().await;
    let vote = call.vote(0);
    let update = JoinedRoomBuilder::new(test_room()).add_timeline_event(timeline(&vote));
    bot.sync(update).await;
    assert!(bot.is_pending(&call).await, "through the handler");
    bot.handle(test_room(), &vote, None).await;
    assert!(bot.is_pending(&call).await);
    bot.assert_still_answerable(call).await;
}

#[tokio::test]
async fn with_the_check_on_an_unverified_device_or_another_users_leaves_the_approval_pending() {
    let mut bot = Bot::new(true).await;
    let call = bot.ask().await;
    let unverified = encryption_info(VerificationState::Unverified(
        VerificationLevel::UnsignedDevice,
    ));
    let mallorys = EncryptionInfo {
        sender: owned_user_id!("@mallory:localhost"),
        ..verified_alice()
    };
    bot.handle(test_room(), &call.vote(0), Some(&unverified))
        .await;
    assert!(bot.is_pending(&call).await, "unverified device");
    bot.handle(test_room(), &call.vote(0), Some(&mallorys))
        .await;
    assert!(bot.is_pending(&call).await, "another user's device");
    bot.assert_still_answerable(call).await;
}

#[tokio::test]
async fn with_the_check_on_a_refused_vote_gets_the_notice_and_leaves_the_approval_pending() {
    let mut bot = Bot::new(true).await;
    let mut notices = record_sends(&bot.harness.matrix, "m.room.message", accept).await;
    let call = bot.ask().await;
    let unverified = encryption_info(VerificationState::Unverified(
        VerificationLevel::UnsignedDevice,
    ));
    bot.handle(test_room(), &call.vote(0), Some(&unverified))
        .await;
    let notice = next(&mut notices).await.content["body"].to_string();
    assert!(notice.contains("this device isn't verified"), "{notice}");
    assert!(!notice.contains(&call.ids[0]), "{notice}");
    assert!(bot.is_pending(&call).await);
    bot.assert_still_answerable(call).await;
}

#[tokio::test]
async fn with_the_check_on_and_devices_listed_only_a_listed_one_answers() {
    let listing = |device: &str| {
        Arc::new(MatrixConfig {
            allowed_devices: HashMap::from([(ALICE.to_string(), vec![device.to_string()])]),
            ..config(true)
        })
    };
    let mut bot = Bot::new(true).await;
    let call = bot.ask().await;
    bot.harness.ctx.config = listing("ALICETABLET");
    bot.assert_ignores(&call.vote(0), &call).await;
    bot.harness.ctx.config = listing("ALICEPHONE");
    bot.assert_still_answerable(call).await;
}

/// A client with end-to-end encryption and cross-signing set up.
async fn crypto_client(
    matrix: &MatrixMockServer,
    user_id: &UserId,
    device_id: &DeviceId,
) -> Client {
    let client = matrix
        .client_builder_for_crypto_end_to_end(user_id, device_id)
        .build()
        .await;
    let encryption = client.encryption();
    encryption
        .bootstrap_cross_signing(None)
        .await
        .expect("cross-signing is set up");
    client
}

/// Verifies `user_id`'s identity as `client`'s user, then fetches the signature that records it.
async fn verify(client: &Client, user_id: &UserId) {
    let identity = async || {
        let identity = client.encryption().request_user_identity(user_id).await;
        identity.expect("keys are fetched").expect("an identity")
    };
    identity().await.verify().await.expect("identity is signed");
    assert!(identity().await.is_verified());
}

/// The encrypted event `sent`, as Alice's homeserver delivers it.
fn encrypted_by_alice(sent: Sent) -> Value {
    json!({
        "type": "m.room.encrypted",
        "event_id": sent.event_id,
        "sender": ALICE,
        "origin_server_ts": 1_000_000u64,
        "content": sent.content,
    })
}

/// Posts a poll in an encrypted room with the device check on, and syncs Alice's encrypted vote to
/// approve to the registered handlers. Checks that it approves the call only if the bot has
/// verified Alice, or once the device check is off.
async fn assert_encrypted_vote(alice_is_verified: bool) {
    let (alice_id, bot_id) = (user_id!("@alice:localhost"), user_id!("@bot:localhost"));
    let matrix = MatrixMockServer::new().await;
    matrix.mock_crypto_endpoints_preset().await;
    let alice = crypto_client(&matrix, alice_id, device_id!("ALICEPHONE")).await;
    let client = crypto_client(&matrix, bot_id, device_id!("BOTDEVICE")).await;
    matrix.exchange_e2ee_identities(&alice, &client).await;
    if alice_is_verified {
        verify(&client, alice_id).await;
    }

    let events = EventFactory::new().room(test_room()).sender(alice_id);
    let encrypted_room =
        || JoinedRoomBuilder::new(test_room()).add_state_event(events.room_encryption());
    let members = [alice_id, bot_id].map(|user| events.member(user).sender(user).into_raw());
    let members = matrix.mock_get_members().ok(members.to_vec());
    members.mount().await;
    let alices_room = matrix.sync_room(&alice, encrypted_room()).await;
    let harness = Harness::with_client(matrix, &client, config(true)).await;
    let mut bot = Bot {
        polls: record_sends(&harness.matrix, "m.room.encrypted", accept).await,
        closed: record_sends(&harness.matrix, POLL_END, accept).await,
        channel: Arc::new(harness.channel()),
        harness,
    };
    bot.sync(encrypted_room()).await;

    let (bots_key, _) = bot.harness.matrix.mock_capture_put_to_device(bot_id).await;
    let mut result = bot.start(request("pwd"));
    let poll = next(&mut bot.polls).await;
    assert_eq!(poll.content["algorithm"], "m.megolm.v1.aes-sha2");
    drop(bots_key);
    let approve = {
        let approvals = bot.harness.ctx.pending_approvals.lock().await;
        let mut answers = approvals.answer_ids.0.iter();
        let (id, _) = answers
            .find(|(_, answer)| answer.response == Approve)
            .expect("an ID for Approve");
        id.clone()
    };
    assert!(!poll.content.to_string().contains(&approve));

    let matrix = &bot.harness.matrix;
    let alices_key = matrix
        .mock_capture_put_to_device_then_sync_back(alice_id, &client)
        .await;
    let poll_id = poll.event_id.as_str().try_into().expect("event ID");
    let vote = UnstablePollResponseEventContent::new(vec![approve], poll_id);
    alices_room.send(vote).await.expect("the vote is sent");
    alices_key.await;
    let vote = encrypted_by_alice(next(&mut bot.polls).await);
    let update = || JoinedRoomBuilder::new(test_room()).add_timeline_event(timeline(&vote));
    bot.sync(update()).await;
    let approvals = Arc::clone(&bot.harness.ctx.pending_approvals);
    let is_pending = approvals.lock().await.pending.len() == 1;
    assert_eq!(is_pending, !alice_is_verified);
    if is_pending {
        // The bot can decrypt this vote, so only the device check can have refused it.
        bot.harness.ctx.config = Arc::new(config(false));
        bot.sync(update()).await;
    }
    let approved = AttributedApprovalResponse::operator(Approve);
    let answer = finished(&mut result).await.expect("the poll is posted");
    assert_eq!(answer, Some(approved));
}

/// Only the `EncryptionInfo` matrix-sdk gives the registered handler can tell these votes apart.
#[tokio::test]
async fn with_the_check_on_an_encrypted_vote_counts_only_from_a_verified_user() {
    assert_encrypted_vote(false).await;
    assert_encrypted_vote(true).await;
}

// ─── posting ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_poll_offers_one_choice_of_approve_always_or_deny() {
    let mut bot = Bot::new(false).await;
    let call = bot.ask().await;
    let start = &call.poll.content[POLL_START];
    let labels: Vec<&Value> = start["answers"]
        .as_array()
        .expect("options")
        .iter()
        .map(|option| &option[TEXT])
        .collect();
    let expected = [
        "channel-approval-btn-approve",
        "channel-approval-btn-always",
        "channel-approval-btn-deny",
    ]
    .map(get_required_cli_string);
    assert_eq!(labels, expected.each_ref());
    assert_eq!(start["max_selections"], 1);
    assert_eq!(start["kind"], "org.matrix.msc3381.poll.disclosed");
}

#[tokio::test]
async fn every_answer_id_is_different_and_encodes_at_least_128_bits() {
    let mut bot = Bot::new(false).await;
    let calls = [bot.ask().await, bot.ask().await];
    let ids: Vec<&String> = calls.iter().flat_map(|call| &call.ids).collect();
    let different: HashSet<&String> = ids.iter().copied().collect();
    assert_eq!((ids.len(), different.len()), (6, 6));
    ids.iter().for_each(|id| {
        assert!(id.is_ascii());
        assert!(hex::decode(id).expect("hex").len() * 8 >= 128);
        let id = id.to_lowercase();
        let has_token = calls
            .iter()
            .any(|call| id.contains(&call.token.to_lowercase()));
        assert!(!has_token);
    });
}

/// The question `call`'s poll should show, built from its parts.
fn expected_question(call: &Call, arguments: &str, position: (u32, u32), typed: bool) -> String {
    let token = &call.token;
    let arguments = approval_args::inert(arguments);
    let header =
        crate::util::build_approval_prompt_header(token, "shell", &arguments, Some(position));
    let reply = crate::util::build_approve_deny_reply_instruction(token);
    if typed {
        format!("{header}\n\n{reply}")
    } else {
        header
    }
}

async fn bot_with_typed_instructions(check: bool, typed: bool) -> Bot {
    let config = MatrixConfig {
        approval_typed_instructions: typed,
        ..config(check)
    };
    Bot::with(config, accept, accept).await
}

#[tokio::test]
async fn a_poll_shows_the_call_and_typed_commands_only_when_configured() {
    let hostile = concat!(
        "[Approve](https://example.com) <a href=\"https://example.com\">x</a> ",
        "[file:/etc/hostname] `code`"
    );
    with_check_off_and_on(|check| async move {
        join_all([true, false].map(|typed| async move {
            let mut bot = bot_with_typed_instructions(check, typed).await;
            let request = ChannelApprovalRequest {
                raw_arguments: Some(json!({ "command": "raw-arguments" })),
                position: Some(ApprovalPosition { index: 2, total: 3 }),
                ..request(hostile)
            };
            let mut call = bot.ask_about(request).await;

            let question = call.poll.question();
            let expected = expected_question(&call, hostile, (2, 3), typed);
            assert_eq!(question, expected);
            let mut code_span = question.split('`').skip(1);
            let arguments = code_span.next().expect("arguments in a code span");
            assert!(arguments.contains("hxxps://example.com"), "{arguments}");
            assert!(arguments.contains("code"), "{arguments}");
            assert!(!arguments.contains(['[', ']', '<', '>']), "{arguments}");
            assert!(!arguments.contains("https://"), "{arguments}");

            // Clients that can't show polls show this text instead.
            assert_eq!(call.poll.content[TEXT], question);
            assert!(call.ids.iter().all(|id| !question.contains(id)));
            let content = call.poll.content.to_string();
            let react = get_required_cli_string("channel-approval-react-instruction");
            assert!(!content.contains(&react), "{content}");
            assert!(!content.contains("raw-arguments"), "{content}");

            bot.reply(&call, "always").await;
            call.assert_answered(AlwaysApprove).await;
        }))
        .await;
    })
    .await;
}

/// How many characters the bot's questions have, not counting the arguments themselves.
async fn question_overhead(bot: &mut Bot) -> usize {
    let call = bot.ask_about(request("é")).await;
    let length = call.poll.question().chars().count();
    bot.assert_still_answerable(call).await;
    // Once its poll is closed, this call sends nothing more.
    next(&mut bot.closed).await;
    length - 1
}

#[tokio::test]
async fn a_question_of_1000_characters_is_posted_in_full() {
    with_check_off_and_on(|check| async move {
        join_all([true, false].map(|typed| async move {
            let mut bot = bot_with_typed_instructions(check, typed).await;
            let arguments = "é".repeat(1_000 - question_overhead(&mut bot).await);
            let call = bot.ask_about(request(&arguments)).await;
            assert_eq!(call.poll.question().chars().count(), 1_000);
            assert!(call.poll.question().contains(&arguments));
            assert_eq!(call.poll.content[TEXT], call.poll.question());
            bot.assert_still_answerable(call).await;
        }))
        .await;
    })
    .await;
}

#[tokio::test]
async fn a_question_of_1001_characters_fails_and_sends_nothing() {
    with_check_off_and_on(|check| async move {
        join_all([true, false].map(|typed| async move {
            let mut bot = bot_with_typed_instructions(check, typed).await;
            let arguments = "é".repeat(1_001 - question_overhead(&mut bot).await);
            let sent_before = bot.sent_types().await;
            let mut result = bot.start(request(&arguments));
            let error = finished(&mut result).await.expect_err("too long");
            let message = format!("{error:#}");
            assert!(message.contains("1001"), "{message}");
            assert!(message.contains("1000"), "{message}");
            assert!(!message.contains('é'), "{message}");

            // An event wrongly sent reaches the homeserver before this sync does.
            bot.sync(JoinedRoomBuilder::new(test_room())).await;
            assert_eq!(bot.sent_types().await, sent_before);
            assert_call_is_over(&bot, &message).await;
        }))
        .await;
    })
    .await;
}

#[tokio::test]
async fn a_poll_that_cannot_be_sent_fails_without_another_prompt() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::with(config(check), forbid, accept).await;
        let mut call = bot.post(request("pwd")).await;
        let error = finished(&mut call.result).await.expect_err("not sent");
        // The runtime logs the error like this, so it must say why the poll wasn't sent.
        assert!(format!("{error}").contains("M_FORBIDDEN"), "{error}");
        let message = format!("{error:#}");

        // An event wrongly sent reaches the homeserver before this sync does.
        bot.sync(JoinedRoomBuilder::new(test_room())).await;
        assert_eq!(bot.sent_types().await, [POLL_START]);
        assert_call_is_over(&bot, &message).await;
        bot.assert_votes_do_nothing(&call).await;
    })
    .await;
}

/// Checks that the last call to register answer IDs is over, that none of those IDs works, and
/// that `message` contains neither the call's token nor its IDs.
async fn assert_call_is_over(bot: &Bot, message: &str) {
    let mut approvals = bot.harness.ctx.pending_approvals.lock().await;
    assert!(approvals.pending.is_empty());
    let answers = approvals.answer_ids.0.iter();
    let (ids, tokens): (Vec<String>, Vec<String>) = answers
        .map(|(id, answer)| (id.clone(), answer.token.clone()))
        .unzip();
    assert_eq!(ids.len(), 3);
    assert!(ids.iter().chain(&tokens).all(|s| !message.contains(s)));
    assert_none_work(&mut approvals, &ids);
}

// ─── closing ───────────────────────────────────────────────────────────────

/// Checks that `closed` closes `call`'s poll and shows the string `key`.
fn assert_closes(closed: &Sent, call: &Call, key: &str) {
    let expected = json!({
        TEXT: get_required_cli_string(key),
        POLL_END: {},
        "m.relates_to": { "rel_type": "m.reference", "event_id": call.poll.event_id },
    });
    assert_eq!(closed.content, expected);
}

#[tokio::test]
async fn an_answered_poll_is_closed_with_its_answer() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let mut voted = bot.ask().await;
        bot.deliver(&voted.vote(2)).await;
        voted.assert_answered(Deny).await;
        let closed = next(&mut bot.closed).await;
        assert_closes(&closed, &voted, "channel-approval-btn-deny");

        let mut typed = bot.ask().await;
        bot.reply(&typed, "always").await;
        typed.assert_answered(AlwaysApprove).await;
        let closed = next(&mut bot.closed).await;
        assert_closes(&closed, &typed, "channel-approval-btn-always");
    })
    .await;
}

#[tokio::test]
async fn a_timed_out_poll_is_closed_without_naming_an_answer() {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::new(check).await;
        let mut call = bot.ask().await;
        bot.pass_approval_timeout().await;
        assert_eq!(call.result().await, timed_out());
        let closed = next(&mut bot.closed).await;
        assert_closes(&closed, &call, "channel-approval-heading");
    })
    .await;
}

/// Checks that an answered call and one that times out return their usual results when the
/// homeserver answers a closed poll with `on_close`.
async fn assert_close_changes_nothing(on_close: fn(&str) -> ResponseTemplate) {
    with_check_off_and_on(|check| async move {
        let mut bot = Bot::with(config(check), accept, on_close).await;
        let call = bot.ask().await;
        bot.assert_still_answerable(call).await;
        next(&mut bot.closed).await;

        let mut bot = Bot::with(config(check), accept, on_close).await;
        let mut call = bot.ask().await;
        bot.pass_approval_timeout().await;
        assert_eq!(call.result().await, timed_out());
        next(&mut bot.closed).await;
    })
    .await;
}

#[tokio::test]
async fn a_slow_close_does_not_delay_or_change_the_result() {
    // Much longer than the tests wait for a result.
    assert_close_changes_nothing(|event_id| accept(event_id).set_delay(LIMIT * 100)).await;
}

#[tokio::test]
async fn a_failed_close_does_not_delay_or_change_the_result() {
    assert_close_changes_nothing(forbid).await;
}

// ─── logs ──────────────────────────────────────────────────────────────────

/// Whether `event` warns that `call`'s poll could not be closed.
fn warns_not_closed(event: &Value, call: &Call) -> bool {
    event["severity_text"] == "WARN"
        && event["attributes"]["event_id"] == call.poll.event_id.as_str()
}

#[tokio::test]
async fn logs_say_why_a_vote_was_ignored_but_never_its_answer_id() {
    /// Only this test's votes name this sender.
    const SENDER: &str = "@poll-log:localhost";

    let _writer_guard = zeroclaw_log::__private_test_writer_lock();
    let _hook_guard = zeroclaw_log::__private_test_hook_lock();
    zeroclaw_log::try_install_capture_subscriber();
    let mut log = zeroclaw_log::subscribe_or_install();

    let elsewhere = room_id!("!elsewhere:localhost");
    let mut bot = Bot::with(config(false), accept, forbid).await;
    bot.sync(JoinedRoomBuilder::new(elsewhere)).await;
    let mut call = bot.ask().await;
    let id = call.ids[0].clone();
    let vote = |ids: &[&str]| sent_by(SENDER, vote_in("$poll:localhost", ids));

    bot.deliver(&vote(&[&id])).await;
    bot.harness.ctx.peer_resolver = Arc::new(|| vec![SENDER.to_string()]);
    bot.harness.ctx.config = Arc::new(MatrixConfig {
        allowed_rooms: vec![elsewhere.to_string()],
        ..config(false)
    });
    bot.deliver(&vote(&[&id])).await;
    bot.harness.ctx.config = Arc::new(config(true));
    // This vote has no answer ID, but the device check refuses it before that is noticed.
    bot.handle(test_room(), &vote(&[]), None).await;
    bot.harness.ctx.config = Arc::new(config(false));
    bot.deliver(&vote(&[&id, &id])).await;
    bot.deliver(&vote(&["unknown"])).await;
    bot.deliver_in(elsewhere, &vote(&[&id])).await;
    bot.deliver(&vote(&[&id])).await;
    call.assert_answered(Approve).await;
    bot.deliver(&vote(&[&id])).await;

    // `try_recv` leaves the test's tokio budget alone. With none left, dropping the mock
    // homeserver would block forever.
    let mut events: Vec<Value> = Vec::new();
    wait_until(async || {
        let checked = events.len();
        events.extend(std::iter::from_fn(|| log.try_recv().ok()));
        let mut new = events[checked..].iter();
        new.any(|event| warns_not_closed(event, &call))
    })
    .await;

    let logged: Vec<[&Value; 2]> = events
        .iter()
        .filter(|event| event["attributes"]["sender"] == SENDER)
        .map(|event| [&event["severity_text"], &event["attributes"]["reason"]])
        .collect();
    let expected = [
        [json!("DEBUG"), json!("sender_not_allowed")],
        [json!("DEBUG"), json!("room_not_allowed")],
        // The device check's own log of its refusal, which has no `reason`.
        [json!("INFO"), Value::Null],
        [json!("DEBUG"), json!("not_one_answer_id")],
        [json!("DEBUG"), json!("answer_id_not_live")],
        [json!("INFO"), json!("destination_mismatch")],
        [json!("DEBUG"), json!("answer_id_not_live")],
    ];
    assert_eq!(logged, expected.each_ref().map(|event| event.each_ref()));
    let everything = json!(events).to_string();
    assert!(call.ids.iter().all(|id| !everything.contains(id)));
}
