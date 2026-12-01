//! Approval polls: approval prompts posted as Matrix polls, and the votes that answer them.
//!
//! Each option of an approval poll has its own answer ID: a random value that stands for one
//! answer to one call. A vote carries the ID of the option it picks, and that ID alone decides
//! what the vote answers. The ID is part of an encrypted vote's encrypted content, which the
//! device check covers. The poll a vote relates to is not: an encrypted event's relation is still
//! cleartext, so nothing here reads it.
//!
//! [`AnswerIds`] records what each ID stands for. Only [`State::pending`] says whether the call is
//! still waiting for an answer.

use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, ensure};
use matrix_sdk::{
    Client, Room, RoomState,
    deserialized_responses::EncryptionInfo,
    event_handler::EventHandlerDropGuard,
    ruma::{
        OwnedEventId, OwnedRoomId, RoomId,
        events::{
            MessageLikeEventContent,
            poll::{
                start::PollKind,
                unstable_end::UnstablePollEndEventContent,
                unstable_response::OriginalSyncUnstablePollResponseEvent,
                unstable_start::{
                    NewUnstablePollStartEventContent, UnstablePollAnswer,
                    UnstablePollStartContentBlock,
                },
            },
        },
    },
};
use rand::CryptoRng;
use zeroclaw_api::channel::{ChannelApprovalRequest, ChannelApprovalResponse};
use zeroclaw_config::schema::{MatrixApprovalMethod, MatrixConfig};
use zeroclaw_runtime::i18n::get_required_cli_string;

use super::{
    MatrixChannel, allowlist,
    approval::{Pending, State, bounded_log_value},
    approval_args, device_check,
    inbound::HandlerCtx,
};
use crate::util::PendingApprovalResolution;

/// The longest question an approval poll may have, in Unicode `char`s rather than bytes. The
/// question is everything above the options: the header, the arguments and any typed commands.
/// The value was chosen, not measured on any client.
const MAX_QUESTION_CHARS: usize = 1_000;

/// 128 random bits.
const ANSWER_ID_BYTES: usize = 16;

/// An approval poll's options, in the order it shows them.
const OPTIONS: [ChannelApprovalResponse; 3] = [
    ChannelApprovalResponse::Approve,
    ChannelApprovalResponse::AlwaysApprove,
    ChannelApprovalResponse::Deny,
];

/// Whether approval prompts are polls.
pub(super) fn enabled(config: &MatrixConfig) -> bool {
    config.approval_method == MatrixApprovalMethod::Poll
}

/// What each answer ID stands for. An ID stays here after its call ends, but no longer works, and
/// the next [`State::register_answer_ids`] removes it.
#[derive(Default)]
pub(super) struct AnswerIds(HashMap<String, Answer>);

/// One answer to the call registered as `token` with `registration`.
struct Answer {
    token: String,
    registration: Arc<()>,
    response: ChannelApprovalResponse,
}

impl Answer {
    /// Whether the call is still pending. A later call can reuse the token, but never the
    /// registration.
    fn is_live(&self, pending: &HashMap<String, Pending>) -> bool {
        pending
            .get(&self.token)
            .is_some_and(|call| Arc::ptr_eq(&call.registration, &self.registration))
    }
}

impl State {
    /// Removes the answer IDs of calls that are no longer pending, then gives each option of the
    /// call registered as `token` with `registration` a new one.
    fn register_answer_ids(
        &mut self,
        token: &str,
        registration: &Arc<()>,
    ) -> [UnstablePollAnswer; 3] {
        let pending = &self.pending;
        self.answer_ids
            .0
            .retain(|_, answer| answer.is_live(pending));
        OPTIONS.map(|response| {
            let id = generate_answer_id(&mut rand::rng());
            let option = UnstablePollAnswer::new(id.as_str(), label(&response));
            let answer = Answer {
                token: token.to_string(),
                registration: Arc::clone(registration),
                response,
            };
            self.answer_ids.0.insert(id, answer);
            option
        })
    }

    /// Gives the answer `id` stands for to its call, if that call is pending and was asked in
    /// `destination`.
    fn resolve_vote(&mut self, id: &str, destination: &str) -> PendingApprovalResolution {
        let live = self.answer_ids.0.get(id);
        let Some(answer) = live.filter(|answer| answer.is_live(&self.pending)) else {
            return PendingApprovalResolution::NotFound;
        };
        let (token, response) = (answer.token.clone(), answer.response.clone());
        self.resolve(&token, response, true, destination)
    }
}

fn generate_answer_id(rng: &mut impl CryptoRng) -> String {
    let mut bytes = [0; ANSWER_ID_BYTES];
    rng.fill_bytes(&mut bytes);
    hex::encode(bytes)
}

fn label(response: &ChannelApprovalResponse) -> String {
    get_required_cli_string(match response {
        ChannelApprovalResponse::Approve => "channel-approval-btn-approve",
        ChannelApprovalResponse::AlwaysApprove => "channel-approval-btn-always",
        ChannelApprovalResponse::Deny | ChannelApprovalResponse::DenyWithEdit { .. } => {
            "channel-approval-btn-deny"
        }
    })
}

/// The text above the options. Fails if it is too long to post: shortening it could hide part of
/// what the operator is approving.
fn question(
    token: &str,
    request: &ChannelApprovalRequest,
    typed_instructions: bool,
) -> Result<String> {
    let mut question = crate::util::build_approval_prompt_header(
        token,
        &request.tool_name,
        &approval_args::inert(&request.arguments_summary),
        request.position_counter(),
    );
    if typed_instructions {
        question.push_str("\n\n");
        question.push_str(&crate::util::build_approve_deny_reply_instruction(token));
    }
    let length = question.chars().count();
    ensure!(
        length <= MAX_QUESTION_CHARS,
        "matrix: approval poll question is {length} characters long, over the limit of {MAX_QUESTION_CHARS}"
    );
    Ok(question)
}

/// A poll that lets each voter pick one of `options`. Clients that can't show polls show the
/// question alone.
fn poll(
    question: String,
    options: &[UnstablePollAnswer],
) -> Result<NewUnstablePollStartEventContent> {
    let mut poll = UnstablePollStartContentBlock::new(question.as_str(), options.try_into()?);
    poll.kind = PollKind::Disclosed;
    Ok(NewUnstablePollStartEventContent::plain_text(question, poll))
}

/// The text a closed poll shows in clients that can't show polls: the answer's label or, if
/// nobody answered, the prompt's heading, which names no answer.
fn closing_text(answer: Option<&ChannelApprovalResponse>) -> String {
    answer.map_or_else(
        || get_required_cli_string("channel-approval-heading"),
        label,
    )
}

/// Sends `content`, encrypted if the room is.
async fn send(
    client: &Client,
    room_id: &RoomId,
    content: impl MessageLikeEventContent,
) -> Result<OwnedEventId> {
    let room = client
        .get_room(room_id)
        .with_context(|| format!("matrix: bot is not in room {room_id}"))?;
    Ok(room.send(content).await?.response.event_id)
}

impl MatrixChannel {
    /// Posts `request` to `room_id` as an approval poll. The poll's answer IDs are registered
    /// before it is sent, so a vote counts even if it arrives before the homeserver's response.
    /// On an error the caller must end the call, which also stops its IDs working.
    pub(super) async fn post_approval_poll(
        &self,
        client: &Client,
        room_id: &RoomId,
        token: &str,
        registration: &Arc<()>,
        request: &ChannelApprovalRequest,
    ) -> Result<OwnedEventId> {
        let options = self
            .pending_approvals
            .lock()
            .await
            .register_answer_ids(token, registration);
        let question = question(token, request, self.config.approval_typed_instructions)?;
        send(client, room_id, poll(question, &options)?).await
    }

    /// Closes the approval poll `event_id`, if prompts are polls. `answer` is the operator's
    /// answer, or `None` if nobody answered. The poll is closed in the background, so this
    /// neither delays nor changes the result.
    pub(super) fn close_approval_poll(
        &self,
        client: &Client,
        room_id: OwnedRoomId,
        event_id: OwnedEventId,
        answer: Option<&ChannelApprovalResponse>,
    ) {
        if !enabled(&self.config) {
            return;
        }
        let client = client.clone();
        let content = UnstablePollEndEventContent::new(closing_text(answer), event_id.clone());
        zeroclaw_spawn::spawn!(async move {
            if let Err(error) = send(&client, &room_id, content).await {
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({
                            "room_id": bounded_log_value(room_id.as_str()),
                            "event_id": bounded_log_value(event_id.as_str()),
                            "error": bounded_log_value(&error.to_string())
                        })),
                    "matrix: failed to close approval poll"
                );
            }
        });
    }
}

/// Registers the handler for votes. Drop the returned guard to deregister it.
pub(super) fn add_vote_handler(client: &Client, ctx: &HandlerCtx) -> EventHandlerDropGuard {
    let ctx = ctx.clone();
    let handler = client.add_event_handler(
        move |vote: OriginalSyncUnstablePollResponseEvent,
              room: Room,
              encryption_info: Option<EncryptionInfo>| {
            let ctx = ctx.clone();
            async move { handle_vote(&ctx, &vote, &room, encryption_info.as_ref()).await }
        },
    );
    client.event_handler_drop_guard(handler)
}

/// Gives a vote's answer to its call, or ignores the vote and leaves every call pending. Votes in
/// other polls arrive here too, so a vote is logged above DEBUG only if it named a pending call.
async fn handle_vote(
    ctx: &HandlerCtx,
    vote: &OriginalSyncUnstablePollResponseEvent,
    room: &Room,
    encryption_info: Option<&EncryptionInfo>,
) {
    if room.state() != RoomState::Joined || vote.sender == ctx.bot_user_id {
        return;
    }
    if !device_check::admit(&ctx.config, &vote.sender, encryption_info, room) {
        return;
    }
    let room_id = room.room_id();
    let id = match allowed_answer_id(ctx, vote, room_id) {
        Ok(id) => id,
        Err(reason) => return log_ignored(vote, room_id, reason),
    };
    let outcome = ctx
        .pending_approvals
        .lock()
        .await
        .resolve_vote(id, room_id.as_str());
    log_outcome(outcome, vote, room_id);
}

/// The vote's answer ID, or why the vote is ignored.
fn allowed_answer_id<'a>(
    ctx: &HandlerCtx,
    vote: &'a OriginalSyncUnstablePollResponseEvent,
    room_id: &RoomId,
) -> Result<&'a str, &'static str> {
    if !allowlist::user_allowed(&(ctx.peer_resolver)(), vote.sender.as_str()) {
        return Err("sender_not_allowed");
    }
    if !allowlist::room_allowed_static(&ctx.config.allowed_rooms, room_id.as_str()) {
        return Err("room_not_allowed");
    }
    match vote.content.poll_response.answers.as_slice() {
        [id] => Ok(id),
        _ => Err("not_one_answer_id"),
    }
}

fn log_outcome(
    outcome: PendingApprovalResolution,
    vote: &OriginalSyncUnstablePollResponseEvent,
    room_id: &RoomId,
) {
    match outcome {
        PendingApprovalResolution::Resolved => {}
        PendingApprovalResolution::NotFound => log_ignored(vote, room_id, "answer_id_not_live"),
        PendingApprovalResolution::Rejected => {
            ::zeroclaw_log::record!(
                INFO,
                ignored_event(vote, room_id, "destination_mismatch"),
                "matrix: rejected approval vote"
            );
        }
        PendingApprovalResolution::ReceiverClosed => {
            ::zeroclaw_log::record!(
                WARN,
                ignored_event(vote, room_id, "receiver_closed"),
                "matrix: approval vote receiver closed"
            );
        }
    }
}

fn log_ignored(
    vote: &OriginalSyncUnstablePollResponseEvent,
    room_id: &RoomId,
    reason: &'static str,
) {
    ::zeroclaw_log::record!(
        DEBUG,
        ignored_event(vote, room_id, reason),
        "matrix: ignored poll vote"
    );
}

/// Says who sent an ignored vote and why it was ignored, never what it voted for.
fn ignored_event(
    vote: &OriginalSyncUnstablePollResponseEvent,
    room_id: &RoomId,
    reason: &'static str,
) -> ::zeroclaw_log::Event {
    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Reject)
        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
        .with_attrs(::serde_json::json!({
            "sender": bounded_log_value(vote.sender.as_str()),
            "room_id": bounded_log_value(room_id.as_str()),
            "event_id": bounded_log_value(vote.event_id.as_str()),
            "reason": reason
        }))
}

/// Runs a vote through [`handle_vote`] as the registered handler does, with `encryption_info`
/// standing in for what matrix-sdk reports for a decrypted event.
#[cfg(test)]
pub(super) async fn handle_vote_for_test(
    ctx: &HandlerCtx,
    vote: &OriginalSyncUnstablePollResponseEvent,
    room: &Room,
    encryption_info: Option<&EncryptionInfo>,
) {
    handle_vote(ctx, vote, room, encryption_info).await;
}

#[cfg(test)]
#[path = "approval_poll_tests.rs"]
mod tests;
