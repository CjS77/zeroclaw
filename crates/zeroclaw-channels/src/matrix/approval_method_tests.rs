//! Which replies answer an approval prompt, and what the prompt offers, for each
//! `approval_method` with the device check on and off.

use std::sync::Arc;

use futures_util::future::join_all;
use matrix_sdk::deserialized_responses::{VerificationLevel, VerificationState};
use zeroclaw_api::channel::ChannelApprovalResponse;
use zeroclaw_config::schema::MatrixApprovalMethod::{Poll, Reaction, TypedOnly};
use zeroclaw_config::schema::{MatrixApprovalMethod, MatrixConfig};

use super::inbound_trust_tests::{
    Harness, PROMPT, TOKEN, approving_reaction, caught_up_reaction, encryption_info, live_reaction,
    pend_approval, prompt_requests, sent_by, text_event, verified_alice,
};

/// The method and whether the device check is on, where reactions answer a prompt.
const REACTIONS_ADMITTED: (MatrixApprovalMethod, bool) = (Reaction, false);

const COMBINATIONS: [(MatrixApprovalMethod, bool); 6] = [
    REACTIONS_ADMITTED,
    (Reaction, true),
    (TypedOnly, false),
    (TypedOnly, true),
    (Poll, false),
    (Poll, true),
];

fn config(
    (approval_method, require_verified_device): (MatrixApprovalMethod, bool),
) -> MatrixConfig {
    MatrixConfig {
        approval_method,
        require_verified_device,
        ..MatrixConfig::default()
    }
}

async fn is_pending(harness: &Harness) -> bool {
    let approvals = harness.ctx.pending_approvals.lock().await;
    approvals.pending.contains_key(TOKEN)
}

/// Checks `decision`, made by Alice's ✅ with `combination`'s settings.
async fn assert_reaction_decision(
    combination: (MatrixApprovalMethod, bool),
    harness: &Harness,
    decision: Option<ChannelApprovalResponse>,
) {
    let admitted = combination == REACTIONS_ADMITTED;
    let expected = admitted.then_some(ChannelApprovalResponse::Approve);
    assert_eq!(decision, expected, "{combination:?}");
    assert_eq!(is_pending(harness).await, !admitted, "{combination:?}");
}

#[tokio::test]
async fn a_live_reaction_approves_only_with_reaction_and_no_device_check() {
    join_all(COMBINATIONS.map(|combination| async move {
        let harness = Harness::with_config(config(combination)).await;
        let decision = live_reaction(&harness, approving_reaction()).await;
        assert_reaction_decision(combination, &harness, decision).await;
    }))
    .await;
}

#[tokio::test]
async fn a_caught_up_reaction_approves_only_with_reaction_and_no_device_check() {
    join_all(COMBINATIONS.map(|combination| async move {
        let harness = Harness::with_config(config(combination)).await;
        let decision = caught_up_reaction(&harness).await;
        assert_reaction_decision(combination, &harness, decision).await;
    }))
    .await;
}

#[tokio::test]
async fn an_admitted_typed_reply_approves_with_every_method() {
    join_all(COMBINATIONS.map(|combination| async move {
        let (_, require_verified_device) = combination;
        let harness = Harness::with_config(config(combination)).await;
        let mut decision = pend_approval(&harness).await;
        let reply = text_event("$a:localhost", &format!("{TOKEN} approve"), None);
        harness
            .handle(reply, require_verified_device.then(verified_alice))
            .await;
        let decision = decision.try_recv().ok();
        assert_eq!(
            decision,
            Some(ChannelApprovalResponse::Approve),
            "{combination:?}"
        );
    }))
    .await;
}

#[tokio::test]
async fn a_typed_reply_the_device_check_refuses_leaves_the_approval_pending() {
    let unverified = || {
        encryption_info(VerificationState::Unverified(
            VerificationLevel::UnsignedDevice,
        ))
    };
    let cases = [TypedOnly, Reaction, Poll]
        .into_iter()
        .flat_map(|method| [(method, None), (method, Some(unverified()))]);
    join_all(cases.map(|(method, encryption)| async move {
        let encrypted = encryption.is_some();
        let harness = Harness::with_config(config((method, true))).await;
        let mut decision = pend_approval(&harness).await;
        let reply = text_event("$a:localhost", &format!("{TOKEN} approve"), None);
        harness.handle(reply, encryption).await;
        let decision = decision.try_recv().ok();
        assert_eq!(decision, None, "{method:?}, encrypted: {encrypted}");
        assert!(
            is_pending(&harness).await,
            "{method:?}, encrypted: {encrypted}"
        );
    }))
    .await;
}

/// The JSON bodies of the requests whose path contains `path`.
fn sent(requests: &[wiremock::Request], path: &str) -> Vec<serde_json::Value> {
    requests
        .iter()
        .filter(|request| request.url.path().contains(path))
        .map(|request| request.body_json().expect("JSON body"))
        .collect()
}

/// Whether the bot added a reaction, or looked for reactions added before it was watching.
fn offered_reactions(requests: &[wiremock::Request]) -> bool {
    requests.iter().any(|request| {
        let path = request.url.path();
        path.contains("/send/m.reaction/") || path.contains("/relations/")
    })
}

/// The one prompt in `requests`, and the same prompt built from its header, the reaction
/// instruction if `reactions` and the typed commands if `typed`.
fn actual_and_expected_prompt(
    requests: &[wiremock::Request],
    reactions: bool,
    typed: bool,
) -> (String, String) {
    let prompts = sent(requests, "/send/m.room.message/");
    assert_eq!(prompts.len(), 1, "{prompts:?}");
    let prompt = prompts[0]["body"].as_str().expect("prompt text");
    let token = prompt
        .split_once('[')
        .and_then(|(_, rest)| rest.split_once(']'))
        .map(|(token, _)| token)
        .expect("token");
    let arguments = super::approval_args::inert("pwd");
    let header = crate::util::build_approval_prompt_header(token, "shell", &arguments, None);
    let react = reactions.then(|| {
        zeroclaw_runtime::i18n::get_required_cli_string("channel-approval-react-instruction")
    });
    let reply = typed.then(|| crate::util::build_approve_deny_reply_instruction(token));
    let instructions: Vec<String> = react.into_iter().chain(reply).collect();
    (
        prompt.to_string(),
        format!("{header}\n\n{}", instructions.join("\n")),
    )
}

#[tokio::test]
async fn a_prompt_offers_reactions_with_reaction_and_no_device_check() {
    join_all([true, false].map(|typed| async move {
        let config = MatrixConfig {
            approval_typed_instructions: typed,
            ..config(REACTIONS_ADMITTED)
        };
        let requests = prompt_requests(config, true).await;
        let (prompt, expected) = actual_and_expected_prompt(&requests, true, typed);
        assert_eq!(prompt, expected);
        let expected_reactions = ["✅", "🔁", "❌"].map(|key| {
            serde_json::json!({
                "m.relates_to": { "rel_type": "m.annotation", "event_id": PROMPT, "key": key },
            })
        });
        assert_eq!(sent(&requests, "/send/m.reaction/"), expected_reactions);
        let catch_ups = requests
            .iter()
            .filter(|request| request.url.path().contains("/relations/"))
            .count();
        assert_eq!(catch_ups, 1);
    }))
    .await;
}

#[tokio::test]
async fn a_text_prompt_offers_only_typed_commands_in_every_other_combination() {
    let cases = COMBINATIONS
        .into_iter()
        .filter(|combination| *combination != REACTIONS_ADMITTED && combination.0 != Poll)
        .flat_map(|combination| [(combination, true), (combination, false)]);
    join_all(cases.map(|(combination, typed)| async move {
        let config = MatrixConfig {
            approval_typed_instructions: typed,
            ..config(combination)
        };
        let requests = prompt_requests(config, false).await;
        let (prompt, expected) = actual_and_expected_prompt(&requests, false, true);
        assert_eq!(prompt, expected, "{combination:?}, typed: {typed}");
        assert!(
            !offered_reactions(&requests),
            "{combination:?}, typed: {typed}"
        );
    }))
    .await;
}

#[tokio::test]
async fn only_poll_posts_a_poll_and_it_offers_no_reactions() {
    join_all(COMBINATIONS.map(|combination| async move {
        let reactions = combination == REACTIONS_ADMITTED;
        let requests = prompt_requests(config(combination), reactions).await;
        let polls = usize::from(combination.0 == Poll);
        let posted = |event_type: &str| sent(&requests, &format!("/send/{event_type}/")).len();
        assert_eq!(
            posted("org.matrix.msc3381.poll.start"),
            polls,
            "{combination:?}"
        );
        assert_eq!(posted("m.room.message"), 1 - polls, "{combination:?}");
        assert_eq!(offered_reactions(&requests), reactions, "{combination:?}");
    }))
    .await;
}

// The log hook is shared by the whole process, so its test lock is held while the events arrive.
#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn the_log_for_a_reaction_typed_only_refuses_never_mentions_the_device() {
    /// Only this test's events name this sender.
    const SENDER: &str = "@typed-only-log:localhost";

    let _writer_guard = zeroclaw_log::__private_test_writer_lock();
    let _hook_guard = zeroclaw_log::__private_test_hook_lock();
    zeroclaw_log::try_install_capture_subscriber();
    let mut rx = zeroclaw_log::subscribe_or_install();

    let mut harness = Harness::with_config(config((TypedOnly, false))).await;
    harness.ctx.peer_resolver = Arc::new(|| vec![SENDER.to_string()]);
    let decision = live_reaction(&harness, sent_by(SENDER, approving_reaction())).await;
    assert_eq!(decision, None);

    let events: Vec<serde_json::Value> = std::iter::from_fn(|| rx.try_recv().ok())
        .filter(|event| event["attributes"]["sender"] == SENDER)
        .collect();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["attributes"]["reason"], "reactions_not_admitted");
    let text = events[0].to_string().to_lowercase();
    assert!(!text.contains("device"), "{text}");
}
