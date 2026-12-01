//! The device check: which devices may reach the agent through this channel.
//!
//! The sender allowlist admits a Matrix user ID, but anyone signed in to that account on a new
//! device sends as the same user. With `require_verified_device` on, an event must also have been
//! encrypted by a device of its sender that this client sees as `Verified`: cross-signed by the
//! sender's identity, which this client has verified. `allowed_devices` can narrow that to named
//! devices. The check runs on an inbound event before anything reads it, approval replies
//! included, and on the events the handler fetches into a turn: a thread's root and a reply's
//! parent.
//!
//! An allowlisted sender whose inbound event is refused is told why, in the same room. Without
//! that, a refused device looks like an outage, and the sender's other devices never show that
//! someone else has signed in.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use matrix_sdk::{
    Room,
    deserialized_responses::{EncryptionInfo, TimelineEvent, VerificationLevel, VerificationState},
    ruma::{RoomId, UserId, events::room::message::RoomMessageEventContent},
};
use zeroclaw_config::schema::{MatrixApprovalMethod, MatrixConfig};

use super::{allowlist, approval_args, inbound::HandlerCtx};

/// How long a sender hears nothing more about the same cause in the same room.
const NOTICE_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Whether the device check admits an inbound event from `sender`, decrypted with
/// `encryption_info` (`None` when the event was not encrypted). A refusal is logged with the
/// sender, device and room, never the event's content, and [`refusal_notice`] says what `room` is
/// told. The notice is sent in the background, so it doesn't hold up the next event.
pub(super) fn admit(
    ctx: &HandlerCtx,
    sender: &UserId,
    encryption_info: Option<&EncryptionInfo>,
    room: &Room,
) -> bool {
    let admitted = admits(&ctx.config, sender, encryption_info);
    if !admitted {
        log_refusal(sender, encryption_info, room.room_id());
        if let Some(notice) = refusal_notice(ctx, sender, encryption_info, room.room_id()) {
            let sending = send_notice(room.clone(), notice);
            zeroclaw_spawn::spawn!(sending);
        }
    }
    admitted
}

/// Whether an event the handler fetched from the room, a thread's root or a reply's parent, may
/// enter a turn: its sender is on the allowlist, and `config` admits its device.
pub(super) fn admits_fetched(
    config: &MatrixConfig,
    allowed_users: &[String],
    event: &TimelineEvent,
) -> bool {
    event.sender().is_some_and(|sender| {
        super::allowlist::user_allowed(allowed_users, sender.as_str())
            && admits(config, &sender, event.encryption_info().map(|info| &**info))
    })
}

/// Whether a reaction may answer an approval prompt. Both conditions must hold:
///
/// - The device check is off. Clients send reactions unencrypted even in an encrypted room, and
///   an encrypted event's relation (the emoji and the event it targets) is still cleartext, so a
///   reaction can't show which device chose it.
/// - `approval_method` is `reaction`. Only the method the operator chose gives one-tap answers,
///   so every other value refuses reactions.
pub(super) fn admits_reactions(config: &MatrixConfig) -> bool {
    !config.require_verified_device && config.approval_method == MatrixApprovalMethod::Reaction
}

fn admits(
    config: &MatrixConfig,
    sender: &UserId,
    encryption_info: Option<&EncryptionInfo>,
) -> bool {
    !config.require_verified_device
        || encryption_info
            .is_some_and(|info| is_verified(sender, info) && is_allowed(config, sender, info))
}

/// matrix-sdk vouches for `info.sender` and `info.sender_device` only when the state is
/// `Verified`, and the event's own `sender` field must name the same user.
fn is_verified(sender: &UserId, info: &EncryptionInfo) -> bool {
    info.verification_state == VerificationState::Verified && info.sender == sender
}

fn is_allowed(config: &MatrixConfig, sender: &UserId, info: &EncryptionInfo) -> bool {
    if config.allowed_devices.is_empty() {
        return true;
    }
    let listed = config.allowed_devices.get(sender.as_str());
    info.sender_device.as_ref().is_some_and(|device| {
        listed.is_some_and(|devices| devices.iter().any(|d| d == device.as_str()))
    })
}

fn log_refusal(sender: &UserId, encryption_info: Option<&EncryptionInfo>, room_id: &RoomId) {
    ::zeroclaw_log::record!(
        INFO,
        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(
            ::serde_json::json!({
                "sender": sender.as_str(),
                "device": encryption_info.and_then(|info| info.sender_device.as_ref()).map(|d| d.as_str()),
                "encrypted": encryption_info.is_some(),
                "room_id": room_id.as_str(),
            })
        ),
        "matrix: drop event from a device the device check refuses"
    );
}

/// Why the device check refused an event, as far as its sender can do something about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cause {
    Unencrypted,
    UnverifiedDevice,
    UnverifiedIdentity,
    UnlistedDevice,
}

/// Why an event [`admits`] refused was refused, or `None` if it was encrypted by someone other
/// than `sender`, who then has nothing to put right.
fn cause(sender: &UserId, encryption_info: Option<&EncryptionInfo>) -> Option<Cause> {
    let Some(info) = encryption_info else {
        return Some(Cause::Unencrypted);
    };
    if info.sender != sender {
        return None;
    }
    match &info.verification_state {
        VerificationState::Verified => Some(Cause::UnlistedDevice),
        VerificationState::Unverified(level) => match level {
            VerificationLevel::UnsignedDevice | VerificationLevel::None(_) => {
                Some(Cause::UnverifiedDevice)
            }
            VerificationLevel::UnverifiedIdentity | VerificationLevel::VerificationViolation => {
                Some(Cause::UnverifiedIdentity)
            }
            VerificationLevel::MismatchedSender => None,
        },
    }
}

/// What to tell `sender` about a refused event. `None` unless the sender is on the allowlist, the
/// room is allowed, and the sender can do something about the cause; and at most one notice per
/// sender, room and cause in each [`NOTICE_INTERVAL`].
///
/// The interval doesn't look at the device ID: nothing vouches for an unverified event's, so a
/// hostile homeserver could vary it to flood the room.
fn refusal_notice(
    ctx: &HandlerCtx,
    sender: &UserId,
    encryption_info: Option<&EncryptionInfo>,
    room_id: &RoomId,
) -> Option<String> {
    let cause = cause(sender, encryption_info)?;
    let told = allowlist::user_allowed(&(ctx.peer_resolver)(), sender.as_str())
        && allowlist::room_allowed_static(&ctx.config.allowed_rooms, room_id.as_str());
    // The owner notice's throttle keeps its times in the same map, under a bare user ID or alias.
    // The cause after the space keeps these keys apart from those. The allowlist ignores ASCII
    // case, so the key does too: one sender, however spelled, has one limit.
    let sender = sender.as_str().to_ascii_lowercase();
    let key = (format!("{sender} {cause:?}"), room_id.to_string());
    let due = told
        && claim(
            &mut *ctx.owner_notice_throttle.lock().ok()?,
            key,
            Instant::now(),
        );
    due.then(|| notice_text(cause, encryption_info))
}

/// Whether nothing has claimed `key` in the last [`NOTICE_INTERVAL`]. If so, claims it at `now`.
fn claim(
    claimed: &mut HashMap<(String, String), Instant>,
    key: (String, String),
    now: Instant,
) -> bool {
    let due = claimed
        .get(&key)
        .is_none_or(|last| now.duration_since(*last) >= NOTICE_INTERVAL);
    if due {
        claimed.insert(key, now);
    }
    due
}

/// The notice for `cause`, as Markdown. It never quotes the refused event. It names the device
/// only when the event is verified, because matrix-sdk vouches for the ID only then.
fn notice_text(cause: Cause, encryption_info: Option<&EncryptionInfo>) -> String {
    match cause {
        Cause::Unencrypted => "I ignored that message: it wasn't encrypted. Write to me in an \
            encrypted room."
            .to_string(),
        Cause::UnverifiedDevice => "I ignored that message: this device isn't verified. Confirm \
            it in your Matrix app's settings, then write again. If you didn't just sign in on a \
            new device, sign that device out and change your password."
            .to_string(),
        Cause::UnverifiedIdentity => "I ignored that message: I haven't verified your account's \
            current encryption identity. Ask support to verify you with me again. If you didn't \
            reset it, change your password."
            .to_string(),
        Cause::UnlistedDevice => {
            let device = encryption_info
                .and_then(|info| info.sender_device.as_ref())
                .map_or_else(
                    || "it".to_string(),
                    |id| format!("device {}", approval_args::inert(id.as_str())),
                );
            format!(
                "I ignored that message: this device isn't on my list. Ask support to add \
                 {device}. If it isn't yours, sign it out and change your password."
            )
        }
    }
}

async fn send_notice(room: Room, notice: String) {
    if let Err(error) = room
        .send(RoomMessageEventContent::text_markdown(notice))
        .await
    {
        ::zeroclaw_log::record!(
            WARN,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                .with_attrs(::serde_json::json!({
                    "room_id": room.room_id().as_str(),
                    "error": error.to_string(),
                })),
            "matrix: failed to tell a sender why the device check refused them"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use matrix_sdk::{
        deserialized_responses::{AlgorithmInfo, DeviceLinkProblem},
        ruma::{owned_device_id, user_id},
    };

    use super::*;

    const ALICE: &str = "@alice:localhost";

    fn info(sender: &str, state: VerificationState) -> EncryptionInfo {
        EncryptionInfo {
            sender: sender.try_into().expect("user id"),
            sender_device: Some(owned_device_id!("ALICEPHONE")),
            forwarder: None,
            algorithm_info: AlgorithmInfo::MegolmV1AesSha2 {
                curve25519_key: "key".to_string(),
                sender_claimed_keys: Default::default(),
                session_id: None,
            },
            verification_state: state,
        }
    }

    fn verified() -> EncryptionInfo {
        info(ALICE, VerificationState::Verified)
    }

    fn unverified() -> EncryptionInfo {
        info(
            ALICE,
            VerificationState::Unverified(VerificationLevel::UnsignedDevice),
        )
    }

    fn config(require_verified_device: bool) -> MatrixConfig {
        MatrixConfig {
            require_verified_device,
            ..MatrixConfig::default()
        }
    }

    fn with_devices(devices: &[(&str, &[&str])]) -> MatrixConfig {
        let allowed_devices: HashMap<String, Vec<String>> = devices
            .iter()
            .map(|(user, ids)| {
                (
                    user.to_string(),
                    ids.iter().map(ToString::to_string).collect(),
                )
            })
            .collect();
        MatrixConfig {
            allowed_devices,
            ..config(true)
        }
    }

    fn alice() -> &'static UserId {
        user_id!("@alice:localhost")
    }

    #[test]
    fn off_by_default_and_then_admits_every_event() {
        assert!(!MatrixConfig::default().require_verified_device);
        assert!(MatrixConfig::default().allowed_devices.is_empty());
        let off = config(false);
        let mismatched = info("@mallory:localhost", VerificationState::Verified);
        [
            None,
            Some(&unverified()),
            Some(&verified()),
            Some(&mismatched),
        ]
        .into_iter()
        .for_each(|encryption| assert!(admits(&off, alice(), encryption)));
    }

    #[test]
    fn when_required_an_unencrypted_event_is_refused() {
        assert!(!admits(&config(true), alice(), None));
    }

    #[test]
    fn when_required_an_unverified_device_is_refused() {
        assert!(!admits(&config(true), alice(), Some(&unverified())));
    }

    #[test]
    fn when_required_a_verified_device_is_admitted() {
        assert!(admits(&config(true), alice(), Some(&verified())));
    }

    #[test]
    fn when_required_a_sender_mismatch_is_refused() {
        let mismatched = info("@mallory:localhost", VerificationState::Verified);
        assert!(!admits(&config(true), alice(), Some(&mismatched)));
    }

    #[test]
    fn allowed_devices_admit_only_the_listed_device_of_its_user() {
        assert!(admits(
            &with_devices(&[(ALICE, &["ALICEPHONE"])]),
            alice(),
            Some(&verified())
        ));
        assert!(!admits(
            &with_devices(&[(ALICE, &["ALICETABLET"])]),
            alice(),
            Some(&verified())
        ));
        assert!(!admits(
            &with_devices(&[("@bob:localhost", &["ALICEPHONE"])]),
            alice(),
            Some(&verified())
        ));
    }

    #[test]
    fn allowed_devices_never_admit_an_unverified_device() {
        assert!(!admits(
            &with_devices(&[(ALICE, &["ALICEPHONE"])]),
            alice(),
            Some(&unverified())
        ));
    }

    #[test]
    fn allowed_devices_are_ignored_when_verification_is_not_required() {
        let config = MatrixConfig {
            require_verified_device: false,
            ..with_devices(&[(ALICE, &["ALICETABLET"])])
        };
        assert!(admits(&config, alice(), None));
    }

    #[test]
    fn allowed_devices_parse_from_toml() {
        let config: MatrixConfig = toml::from_str(
            r#"
            homeserver = "https://matrix.example.org"
            require_verified_device = true
            [allowed_devices]
            "@alice:localhost" = ["ALICEPHONE"]
            "#,
        )
        .expect("config parses");
        assert!(config.require_verified_device);
        assert_eq!(
            config.allowed_devices[ALICE],
            vec!["ALICEPHONE".to_string()]
        );
    }

    #[test]
    fn a_refusal_has_a_cause_unless_the_event_is_not_its_senders() {
        let state = |level| info(ALICE, VerificationState::Unverified(level));
        [
            (None, Some(Cause::Unencrypted)),
            (Some(unverified()), Some(Cause::UnverifiedDevice)),
            (
                Some(state(VerificationLevel::None(
                    DeviceLinkProblem::MissingDevice,
                ))),
                Some(Cause::UnverifiedDevice),
            ),
            (
                Some(state(VerificationLevel::UnverifiedIdentity)),
                Some(Cause::UnverifiedIdentity),
            ),
            (
                Some(state(VerificationLevel::VerificationViolation)),
                Some(Cause::UnverifiedIdentity),
            ),
            (Some(verified()), Some(Cause::UnlistedDevice)),
            (Some(state(VerificationLevel::MismatchedSender)), None),
            (
                Some(info("@mallory:localhost", VerificationState::Verified)),
                None,
            ),
            (
                Some(info(
                    "@mallory:localhost",
                    VerificationState::Unverified(VerificationLevel::UnsignedDevice),
                )),
                None,
            ),
        ]
        .into_iter()
        .for_each(|(encryption, expected)| {
            assert_eq!(
                cause(alice(), encryption.as_ref()),
                expected,
                "{encryption:?}"
            );
        });
    }

    #[test]
    fn a_device_id_is_shown_as_inert_text() {
        let hostile = EncryptionInfo {
            sender_device: Some("[x](https://evil.example)".into()),
            ..verified()
        };
        let notice = notice_text(Cause::UnlistedDevice, Some(&hostile));
        assert!(notice.contains("`［x］(hxxps://evil.example)`"), "{notice}");
        let html = serde_json::to_value(RoomMessageEventContent::text_markdown(notice))
            .expect("content serializes")["formatted_body"]
            .to_string();
        assert!(!html.contains("<a "), "{html}");
    }

    #[test]
    fn a_notice_is_due_again_after_the_interval() {
        let mut claimed = HashMap::new();
        let key = || (ALICE.to_string(), "!room:localhost".to_string());
        let start = Instant::now();
        let almost = start + NOTICE_INTERVAL - Duration::from_secs(1);
        assert!(claim(&mut claimed, key(), start));
        assert!(!claim(&mut claimed, key(), almost));
        assert!(claim(&mut claimed, key(), start + NOTICE_INTERVAL));
    }
}
