//! An announcement that hands back the platform's id for the message it posted.

use zeroclaw_api::channel::{LinkUnfurl, SendMessage};
use zeroclaw_config::schema::Config;

use super::{
    CRON_CHANNEL_REGISTRY, deliver_announcement, ensure_nonempty_channel_reply,
    outbound_content_format_for_channel, redact_channel_outbound_leaks,
};

#[cfg(test)]
mod tests;

/// Delivers `output` as [`deliver_announcement`] does, and returns the platform's id for the
/// posted message when the live channel by that name knows it (for Matrix, the event id).
///
/// With no live channel by that name, it delivers through [`deliver_announcement`] and returns
/// `None`.
///
/// # Errors
/// As [`deliver_announcement`].
pub async fn deliver_announcement_returning_id(
    config: &Config,
    channel: &str,
    target: &str,
    thread_id: Option<String>,
    unfurl: LinkUnfurl,
    output: &str,
) -> anyhow::Result<Option<String>> {
    let live = CRON_CHANNEL_REGISTRY
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .and_then(|registry| registry.get(channel.to_ascii_lowercase().as_str()).cloned());
    let Some(live) = live else {
        return deliver_announcement(config, channel, target, thread_id, unfurl, output)
            .await
            .map(|()| None);
    };
    let safe_output = redact_channel_outbound_leaks(
        output,
        &config.security.leak_detection,
        outbound_content_format_for_channel(config, channel),
    );
    let safe_output = ensure_nonempty_channel_reply(safe_output, output, channel, target);
    live.send_returning_id(
        &SendMessage::new(&safe_output, target)
            .in_thread(thread_id)
            .with_unfurl(unfurl),
    )
    .await
}
