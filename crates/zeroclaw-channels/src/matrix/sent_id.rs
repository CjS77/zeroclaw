//! A plain send that hands back the event id of the message it posted.

use anyhow::Result;
use matrix_sdk::ruma::OwnedEventId;
use zeroclaw_api::channel::SendMessage;

use super::{MatrixChannel, outbound};

#[cfg(test)]
mod tests;

impl MatrixChannel {
    /// Sends `message` exactly as `Channel::send` does, voice note included, and returns the
    /// event id of the posted message.
    pub(super) async fn send_returning_event_id(
        &self,
        message: &SendMessage,
    ) -> Result<OwnedEventId> {
        let client = self.ensure_client().await?;
        let event_id = outbound::send(&self.outbox(client), message).await?;
        if self.should_voice(client, message).await {
            let anchor = self.voice_thread_anchor(message);
            self.deliver_voice_note(client, &message.recipient, &message.content, anchor)
                .await;
        }
        Ok(event_id)
    }
}
