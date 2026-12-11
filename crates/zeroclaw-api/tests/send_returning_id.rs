//! `Channel::send_returning_id` on a channel that implements only `send`.

use std::sync::Mutex;

use async_trait::async_trait;
use zeroclaw_api::attribution::{Attributable, ChannelKind, Role};
use zeroclaw_api::channel::{Channel, ChannelMessage, SendMessage};

/// Records what it sends, and knows no id for it.
#[derive(Default)]
struct SendOnly {
    sent: Mutex<Vec<String>>,
}

impl Attributable for SendOnly {
    fn role(&self) -> Role {
        Role::Channel(ChannelKind::Telegram)
    }

    fn alias(&self) -> &str {
        "test"
    }
}

#[async_trait]
impl Channel for SendOnly {
    fn name(&self) -> &str {
        "send-only"
    }

    async fn send(&self, message: &SendMessage) -> anyhow::Result<()> {
        self.sent
            .lock()
            .expect("unpoisoned")
            .push(message.content.clone());
        Ok(())
    }

    async fn listen(&self, _tx: tokio::sync::mpsc::Sender<ChannelMessage>) -> anyhow::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_channel_that_implements_only_send_sends_and_returns_no_id() {
    let channel = SendOnly::default();

    let id = channel
        .send_returning_id(&SendMessage::new("hello", "room"))
        .await
        .expect("the message is sent");

    assert_eq!(id, None);
    assert_eq!(*channel.sent.lock().expect("unpoisoned"), ["hello"]);
}
