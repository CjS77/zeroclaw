use std::collections::HashMap;
use std::sync::Arc;

use zeroclaw_api::attribution::{Attributable, ChannelKind, Role};
use zeroclaw_api::channel::{Channel, ChannelMessage, LinkUnfurl, SendMessage};
use zeroclaw_config::schema::Config;

use super::deliver_announcement_returning_id;
use crate::orchestrator::tests::{CronChannelRegistryRestore, STARTUP_REGISTRY_TEST_LOCK};
use crate::orchestrator::{CRON_CHANNEL_REGISTRY, deliver_announcement};

const POSTED: &str = "$posted:localhost";
const CREDENTIAL: &str = "zC9vN4mK8pQ2rL7xT5yU1hD6jF0gB3wE";

/// Records what it sends, and answers `send_returning_id` with [`POSTED`].
#[derive(Default)]
struct IdChannel {
    sent: tokio::sync::Mutex<Vec<String>>,
}

impl Attributable for IdChannel {
    fn role(&self) -> Role {
        Role::Channel(ChannelKind::Matrix)
    }

    fn alias(&self) -> &str {
        "test"
    }
}

#[async_trait::async_trait]
impl Channel for IdChannel {
    fn name(&self) -> &str {
        "matrix"
    }

    async fn send(&self, message: &SendMessage) -> anyhow::Result<()> {
        self.sent.lock().await.push(message.content.clone());
        Ok(())
    }

    async fn send_returning_id(&self, message: &SendMessage) -> anyhow::Result<Option<String>> {
        self.send(message).await?;
        Ok(Some(POSTED.to_string()))
    }

    async fn listen(&self, _tx: tokio::sync::mpsc::Sender<ChannelMessage>) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Publishes `channels` as the live registry until the returned guard drops.
fn publish(channels: HashMap<String, Arc<dyn Channel>>) -> CronChannelRegistryRestore {
    let mut registry = CRON_CHANNEL_REGISTRY
        .write()
        .unwrap_or_else(|e| e.into_inner());
    let previous = registry.replace(Arc::new(channels));
    CronChannelRegistryRestore(previous)
}

#[tokio::test]
async fn returns_the_live_channels_id_and_redacts_as_deliver_announcement_does() {
    let _serial = STARTUP_REGISTRY_TEST_LOCK.lock().await;
    let channel = Arc::new(IdChannel::default());
    let live: Arc<dyn Channel> = channel.clone();
    let _restore = publish(HashMap::from([("matrix.test".to_string(), live)]));
    let config = Config::default();
    let output = format!("New item #42. token={CREDENTIAL}");

    let id = deliver_announcement_returning_id(
        &config,
        "matrix.test",
        "!room:localhost",
        None,
        LinkUnfurl::default(),
        &output,
    )
    .await
    .expect("the announcement is sent");
    deliver_announcement(
        &config,
        "matrix.test",
        "!room:localhost",
        None,
        LinkUnfurl::default(),
        &output,
    )
    .await
    .expect("the announcement is sent");

    assert_eq!(id.as_deref(), Some(POSTED));
    let sent = channel.sent.lock().await;
    assert_eq!(sent.len(), 2);
    assert!(!sent[0].contains(CREDENTIAL), "sent: {}", sent[0]);
    assert_eq!(sent[0], sent[1]);
}

#[tokio::test]
#[cfg(feature = "channel-telegram")]
async fn falls_back_to_deliver_announcement_and_returns_no_id_without_a_live_channel() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let _serial = STARTUP_REGISTRY_TEST_LOCK.lock().await;
    let _restore = publish(HashMap::new());
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/bot123:test-token/sendMessage"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"ok": true, "result": {"message_id": 7}})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let mut config = Config::default();
    config.channels.telegram.insert(
        "default".to_string(),
        zeroclaw_config::schema::TelegramConfig {
            enabled: true,
            bot_token: "123:test-token".to_string(),
            api_base_url: server.uri(),
            ..Default::default()
        },
    );

    let id = deliver_announcement_returning_id(
        &config,
        "telegram.default",
        "42",
        None,
        LinkUnfurl::default(),
        "New item #42",
    )
    .await
    .expect("the announcement is sent");

    assert_eq!(id, None);
    server.verify().await;
}
