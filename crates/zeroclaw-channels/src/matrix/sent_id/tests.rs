use matrix_sdk::ruma::event_id;
use zeroclaw_api::channel::{Channel, SendMessage};
use zeroclaw_config::schema::MatrixConfig;

use crate::matrix::inbound_trust_tests::{Harness, test_room};

#[tokio::test]
async fn send_returning_id_returns_the_event_id_the_homeserver_answered_with() {
    let harness = Harness::with_config(MatrixConfig::default()).await;
    let matrix = &harness.matrix;
    matrix.mock_room_state_encryption().plain().mount().await;
    matrix
        .mock_room_send()
        .ok(event_id!("$posted:localhost"))
        .expect(1)
        .mount()
        .await;

    let id = harness
        .channel()
        .send_returning_id(&SendMessage::new("New item #42", test_room().as_str()))
        .await
        .expect("the message is sent");

    assert_eq!(id.as_deref(), Some("$posted:localhost"));
}
