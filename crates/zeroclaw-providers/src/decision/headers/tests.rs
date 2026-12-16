use super::super::SystemOneClient;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};
use zeroclaw_api::decision::DecisionModel;

fn token() -> HashMap<String, String> {
    HashMap::from([("X-Caller-Token".to_string(), "secret".to_string())])
}

#[tokio::test]
async fn every_request_carries_the_extra_headers() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/systemone"))
        .and(header("x-caller-token", "secret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "answers": {} })))
        .expect(1)
        .mount(&server)
        .await;
    let client = SystemOneClient::new(&server.uri(), "m", None)
        .unwrap()
        .with_headers(token())
        .unwrap();
    client.ask(json!({}), BTreeMap::new()).await.unwrap();
}

#[test]
fn an_invalid_header_name_is_refused() {
    let bad = HashMap::from([("bad name".to_string(), "v".to_string())]);
    let err = SystemOneClient::new("http://localhost", "m", None)
        .unwrap()
        .with_headers(bad)
        .err()
        .unwrap();
    assert!(err.to_string().contains("bad name"));
}

#[test]
fn an_invalid_header_value_is_refused() {
    let bad = HashMap::from([("X-Caller-Token".to_string(), "line\nbreak".to_string())]);
    let err = SystemOneClient::new("http://localhost", "m", None)
        .unwrap()
        .with_headers(bad)
        .err()
        .unwrap();
    assert!(err.to_string().contains("X-Caller-Token"));
}
