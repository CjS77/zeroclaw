//! A refused request, from the server's HTTP answer to the text a tool call
//! gives the model.

use super::super::{
    HttpTransport, McpHttpStatus, McpRequestLifecycle, McpTransportError, SharedMcpTransportConn,
};
use super::{BODY_TIMEOUT, MAX_BODY_BYTES};
use crate::mcp_client::McpRegistry;
use crate::mcp_oauth::{CanonicalResource, McpOAuthManager, TransportOAuth};
use crate::mcp_protocol::JsonRpcRequest;
use crate::mcp_tool::McpToolWrapper;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use wiremock::matchers::{body_partial_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};
use zeroclaw_api::tool::Tool;
use zeroclaw_config::policy::SecurityPolicy;
use zeroclaw_config::schema::{McpServerConfig, McpTransport};

const TOOL_ERROR: &str = "MCP server `remote` error during tool call `read`: MCP server returned";

fn config(url: String) -> McpServerConfig {
    McpServerConfig {
        name: "remote".into(),
        transport: McpTransport::Http,
        url: Some(url),
        ..Default::default()
    }
}

fn refusal_body(message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": 3, "error": {"code": -32021, "message": message}})
}

async fn answer(server: &MockServer, rpc_method: &str, response: ResponseTemplate) {
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": rpc_method})))
        .respond_with(response)
        .mount(server)
        .await;
}

/// Mounts a server whose only tool is `read`, issuing `session` when given.
async fn serve_read_tool(session: Option<&str>) -> MockServer {
    let server = MockServer::start().await;
    let initialized =
        ResponseTemplate::new(200).set_body_json(json!({"jsonrpc": "2.0", "id": 1, "result": {}}));
    let initialized = match session {
        Some(id) => initialized.insert_header("Mcp-Session-Id", id),
        None => initialized,
    };
    answer(&server, "initialize", initialized).await;
    answer(
        &server,
        "notifications/initialized",
        ResponseTemplate::new(202),
    )
    .await;
    let tools = json!([{"name": "read", "description": "d", "inputSchema": {"type": "object"}}]);
    let listed = json!({"jsonrpc": "2.0", "id": 2, "result": {"tools": tools}});
    answer(
        &server,
        "tools/list",
        ResponseTemplate::new(200).set_body_json(listed),
    )
    .await;
    server
}

/// The error text the model is given when `read` is answered with `refusal`.
async fn tool_error(refusal: ResponseTemplate) -> String {
    let server = serve_read_tool(None).await;
    answer(&server, "tools/call", refusal).await;
    let registry = McpRegistry::connect_all(&[config(server.uri())])
        .await
        .expect("connect");
    let name = "remote__read".to_string();
    let def = registry.get_tool_def(&name).await.expect("read is listed");
    let tool = McpToolWrapper::new(
        name,
        def,
        Arc::new(registry),
        Arc::new(SecurityPolicy::default()),
    );
    let result = tool.execute(json!({})).await.expect("a tool result");
    assert!(!result.success);
    result.error.expect("an error text")
}

/// Sends one request straight through the transport to `url`.
async fn send_error(url: String) -> anyhow::Error {
    let transport = HttpTransport::new(&config(url)).expect("transport");
    let lifecycle = McpRequestLifecycle::uncoordinated(0);
    let request = JsonRpcRequest::new(3, "tools/call", json!({}));
    let error = transport
        .send_and_recv(&request, &lifecycle)
        .await
        .expect_err("refused");
    assert_eq!(
        lifecycle.outcome_unknown_epoch(),
        None,
        "the status settles the request, whatever its body"
    );
    error
}

#[tokio::test]
async fn a_jsonrpc_error_body_gives_the_tool_its_code_and_message() {
    let refusal =
        ResponseTemplate::new(403).set_body_json(refusal_body("MissingRequiredClientCapability"));
    assert_eq!(
        tool_error(refusal).await,
        format!("{TOOL_ERROR} HTTP 403 Forbidden: error -32021: MissingRequiredClientCapability")
    );
}

#[tokio::test]
async fn any_other_body_gives_the_tool_the_status_only() {
    let bodies = [
        "<html><body>secret page</body></html>".to_string(),
        String::new(),
        json!({"error": {"code": 403, "message": "not JSON-RPC"}}).to_string(),
        json!({"jsonrpc": "2.0", "id": 3, "result": {}}).to_string(),
    ];
    for body in bodies {
        let refusal = ResponseTemplate::new(403).set_body_string(body.clone());
        assert_eq!(
            tool_error(refusal).await,
            format!("{TOOL_ERROR} HTTP 403 Forbidden"),
            "body: {body}"
        );
    }
}

#[tokio::test]
async fn the_message_is_scrubbed_and_shortened() {
    let message = format!("bad key sk-abcdefghijklmnop1234567890 {}", "x".repeat(2000));
    let refusal = ResponseTemplate::new(400).set_body_json(refusal_body(&message));
    let error = tool_error(refusal).await;
    assert!(!error.contains("abcdefghijklmnop"), "got: {error}");
    assert!(error.len() < 700, "got {} bytes", error.len());
}

#[tokio::test]
async fn a_body_over_the_size_limit_gives_the_status_only() {
    let server = MockServer::start().await;
    let message = "x".repeat(MAX_BODY_BYTES as usize);
    let refusal = ResponseTemplate::new(400).set_body_json(refusal_body(&message));
    answer(&server, "tools/call", refusal).await;
    let error = send_error(server.uri()).await;
    assert_eq!(
        error.to_string(),
        "MCP server returned HTTP 400 Bad Request"
    );
}

#[tokio::test]
async fn a_body_that_never_ends_gives_the_status_only() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    let server = zeroclaw_spawn::spawn!(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut request = [0; 4096];
        let _ = socket.read(&mut request).await;
        socket
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 100\r\n\r\n{")
            .await
            .expect("answer");
        std::future::pending::<()>().await;
    });
    let error = tokio::time::timeout(BODY_TIMEOUT * 2, send_error(url))
        .await
        .expect("the body's time limit ends the wait");
    assert_eq!(error.to_string(), "MCP server returned HTTP 403 Forbidden");
    server.abort();
}

/// 404 and 410 on a session stay the stale-session signal, whatever the body.
#[tokio::test]
async fn a_jsonrpc_error_body_leaves_a_stale_session_stale() {
    for status in [404, 410] {
        let server = MockServer::start().await;
        let refusal = ResponseTemplate::new(status).set_body_json(refusal_body("no session"));
        answer(&server, "tools/call", refusal).await;
        let transport = HttpTransport::new(&config(server.uri())).expect("transport");
        *transport.session_id.lock() = Some("sess-1".into());
        let lifecycle = McpRequestLifecycle::uncoordinated(7);
        let request = JsonRpcRequest::new(3, "tools/call", json!({}));
        let error = transport
            .send_and_recv(&request, &lifecycle)
            .await
            .expect_err("stale");
        assert!(
            matches!(
                error.downcast_ref::<McpTransportError>(),
                Some(McpTransportError::StaleSession { status: seen }) if *seen == status
            ),
            "got: {error:?}"
        );
        assert_eq!(lifecycle.pre_write_epoch(), Some(7), "still replayable");
    }
}

/// The client still re-establishes a stale session and replays the call when
/// the refusal carries a JSON-RPC error.
#[tokio::test]
async fn a_stale_session_with_a_jsonrpc_error_body_is_replayed() {
    let server = serve_read_tool(Some("sess-1")).await;
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/call", "id": 3})))
        .respond_with(ResponseTemplate::new(404).set_body_json(refusal_body("no session")))
        .expect(1)
        .mount(&server)
        .await;
    let replayed = json!({"jsonrpc": "2.0", "id": 4, "result": {"content": []}});
    Mock::given(method("POST"))
        .and(body_partial_json(json!({"method": "tools/call", "id": 4})))
        .respond_with(ResponseTemplate::new(200).set_body_json(replayed))
        .expect(1)
        .mount(&server)
        .await;
    let registry = McpRegistry::connect_all(&[config(server.uri())])
        .await
        .expect("connect");
    registry
        .call_tool("remote__read", json!({}))
        .await
        .expect("replayed on a new session");
    server.verify().await;
}

/// A 401 on `tools/call` with OAuth refreshes the grant once and is not
/// replayed, whatever its body, and stays readable as a 401.
#[tokio::test]
async fn a_jsonrpc_error_body_leaves_the_oauth_401_handling_unchanged() {
    let server = MockServer::start().await;
    let issuer = MockServer::start().await;
    let url = format!("{}/mcp", server.uri());
    let resource = json!({"resource": url, "authorization_servers": [issuer.uri()]});
    Mock::given(method("GET"))
        .and(path("/.well-known/oauth-protected-resource/mcp"))
        .respond_with(ResponseTemplate::new(200).set_body_json(resource))
        .mount(&server)
        .await;
    let metadata = json!({
        "issuer": issuer.uri(),
        "authorization_endpoint": format!("{}/authorize", issuer.uri()),
        "token_endpoint": format!("{}/token", issuer.uri()),
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "response_types_supported": ["code"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none"],
    });
    Mock::given(method("GET"))
        .and(path("/.well-known/oauth-authorization-server"))
        .respond_with(ResponseTemplate::new(200).set_body_json(metadata))
        .mount(&issuer)
        .await;
    let rotated = json!({
        "access_token": "at-2", "refresh_token": "rt-2", "token_type": "Bearer", "expires_in": 3600
    });
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(rotated))
        .expect(1)
        .mount(&issuer)
        .await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(ResponseTemplate::new(401).set_body_json(refusal_body("expired")))
        .expect(1)
        .mount(&server)
        .await;

    let tmp = tempfile::TempDir::new().expect("tmp");
    let launcher = Arc::new(crate::mcp_oauth::browser::SystemBrowserLauncher);
    let manager =
        Arc::new(McpOAuthManager::with_launcher(tmp.path(), true, launcher).expect("manager"));
    let resource =
        CanonicalResource::from_configured(&reqwest::Url::parse(&url).expect("url")).expect("url");
    let grant = zeroclaw_providers::auth::profiles::TokenSet {
        access_token: "at-1".into(),
        refresh_token: Some("rt-1".into()),
        id_token: None,
        expires_at: None,
        token_type: Some("Bearer".into()),
        scope: None,
        dpop_private_key_pkcs8: None,
        oauth_client_id: None,
        oauth_client_secret: None,
    };
    let issuer_url = reqwest::Url::parse(&issuer.uri()).expect("issuer");
    manager
        .seed_authorization(&resource, "cid", &issuer_url, grant)
        .await
        .expect("seed grant");
    let config = McpServerConfig {
        oauth: true,
        ..config(url)
    };
    let oauth = TransportOAuth::new(manager, config.clone(), false);
    let transport = HttpTransport::new_with_oauth(&config, Some(oauth)).expect("transport");

    let request = JsonRpcRequest::new(3, "tools/call", json!({}));
    let error = transport
        .send_and_recv(&request, &McpRequestLifecycle::uncoordinated(0))
        .await
        .expect_err("401 surfaces");
    assert_eq!(
        error.downcast_ref::<McpHttpStatus>().map(|status| status.0),
        Some(reqwest::StatusCode::UNAUTHORIZED)
    );
    server.verify().await;
    issuer.verify().await;
}
