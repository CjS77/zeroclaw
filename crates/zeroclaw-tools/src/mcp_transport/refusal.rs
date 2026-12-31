//! Reads why a server refused a request from the body of a non-success HTTP
//! answer.

use super::{parse_jsonrpc_response_text, read_body_bounded_to_string};
use tokio::time::{Duration, timeout};

/// A JSON-RPC error is small, so a longer body is not worth reading.
const MAX_BODY_BYTES: u64 = 64 * 1024;

/// The status alone already answers the request, so a slow body is dropped
/// rather than waited for.
const BODY_TIMEOUT: Duration = Duration::from_secs(5);

/// The JSON-RPC error in `resp`'s body as `: error <code>: <message>`, with
/// the message scrubbed and length-bounded. Empty for any other body, and for
/// one over the size limit or too slow to arrive.
pub(super) async fn jsonrpc_error(resp: reqwest::Response, max_response_bytes: u64) -> String {
    let body = read_body_bounded_to_string(resp, max_response_bytes.min(MAX_BODY_BYTES));
    let Ok(Ok(body)) = timeout(BODY_TIMEOUT, body).await else {
        return String::new();
    };
    parse_jsonrpc_response_text(&body)
        .ok()
        .and_then(|response| response.error)
        .map(|error| {
            let message = zeroclaw_providers::sanitize_api_error(&error.message);
            format!(": error {}: {message}", error.code)
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests;
