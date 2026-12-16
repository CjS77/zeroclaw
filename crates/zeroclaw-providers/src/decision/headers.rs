//! Extra HTTP headers for every System One request, such as a caller token
//! a local credential proxy reads in place of `Authorization`.

use super::SystemOneClient;
use anyhow::{Context, Result};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use std::collections::HashMap;

impl SystemOneClient {
    /// Adds `headers` to every request this client sends, beside the bearer
    /// key, if any.
    ///
    /// # Errors
    ///
    /// Returns an error naming the header if a name or value is not valid HTTP.
    pub fn with_headers(mut self, headers: HashMap<String, String>) -> Result<Self> {
        self.headers = header_map(headers)?;
        Ok(self)
    }
}

fn header_map(headers: HashMap<String, String>) -> Result<HeaderMap> {
    headers
        .into_iter()
        .map(|(name, value)| {
            let header = HeaderName::try_from(name.as_str())
                .with_context(|| format!("invalid header name {name:?}"))?;
            let value = HeaderValue::try_from(value)
                .with_context(|| format!("invalid value for header {name:?}"))?;
            Ok((header, value))
        })
        .collect()
}

#[cfg(test)]
mod tests;
