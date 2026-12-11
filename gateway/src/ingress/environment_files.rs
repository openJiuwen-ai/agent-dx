//! Shared Execd transport credential configuration for Ingress direct access and command watch.
//! Route authorization already proves tenant ownership before credentials are attached.
use http::Request;
use serde::Deserialize;
use std::sync::Arc;

/// Configuration or initialization failure for shared Execd token injection.
#[derive(Clone, Debug, thiserror::Error)]
pub enum ReadError {
    #[error("Environment runtime unavailable")]
    Runtime,
}

/// Deployment-owned Execd token, private to the shared data plane.
/// Neither this type nor its credential implements Debug/Serialize.
pub struct ExecdAccess {
    pub(crate) port: u16,
    token: http::HeaderValue,
}

impl ExecdAccess {
    /// Validate and store the shared Execd HTTP token for `port`.
    pub fn new(port: u16, token: String) -> Result<Self, ReadError> {
        if port == 0
            || token.is_empty()
            || token.len() > 4096
            || token
                .bytes()
                .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
        {
            return Err(ReadError::Runtime);
        }
        let mut token = http::HeaderValue::from_str(&token).map_err(|_| ReadError::Runtime)?;
        token.set_sensitive(true);
        Ok(Self { port, token })
    }

    /// Attach the Execd token after the caller has authorized the target route.
    pub fn apply_token<B>(&self, request: &mut Request<B>) {
        request.headers_mut().insert("x-auth", self.token.clone());
    }
}

/// Configuration contains the token environment variable name, never inline secrets.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileAccessConfig {
    pub port: u16,
    pub token_env: String,
}

impl FileAccessConfig {
    /// Load the configured Execd token from the process environment.
    pub fn build(self) -> Result<Arc<ExecdAccess>, ReadError> {
        let token = std::env::var(self.token_env).map_err(|_| ReadError::Runtime)?;
        Ok(Arc::new(ExecdAccess::new(self.port, token)?))
    }
}
