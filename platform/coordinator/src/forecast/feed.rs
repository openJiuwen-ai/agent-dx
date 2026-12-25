//! One optional read-only input for the existing primary Coordinator.
use super::ReturnSnapshot;
use reqwest::{header::HeaderValue, Client, Url};
use std::{env, io, path::PathBuf, time::Duration};

pub(super) const MAX_BYTES: usize = 2 << 20;

pub struct ReturnFeed(Source);

enum Source {
    File(PathBuf),
    Remote(Client, Url, HeaderValue),
}

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

impl ReturnFeed {
    pub fn configured() -> io::Result<Option<Self>> {
        let setting = |name| env::var_os(name).filter(|value| !value.is_empty());
        match (
            setting("ADX_RETURN_FILE"),
            setting("ADX_RETURN_URL"),
            setting("ADX_RETURN_TOKEN_FILE"),
        ) {
            (None, None, None) => Ok(None),
            (Some(path), None, None) => Ok(Some(Self(Source::File(path.into())))),
            (None, Some(url), Some(path)) => {
                let token = std::fs::read_to_string(path)?;
                Self::remote(url.to_str().ok_or_else(invalid)?, token.trim()).map(Some)
            }
            _ => Err(invalid()),
        }
    }

    pub fn remote(url: &str, key: &str) -> io::Result<Self> {
        let url = Url::parse(url).map_err(|_| invalid())?;
        let loopback = matches!(url.host_str(), Some("127.0.0.1" | "[::1]"));
        if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/v1/return-forecast"
            || url.query().is_some()
            || url.fragment().is_some()
            || !(32..=512).contains(&key.len())
            || !key.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(invalid());
        }
        let mut auth = HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| invalid())?;
        auth.set_sensitive(true);
        adx_transport::install_crypto_provider();
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(200))
            .build()
            .map_err(|_| invalid())?;
        Ok(Self(Source::Remote(client, url, auth)))
    }

    /// Poll outside the scheduler mutex. A failed poll never extends an old hint.
    pub async fn read(&self) -> io::Result<ReturnSnapshot> {
        match &self.0 {
            Source::File(path) => {
                let path = path.clone();
                tokio::task::spawn_blocking(move || ReturnSnapshot::read(&path))
                    .await
                    .map_err(io::Error::other)?
            }
            Source::Remote(client, url, auth) => {
                let mut response = client
                    .get(url.clone())
                    .header(reqwest::header::AUTHORIZATION, auth.clone())
                    .send()
                    .await
                    .map_err(|_| invalid())?;
                if response.status() != reqwest::StatusCode::OK
                    || response
                        .content_length()
                        .is_some_and(|n| n > MAX_BYTES as u64)
                {
                    return Err(invalid());
                }
                let mut bytes = Vec::new();
                while let Some(chunk) = response.chunk().await.map_err(|_| invalid())? {
                    if chunk.len() > MAX_BYTES - bytes.len() {
                        return Err(invalid());
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Ok(serde_json::from_slice(&bytes)?)
            }
        }
    }
}
