use adx_core::{Error, Result};

/// Dedicated node-local endpoint: execution-scoped credentials are independent
/// of the deployment's optional component mTLS certificates.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamConfig {
    #[serde(default)]
    pub auth_mode: adx_core::ControlAuthMode,
    pub listen: std::net::SocketAddr,
    pub advertised_address: String,
    // AgentOS B070 still renders key_file on upgrade. Never open or retain its path.
    #[serde(default, rename = "key_file")]
    pub(super) _legacy_key_file: serde::de::IgnoredAny,
}
impl StreamConfig {
    pub fn validate(&self) -> Result<()> {
        if !self.advertised_address.starts_with("http://") {
            return Err(Error::Invalid(
                "runtime control requires an http advertised_address".into(),
            ));
        }
        let endpoint = tonic::transport::Endpoint::from_shared(self.advertised_address.clone())
            .map_err(|_| Error::Invalid("invalid runtime control address".into()))?;
        if endpoint
            .uri()
            .host()
            .and_then(|host| host.parse::<std::net::Ipv4Addr>().ok())
            .is_none()
        {
            return Err(Error::Invalid("runtime control advertised_address must use a node IPv4 address for sandboxd network isolation".into()));
        }
        if endpoint.uri().query().is_some()
            || endpoint
                .uri()
                .authority()
                .is_some_and(|a| a.as_str().contains('@'))
        {
            return Err(Error::Invalid(
                "runtime control address cannot contain credentials or query".into(),
            ));
        }
        Ok(())
    }
}
