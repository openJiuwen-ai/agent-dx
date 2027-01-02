use base64::Engine;
use bytes::Bytes;
use http::{header, Request, StatusCode};
use http_body_util::Empty;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::time::timeout;

const IAM_TIMEOUT: Duration = Duration::from_secs(3);
const HEADER_X_AUTH: &str = "x-auth";
pub const ADX_AUTH_HEADER: &str = "x-adx-auth";

#[derive(Debug, Clone)]
pub struct IngressAuthenticator {
    verifier: Option<Arc<dyn CredentialVerifier>>,
    required: bool,
    fixed_identity: Option<AuthenticatedIdentity>,
    validate_iam: bool,
    allow_unsigned_dev_tokens: bool,
    iam_address: String,
    cache_ttl: Duration,
    cache: Arc<Mutex<HashMap<String, Instant>>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedIdentity {
    pub tenant_id: String,
    pub expires_at_unix: Option<i64>,
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("missing bearer token")]
    Missing,
    #[error("ambiguous credentials: {0}")]
    Ambiguous(String),
    #[error("invalid bearer token: {0}")]
    Invalid(String),
    #[error("bearer token is expired")]
    Expired,
    #[error("IAM validation failed: {0}")]
    IamRejected(String),
    #[error("IAM service is unavailable: {0}")]
    IamUnavailable(String),
}

#[derive(Deserialize)]
struct Claims {
    sub: String,
    #[serde(default)]
    exp: i64,
}

#[derive(Deserialize)]
struct JwtHeader {
    alg: String,
}

impl AuthError {
    pub fn status(&self) -> StatusCode {
        match self {
            Self::IamUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Ambiguous(_) => StatusCode::BAD_REQUEST,
            Self::Missing | Self::Invalid(_) | Self::Expired | Self::IamRejected(_) => {
                StatusCode::UNAUTHORIZED
            }
        }
    }
}

#[async_trait::async_trait]
pub trait CredentialVerifier: Send + Sync + std::fmt::Debug {
    async fn verify(&self, key: &str) -> Result<AuthenticatedIdentity, AuthError>;
}
impl IngressAuthenticator {
    pub fn with_verifier(verifier: Arc<dyn CredentialVerifier>) -> Self {
        let mut auth = Self::disabled();
        auth.required = true;
        auth.verifier = Some(verifier);
        auth
    }

    pub fn new(
        required: bool,
        validate_iam: bool,
        iam_address: impl Into<String>,
        cache_ttl: Duration,
    ) -> Result<Self, AuthError> {
        let iam_address = iam_address.into();
        if required && !validate_iam {
            return Err(AuthError::Invalid(
                "validate_iam=false cannot be used when authentication is required; \
                 configure a CredentialVerifier or IAM validation"
                    .into(),
            ));
        }
        if required && validate_iam && iam_address.trim().is_empty() {
            return Err(AuthError::Invalid(
                "IAM address is required when IAM validation is enabled".into(),
            ));
        }
        Ok(Self {
            verifier: None,
            required,
            fixed_identity: None,
            validate_iam,
            allow_unsigned_dev_tokens: false,
            iam_address,
            cache_ttl,
            cache: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Explicit local-development opt-in: accept structurally valid tokens without
    /// verifying their signature. Never use this for a network-facing deployment.
    pub fn unsafe_dev_accept_unsigned_jwt(required: bool, cache_ttl: Duration) -> Self {
        tracing::warn!(
            "IngressAuthenticator::unsafe_dev_accept_unsigned_jwt enabled: JWT signatures are not verified"
        );
        Self {
            verifier: None,
            required,
            fixed_identity: None,
            validate_iam: false,
            allow_unsigned_dev_tokens: true,
            iam_address: String::new(),
            cache_ttl,
            cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn disabled() -> Self {
        Self::new(false, false, "", Duration::ZERO).expect("disabled auth is valid")
    }

    /// Use the deployment's tenant for all public requests, without examining API Keys.
    pub fn for_unauthenticated_tenant(tenant_id: String) -> Result<Self, AuthError> {
        if tenant_id.is_empty() || tenant_id != tenant_id.trim() {
            return Err(AuthError::Invalid(
                "unauthenticated_tenant must be nonempty without surrounding whitespace".into(),
            ));
        }
        let mut auth = Self::disabled();
        auth.fixed_identity = Some(AuthenticatedIdentity {
            tenant_id,
            expires_at_unix: None,
        });
        Ok(auth)
    }

    pub async fn authenticate_request<B>(&self, request: &Request<B>) -> Result<String, AuthError> {
        self.authenticate_request_with_policy(request, true).await
    }

    /// Use the configured fixed tenant or verify the tenant key in `X-ADX-AUTH`.
    /// Key authentication rejects missing, invalid, or ambiguous credentials.
    pub async fn authenticate_adx_request<B>(
        &self,
        request: &Request<B>,
    ) -> Result<AuthenticatedIdentity, AuthError> {
        if let Some(identity) = &self.fixed_identity {
            return Ok(identity.clone());
        }
        let value =
            unique_header(request, ADX_AUTH_HEADER, "X-ADX-AUTH")?.ok_or(AuthError::Missing)?;
        if value.contains(',') {
            return Err(AuthError::Ambiguous("multiple X-ADX-AUTH values".into()));
        }
        let mut parts = value.split_ascii_whitespace();
        let first = parts.next().ok_or(AuthError::Missing)?;
        let token = if first.eq_ignore_ascii_case("bearer") {
            parts.next().ok_or(AuthError::Missing)?
        } else {
            first
        };
        if parts.next().is_some() {
            return Err(AuthError::Invalid("invalid X-ADX-AUTH value".into()));
        }
        if !self.required {
            return Err(AuthError::Invalid(
                "X-ADX-AUTH requires tenant key authentication".into(),
            ));
        }
        let identity = self
            .authenticate_token_identity(token, request_id(request), true)
            .await?;
        if identity.tenant_id.is_empty() {
            return Err(AuthError::Missing);
        }
        Ok(identity)
    }

    pub async fn authenticate_request_with_policy<B>(
        &self,
        request: &Request<B>,
        required: bool,
    ) -> Result<String, AuthError> {
        self.authenticate_request_identity_with_policy(request, required)
            .await
            .map(|identity| identity.tenant_id)
    }

    pub async fn authenticate_request_identity_with_policy<B>(
        &self,
        request: &Request<B>,
        required: bool,
    ) -> Result<AuthenticatedIdentity, AuthError> {
        if let Some(identity) = &self.fixed_identity {
            return Ok(identity.clone());
        }
        if let Some(identity) = request.extensions().get::<AuthenticatedIdentity>() {
            if identity
                .expires_at_unix
                .is_some_and(|expires| now_unix_seconds() > expires)
            {
                return Err(AuthError::Expired);
            }
            if required && identity.tenant_id.is_empty() {
                return Err(AuthError::Missing);
            }
            return Ok(identity.clone());
        }
        if !self.required {
            return Ok(AuthenticatedIdentity {
                tenant_id: String::new(),
                expires_at_unix: None,
            });
        }
        let Some(token) = request_token(request)? else {
            return if required {
                Err(AuthError::Missing)
            } else {
                Ok(AuthenticatedIdentity {
                    tenant_id: String::new(),
                    expires_at_unix: None,
                })
            };
        };
        self.authenticate_token_identity(token, request_id(request), required)
            .await
    }

    pub async fn authenticate_token(
        &self,
        token: &str,
        request_id: &str,
    ) -> Result<String, AuthError> {
        self.authenticate_token_with_policy(token, request_id, true)
            .await
    }

    pub async fn authenticate_token_with_policy(
        &self,
        token: &str,
        request_id: &str,
        required: bool,
    ) -> Result<String, AuthError> {
        self.authenticate_token_identity(token, request_id, required)
            .await
            .map(|identity| identity.tenant_id)
    }

    async fn authenticate_token_identity(
        &self,
        token: &str,
        request_id: &str,
        required: bool,
    ) -> Result<AuthenticatedIdentity, AuthError> {
        if let Some(identity) = &self.fixed_identity {
            return Ok(identity.clone());
        }
        if !self.required {
            return Ok(AuthenticatedIdentity {
                tenant_id: String::new(),
                expires_at_unix: None,
            });
        }
        if token.trim().is_empty() {
            return if required {
                Err(AuthError::Missing)
            } else {
                Ok(AuthenticatedIdentity {
                    tenant_id: String::new(),
                    expires_at_unix: None,
                })
            };
        }
        if let Some(verifier) = &self.verifier {
            return verifier.verify(token).await;
        }
        if !self.validate_iam && !self.allow_unsigned_dev_tokens {
            return Err(AuthError::Invalid(
                "JWT signature verification is not configured".into(),
            ));
        }
        let claims = parse_claims(token)?;
        if claims.sub.trim().is_empty() {
            return Err(AuthError::Invalid("JWT subject is empty".into()));
        }
        if claims.exp <= 0 {
            return Err(AuthError::Invalid(
                "JWT exp claim is required and must be positive".into(),
            ));
        }
        if now_unix_seconds() > claims.exp {
            return Err(AuthError::Expired);
        }
        if self.validate_iam && !self.cached(token) {
            validate_with_iam(&self.iam_address, token, request_id).await?;
            self.cache
                .lock()
                .unwrap()
                .insert(token.to_owned(), Instant::now());
        }
        Ok(AuthenticatedIdentity {
            tenant_id: claims.sub,
            expires_at_unix: (claims.exp > 0).then_some(claims.exp),
        })
    }

    fn cached(&self, token: &str) -> bool {
        let mut cache = self.cache.lock().unwrap();
        cache.retain(|_, validated_at| validated_at.elapsed() < self.cache_ttl);
        cache.contains_key(token)
    }
}

fn request_token<B>(request: &Request<B>) -> Result<Option<&str>, AuthError> {
    let authorization = unique_header(request, header::AUTHORIZATION, "Authorization")?
        .map(parse_bearer_token)
        .transpose()?;
    let x_auth = unique_header(request, HEADER_X_AUTH, "X-Auth")?
        .map(|value| {
            let token = value.trim();
            if token.is_empty() {
                Err(AuthError::Invalid("X-Auth token is empty".into()))
            } else {
                Ok(token)
            }
        })
        .transpose()?;

    match (authorization, x_auth) {
        (Some(authorization), Some(x_auth)) if authorization != x_auth => Err(
            AuthError::Ambiguous("Authorization and X-Auth contain different tokens".into()),
        ),
        (Some(token), _) | (_, Some(token)) => Ok(Some(token)),
        (None, None) => Ok(None),
    }
}

fn unique_header<'a, B>(
    request: &'a Request<B>,
    name: impl http::header::AsHeaderName,
    display_name: &str,
) -> Result<Option<&'a str>, AuthError> {
    let mut values = request.headers().get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(AuthError::Ambiguous(format!(
            "multiple {display_name} headers"
        )));
    }
    value
        .to_str()
        .map(Some)
        .map_err(|_| AuthError::Invalid(format!("{display_name} is not valid ASCII")))
}

fn parse_bearer_token(value: &str) -> Result<&str, AuthError> {
    let (scheme, token) = value
        .split_once(' ')
        .ok_or_else(|| AuthError::Invalid("Authorization must use Bearer scheme".into()))?;
    let token = token.trim();
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return Err(AuthError::Invalid(
            "Authorization must contain a non-empty Bearer token".into(),
        ));
    }
    Ok(token)
}

fn decode_jwt_segment(segment: &str, label: &str) -> Result<Vec<u8>, AuthError> {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(segment)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(segment))
        .map_err(|error| AuthError::Invalid(format!("decode JWT {label}: {error}")))
}

fn parse_claims(token: &str) -> Result<Claims, AuthError> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(AuthError::Invalid("JWT must contain three segments".into()));
    }
    if parts[2].trim().is_empty() {
        return Err(AuthError::Invalid("JWT signature is missing".into()));
    }
    let header = decode_jwt_segment(parts[0], "header")?;
    let header: JwtHeader = serde_json::from_slice(&header)
        .map_err(|error| AuthError::Invalid(format!("decode JWT header: {error}")))?;
    if header.alg.trim().is_empty() || header.alg.eq_ignore_ascii_case("none") {
        return Err(AuthError::Invalid(
            "JWT alg=none or empty algorithm is not allowed".into(),
        ));
    }
    let payload = decode_jwt_segment(parts[1], "payload")?;
    serde_json::from_slice(&payload)
        .map_err(|error| AuthError::Invalid(format!("decode JWT claims: {error}")))
}

fn request_id<B>(request: &Request<B>) -> &str {
    request
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

pub(super) fn now_unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub(super) async fn validate_with_iam(
    iam_address: &str,
    token: &str,
    request_id: &str,
) -> Result<(), AuthError> {
    let endpoint = iam_address
        .trim()
        .trim_start_matches("http://")
        .trim_end_matches('/');
    if endpoint.is_empty() || endpoint.contains('/') {
        return Err(AuthError::IamUnavailable(
            "IAM address must be an HTTP host:port".into(),
        ));
    }
    let stream = timeout(IAM_TIMEOUT, TcpStream::connect(endpoint))
        .await
        .map_err(|_| AuthError::IamUnavailable("connect timeout".into()))?
        .map_err(|error| AuthError::IamUnavailable(error.to_string()))?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|error| AuthError::IamUnavailable(error.to_string()))?;
    tokio::spawn(adx_observability::trace::with_current_context(async move {
        if let Err(error) = connection.await {
            tracing::debug!(%error, "IAM validation connection closed");
        }
    }));
    let request = Request::builder()
        .method("GET")
        .uri("/iam-server/v1/token/auth")
        .header(header::HOST, endpoint)
        .header("x-auth", token)
        .header("x-request-id", request_id)
        .body(Empty::<Bytes>::new())
        .map_err(|error| AuthError::IamUnavailable(error.to_string()))?;
    let response = timeout(IAM_TIMEOUT, sender.send_request(request))
        .await
        .map_err(|_| AuthError::IamUnavailable("request timeout".into()))?
        .map_err(|error| AuthError::IamUnavailable(error.to_string()))?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(AuthError::IamRejected(response.status().to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unauthenticated_tenant_ignores_request_identity_and_credentials() {
        let auth = IngressAuthenticator::for_unauthenticated_tenant("local".into()).unwrap();
        let mut request = Request::builder().body(()).unwrap();
        assert_eq!(auth.authenticate_request(&request).await.unwrap(), "local");
        request
            .headers_mut()
            .insert("Authorization", "invalid".parse().unwrap());
        request
            .headers_mut()
            .insert("X-Auth", "another-key".parse().unwrap());
        request.extensions_mut().insert(AuthenticatedIdentity {
            tenant_id: "other".into(),
            expires_at_unix: Some(1),
        });
        assert_eq!(auth.authenticate_request(&request).await.unwrap(), "local");
        assert_eq!(auth.authenticate_token("", "test").await.unwrap(), "local");
        for tenant in ["", " ", " local", "local "] {
            assert!(IngressAuthenticator::for_unauthenticated_tenant(tenant.into()).is_err());
        }
    }

    fn token(payload: &str) -> String {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"RS256","typ":"JWT"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(payload);
        format!("{header}.{payload}.signature")
    }

    #[tokio::test]
    async fn adx_auth_uses_fixed_tenant_without_inspecting_credentials() {
        let auth = IngressAuthenticator::for_unauthenticated_tenant("local".into()).unwrap();
        let mut request = Request::new(());
        let fixed = AuthenticatedIdentity {
            tenant_id: "local".into(),
            expires_at_unix: None,
        };
        assert_eq!(
            auth.authenticate_adx_request(&request).await.unwrap(),
            fixed
        );
        request
            .headers_mut()
            .insert(ADX_AUTH_HEADER, "invalid, ambiguous".parse().unwrap());
        assert_eq!(
            auth.authenticate_adx_request(&request).await.unwrap(),
            fixed
        );
    }

    #[tokio::test]
    async fn adx_auth_requires_verified_key_identity_in_key_mode() {
        let valid = token(r#"{"sub":"tenant-a","exp":4102444800}"#);
        let auth = IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(true, Duration::ZERO);
        for value in [valid.clone(), format!("Bearer {valid}")] {
            let request = Request::builder()
                .header(ADX_AUTH_HEADER, value)
                .header(header::AUTHORIZATION, "opaque business credential")
                .body(())
                .unwrap();
            assert_eq!(
                auth.authenticate_adx_request(&request)
                    .await
                    .unwrap()
                    .tenant_id,
                "tenant-a"
            );
        }
        let request = Request::builder()
            .header(ADX_AUTH_HEADER, token(r#"{"sub":"tenant-a","exp":1}"#))
            .body(())
            .unwrap();
        assert!(matches!(
            auth.authenticate_adx_request(&request).await,
            Err(AuthError::Expired)
        ));
    }

    #[tokio::test]
    async fn extracts_subject_from_bearer_token() {
        let auth =
            IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(true, Duration::from_secs(30));
        let request = Request::builder()
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", token(r#"{"sub":"tenant-a","exp":4102444800}"#)),
            )
            .body(())
            .unwrap();
        assert_eq!(
            auth.authenticate_request(&request).await.unwrap(),
            "tenant-a"
        );
    }

    #[tokio::test]
    async fn accepts_x_auth_compatibility_header() {
        let auth =
            IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(true, Duration::from_secs(30));
        let request = Request::builder()
            .header("X-Auth", token(r#"{"sub":"tenant-a","exp":4102444800}"#))
            .body(())
            .unwrap();
        assert_eq!(
            auth.authenticate_request(&request).await.unwrap(),
            "tenant-a"
        );
    }

    #[tokio::test]
    async fn accepts_matching_authorization_and_x_auth() {
        let auth =
            IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(true, Duration::from_secs(30));
        let token = token(r#"{"sub":"tenant-a","exp":4102444800}"#);
        let request = Request::builder()
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header("X-Auth", &token)
            .body(())
            .unwrap();
        assert_eq!(
            auth.authenticate_request(&request).await.unwrap(),
            "tenant-a"
        );
    }

    #[tokio::test]
    async fn rejects_conflicting_authorization_and_x_auth() {
        let auth =
            IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(true, Duration::from_secs(30));
        let request = Request::builder()
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", token(r#"{"sub":"tenant-a","exp":4102444800}"#)),
            )
            .header("X-Auth", token(r#"{"sub":"tenant-b","exp":4102444800}"#))
            .body(())
            .unwrap();
        let error = auth.authenticate_request(&request).await.unwrap_err();
        assert!(matches!(error, AuthError::Ambiguous(_)));
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn rejects_identity_headers_without_bearer_token() {
        let auth =
            IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(true, Duration::from_secs(30));
        let request = Request::builder()
            .header("x-adx-instance-id", "spoofed")
            .body(())
            .unwrap();
        assert!(matches!(
            auth.authenticate_request(&request).await,
            Err(AuthError::Missing)
        ));
    }

    #[tokio::test]
    async fn optional_auth_accepts_anonymous_but_validates_supplied_token() {
        let auth =
            IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(true, Duration::from_secs(30));
        let anonymous = Request::new(());
        assert_eq!(
            auth.authenticate_request_with_policy(&anonymous, false)
                .await
                .unwrap(),
            ""
        );

        let authenticated = Request::builder()
            .header("X-Auth", token(r#"{"sub":"tenant-a","exp":4102444800}"#))
            .body(())
            .unwrap();
        assert_eq!(
            auth.authenticate_request_with_policy(&authenticated, false)
                .await
                .unwrap(),
            "tenant-a"
        );

        let invalid = Request::builder()
            .header(header::AUTHORIZATION, "Bearer invalid")
            .body(())
            .unwrap();
        assert!(matches!(
            auth.authenticate_request_with_policy(&invalid, false).await,
            Err(AuthError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn required_auth_rejects_unsigned_jwt_mode() {
        let error =
            IngressAuthenticator::new(true, false, "", Duration::from_secs(30)).unwrap_err();
        assert!(matches!(error, AuthError::Invalid(_)));
        let error = IngressAuthenticator::new(true, true, "", Duration::from_secs(30)).unwrap_err();
        assert!(matches!(error, AuthError::Invalid(_)));
    }

    #[tokio::test]
    async fn dev_mode_rejects_forged_alg_none_missing_signature_and_invalid_exp() {
        let auth = IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(true, Duration::ZERO);

        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"none","typ":"JWT"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"sub":"victim-tenant","exp":4102444800}"#);
        for token in [
            format!("{header}.{payload}.x"),
            format!("{header}.{payload}."),
            token(r#"{"sub":"victim-tenant","exp":0}"#),
        ] {
            let request = Request::builder()
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(())
                .unwrap();
            assert!(matches!(
                auth.authenticate_request(&request).await,
                Err(AuthError::Invalid(_))
            ));
        }

        let expired = Request::builder()
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", token(r#"{"sub":"victim-tenant","exp":1}"#)),
            )
            .body(())
            .unwrap();
        assert!(matches!(
            auth.authenticate_request(&expired).await,
            Err(AuthError::Expired)
        ));
    }
}
