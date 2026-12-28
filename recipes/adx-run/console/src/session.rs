//! Signed, single-process sessions; tokens are never retained in session records.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    PlatformAdmin,
    TenantAdmin,
}
#[derive(Clone, Serialize)]
pub struct SessionRecord {
    pub session_id: String,
    pub subject_id: String,
    pub role: Role,
    pub tenant_id: Option<String>,
    pub created_at: u64,
    pub expires_at: u64,
}
#[derive(Deserialize)]
struct LoginFields {
    login_type: Role,
    #[serde(default, deserialize_with = "principal_id")]
    admin_id: Option<String>,
    #[serde(default, deserialize_with = "principal_id")]
    tenant_id: Option<String>,
    token: String,
}

// Omission selects the other role. An explicit null is not a principal.
fn principal_id<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

pub enum LoginInput {
    PlatformAdmin { admin_id: String, token: String },
    TenantAdmin { tenant_id: String, token: String },
}

impl<'de> Deserialize<'de> for LoginInput {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        let input: LoginFields = adx_core::compat::object(input)?;
        let token = input.token;
        match (input.login_type, input.admin_id, input.tenant_id) {
            (Role::PlatformAdmin, Some(admin_id), None) => {
                Ok(Self::PlatformAdmin { admin_id, token })
            }
            (Role::TenantAdmin, None, Some(tenant_id)) => {
                Ok(Self::TenantAdmin { tenant_id, token })
            }
            _ => Err(serde::de::Error::custom(
                "login requires exactly one matching identity",
            )),
        }
    }
}

#[derive(Debug)]
pub enum LoginError {
    InvalidCredentials,
    Capacity,
}
use LoginError::InvalidCredentials;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum LoginBucket {
    Admin(String),
    Tenant(String),
    Unknown,
}

pub struct SessionRegistry {
    secret: Vec<u8>,
    ttl: u64,
    admins: BTreeMap<String, String>,
    tenants: BTreeMap<String, String>,
    attempts: Mutex<BTreeMap<LoginBucket, VecDeque<Instant>>>,
    sessions: Mutex<BTreeMap<String, SessionRecord>>,
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |v| v.as_secs())
}
impl SessionRegistry {
    pub fn new(
        secret: Vec<u8>,
        ttl: u64,
        admins: BTreeMap<String, String>,
        tenants: BTreeMap<String, String>,
    ) -> Result<Self, String> {
        if secret.len() < 32
            || ttl == 0
            || admins
                .values()
                .chain(tenants.values())
                .any(|v| hex::decode(v).is_err() || v.len() != 64)
        {
            return Err("invalid session secret, TTL or token digest".into());
        }
        Ok(Self {
            secret,
            ttl,
            admins,
            tenants,
            attempts: Mutex::default(),
            sessions: Mutex::new(BTreeMap::new()),
        })
    }
    // Independent of upstream pacing. Only configured identities can allocate a bucket.
    // On rejection return whole seconds to wait, rounded up for Retry-After.
    pub(crate) fn admit_login(&self, input: Option<&LoginInput>, now: Instant) -> Result<(), u64> {
        const WINDOW: Duration = Duration::from_secs(60);
        let bucket = match input {
            Some(LoginInput::PlatformAdmin { admin_id, .. })
                if self.admins.contains_key(admin_id) =>
            {
                LoginBucket::Admin(admin_id.clone())
            }
            Some(LoginInput::TenantAdmin { tenant_id, .. })
                if self.tenants.contains_key(tenant_id) =>
            {
                LoginBucket::Tenant(tenant_id.clone())
            }
            _ => LoginBucket::Unknown,
        };
        let mut buckets = self.attempts.lock().map_err(|_| WINDOW.as_secs())?;
        let attempts = buckets.entry(bucket).or_default();
        while attempts
            .front()
            .is_some_and(|at| now.saturating_duration_since(*at) >= WINDOW)
        {
            attempts.pop_front();
        }
        if attempts.len() >= 30 {
            let elapsed = now.saturating_duration_since(attempts[0]);
            return Err(WINDOW.as_secs() - elapsed.as_secs());
        }
        attempts.push_back(now);
        Ok(())
    }
    pub fn login(&self, input: &LoginInput) -> Result<(SessionRecord, String), LoginError> {
        let (id, token, role, tenant_id, expected) = match input {
            LoginInput::PlatformAdmin { admin_id, token } => (
                admin_id,
                token,
                Role::PlatformAdmin,
                None,
                self.admins.get(admin_id),
            ),
            LoginInput::TenantAdmin { tenant_id, token } => (
                tenant_id,
                token,
                Role::TenantAdmin,
                Some(tenant_id.clone()),
                self.tenants.get(tenant_id),
            ),
        };
        let supplied = Sha256::digest(token.as_bytes());
        let digest = expected
            .and_then(|v| hex::decode(v).ok())
            .unwrap_or_else(|| vec![0; 32]);
        if !bool::from(supplied.as_slice().ct_eq(&digest)) || expected.is_none() {
            return Err(InvalidCredentials);
        }
        let created_at = now();
        let record = SessionRecord {
            session_id: uuid::Uuid::new_v4().to_string(),
            subject_id: id.clone(),
            role,
            tenant_id,
            created_at,
            expires_at: created_at.saturating_add(self.ttl),
        };
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.secret).map_err(|_| InvalidCredentials)?;
        mac.update(record.session_id.as_bytes());
        let cookie = format!(
            "{}.{}",
            record.session_id,
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );
        let mut sessions = self.sessions.lock().map_err(|_| InvalidCredentials)?;
        sessions.retain(|_, value| value.expires_at > created_at);
        if sessions.len() >= 1024 {
            return Err(LoginError::Capacity);
        }
        sessions.insert(record.session_id.clone(), record.clone());
        Ok((record, cookie))
    }
    pub fn verify(&self, cookie: &str) -> Option<SessionRecord> {
        self.verify_at(cookie, now())
    }
    pub(crate) fn verify_at(&self, cookie: &str, timestamp: u64) -> Option<SessionRecord> {
        let (id, signature) = cookie.split_once('.')?;
        let signature = URL_SAFE_NO_PAD.decode(signature).ok()?;
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.secret).ok()?;
        mac.update(id.as_bytes());
        mac.verify_slice(&signature).ok()?;
        let mut sessions = self.sessions.lock().ok()?;
        if sessions.get(id)?.expires_at <= timestamp {
            sessions.remove(id);
            return None;
        }
        sessions.get(id).cloned()
    }
    pub fn logout(&self, id: &str) {
        if let Ok(mut sessions) = self.sessions.lock() {
            sessions.remove(id);
        }
    }
}
