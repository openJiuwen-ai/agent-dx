//! At-rest protection for configured inline access header values.
//!
//! Persisted control records and local journals carry the environment spec,
//! which may include request header values supplied at create time. Those
//! values are sealed with AES-256-GCM under a platform-level key before the
//! record is written and unsealed after it is read. Only the storage
//! boundaries call these helpers; in-memory specs and wire protobufs keep
//! plaintext values for request adjudication.
use crate::{Error, Result};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN};
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::Value;
use std::fmt;
use std::path::Path;
use std::sync::OnceLock;

const KEY_BYTES: usize = 32;
const TAG_BYTES: usize = 16;
const PREFIX: &str = "adx-enc:v1:";
const FINGERPRINT_PREFIX: &str = "adx-fp:v1:";
const AAD_PREFIX: &[u8] = b"adx inline access header v1\0";
const FINGERPRINT_DOMAIN: &[u8] = b"adx inline access header fingerprint v1\0";
const HEADER_FIELD: &str = "setRequestHeaders";

static STORAGE_KEY: OnceLock<AccessSecretKey> = OnceLock::new();

/// Platform key used to seal persisted inline access header values.
#[derive(Clone, PartialEq, Eq)]
pub struct AccessSecretKey([u8; KEY_BYTES]);

impl fmt::Debug for AccessSecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AccessSecretKey([redacted])")
    }
}

impl AccessSecretKey {
    /// Load a 32-byte raw key or a 64-character hexadecimal key.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let trimmed = trim_ascii(bytes);
        let key = if trimmed.len() == KEY_BYTES * 2 {
            decode_hex(trimmed)
                .and_then(|decoded| <[u8; KEY_BYTES]>::try_from(decoded).ok())
                .ok_or_else(|| Error::Invalid("invalid access encryption key".into()))?
        } else if bytes.len() == KEY_BYTES {
            let mut key = [0_u8; KEY_BYTES];
            key.copy_from_slice(bytes);
            key
        } else {
            return Err(Error::Invalid(
                "access encryption key must be 32 raw bytes or 64 hexadecimal characters".into(),
            ));
        };
        if key.iter().all(|byte| *byte == 0) {
            return Err(Error::Invalid(
                "access encryption key must not be all zero".into(),
            ));
        }
        Ok(Self(key))
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path)
            .map_err(|_| Error::Invalid("cannot read access encryption key file".into()))?;
        Self::from_bytes(&bytes)
    }

    fn key(&self) -> Result<LessSafeKey> {
        let unbound = UnboundKey::new(&AES_256_GCM, &self.0)
            .map_err(|_| Error::Unavailable("access header encryption unavailable".into()))?;
        Ok(LessSafeKey::new(unbound))
    }

    fn seal(&self, header_name: &str, value: &str) -> Result<String> {
        let mut nonce_bytes = [0_u8; NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce_bytes)
            .map_err(|_| Error::Unavailable("access header encryption failed".into()))?;
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        let mut sealed = value.as_bytes().to_vec();
        self.key()?
            .seal_in_place_append_tag(nonce, Aad::from(aad(header_name)), &mut sealed)
            .map_err(|_| Error::Unavailable("access header encryption failed".into()))?;
        let mut encoded = Vec::with_capacity(NONCE_LEN + sealed.len());
        encoded.extend_from_slice(&nonce_bytes);
        encoded.extend_from_slice(&sealed);
        Ok(format!("{PREFIX}{}", encode_hex(&encoded)))
    }

    fn unseal(&self, header_name: &str, encoded: &str) -> Result<String> {
        let hex = encoded.strip_prefix(PREFIX).ok_or_else(|| {
            Error::Unavailable("persisted access header value is not encrypted".into())
        })?;
        let mut bytes = decode_hex(hex.as_bytes())
            .ok_or_else(|| Error::Unavailable("persisted access header value is corrupt".into()))?;
        if bytes.len() < NONCE_LEN + TAG_BYTES {
            return Err(Error::Unavailable(
                "persisted access header value is corrupt".into(),
            ));
        }
        let nonce_bytes: [u8; NONCE_LEN] = bytes[..NONCE_LEN]
            .try_into()
            .map_err(|_| Error::Unavailable("persisted access header value is corrupt".into()))?;
        let mut ciphertext = bytes.split_off(NONCE_LEN);
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        let plaintext = self
            .key()?
            .open_in_place(nonce, Aad::from(aad(header_name)), &mut ciphertext)
            .map_err(|_| {
                Error::Unavailable("persisted access header value cannot be decrypted".into())
            })?;
        String::from_utf8(plaintext.to_vec())
            .map_err(|_| Error::Unavailable("persisted access header value is corrupt".into()))
    }
}

/// Install the process-wide platform key used by persisted control records and
/// local journals. Reinstalling the identical key is idempotent.
pub fn install_access_key(key: AccessSecretKey) -> Result<()> {
    if let Some(existing) = STORAGE_KEY.get() {
        return if existing == &key {
            Ok(())
        } else {
            Err(Error::Invalid(
                "a different access encryption key is already installed".into(),
            ))
        };
    }
    STORAGE_KEY
        .set(key)
        .map_err(|_| Error::Invalid("access encryption key already installed".into()))
}

fn installed_key() -> Result<&'static AccessSecretKey> {
    STORAGE_KEY.get().ok_or_else(|| {
        Error::Unavailable("inline access header encryption key is not configured".into())
    })
}

/// Whether the process-wide key needed to persist configured header values
/// has been installed.
pub fn access_encryption_key_configured() -> bool {
    STORAGE_KEY.get().is_some()
}

fn aad(header_name: &str) -> Vec<u8> {
    let mut aad = Vec::with_capacity(AAD_PREFIX.len() + header_name.len());
    aad.extend_from_slice(AAD_PREFIX);
    aad.extend_from_slice(header_name.as_bytes());
    aad
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |index| index + 1);
    &bytes[start..end]
}

fn encode_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[usize::from(byte >> 4)] as char);
        output.push(DIGITS[usize::from(byte & 0x0f)] as char);
    }
    output
}

fn decode_hex(bytes: &[u8]) -> Option<Vec<u8>> {
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let nibble = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    };
    let mut output = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        output.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    Some(output)
}

enum Transform {
    Seal,
    Unseal,
    Redact,
    Fingerprint,
}

fn transform(value: &mut Value, mode: &Transform, key: Option<&AccessSecretKey>) -> Result<()> {
    match value {
        Value::Object(map) => {
            if let Some(Value::Object(headers)) = map.get_mut(HEADER_FIELD) {
                for (name, value) in headers.iter_mut() {
                    let Value::String(secret) = value else {
                        return Err(Error::Invalid(
                            "inline access header value must be a string".into(),
                        ));
                    };
                    match mode {
                        Transform::Seal => {
                            *secret = key
                                .ok_or_else(|| {
                                    Error::Unavailable(
                                        "inline access header encryption key is not configured"
                                            .into(),
                                    )
                                })?
                                .seal(name, secret)?;
                        }
                        Transform::Unseal => {
                            *secret = key
                                .ok_or_else(|| {
                                    Error::Unavailable(
                                        "inline access header encryption key is not configured"
                                            .into(),
                                    )
                                })?
                                .unseal(name, secret)?;
                        }
                        Transform::Redact => secret.clear(),
                        Transform::Fingerprint => {
                            let key = key.ok_or_else(|| {
                                Error::Unavailable(
                                    "inline access header encryption key is not configured".into(),
                                )
                            })?;
                            let mut input = Vec::with_capacity(
                                FINGERPRINT_DOMAIN.len() + name.len() + 1 + secret.len(),
                            );
                            input.extend_from_slice(FINGERPRINT_DOMAIN);
                            input.extend_from_slice(name.as_bytes());
                            input.push(0);
                            input.extend_from_slice(secret.as_bytes());
                            let signing_key = hmac::Key::new(hmac::HMAC_SHA256, &key.0);
                            let tag = hmac::sign(&signing_key, &input);
                            *secret = format!("{FINGERPRINT_PREFIX}{}", encode_hex(tag.as_ref()));
                        }
                    }
                }
            }
            for child in map.values_mut() {
                transform(child, mode, key)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                transform(item, mode, key)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn transform_json(raw: &str, mode: Transform) -> Result<String> {
    if !raw.contains(HEADER_FIELD) {
        return Ok(raw.to_owned());
    }
    let key = match mode {
        Transform::Seal | Transform::Unseal | Transform::Fingerprint => Some(installed_key()?),
        Transform::Redact => None,
    };
    let mut value: Value = serde_json::from_str(raw)
        .map_err(|_| Error::Unavailable("persisted access header JSON is invalid".into()))?;
    transform(&mut value, &mode, key)?;
    serde_json::to_string(&value)
        .map_err(|_| Error::Unavailable("persisted access header JSON is invalid".into()))
}

/// Seal every configured inline access header value in a JSON record.
pub fn seal_access_headers_json(raw: &str) -> Result<String> {
    transform_json(raw, Transform::Seal)
}

/// Unseal every configured inline access header value in a JSON record.
pub fn unseal_access_headers_json(raw: &str) -> Result<String> {
    transform_json(raw, Transform::Unseal)
}

/// Replace configured header values with empty strings for digest calculation
/// so persisted receipts never depend on the secret values.
pub fn redact_access_headers_json(raw: &str) -> Result<String> {
    transform_json(raw, Transform::Redact)
}

/// Replace configured header values with deterministic keyed fingerprints so a
/// digest can distinguish changed values without exposing or making them
/// guessable from the digest alone.
pub fn fingerprint_access_headers_json(raw: &str) -> Result<String> {
    transform_json(raw, Transform::Fingerprint)
}

/// Unseal configured header values in an already parsed JSON value.
pub fn unseal_access_headers_value(value: &mut Value) -> Result<()> {
    transform(value, &Transform::Unseal, Some(installed_key()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> AccessSecretKey {
        AccessSecretKey::from_bytes(&[7_u8; KEY_BYTES]).unwrap()
    }

    #[test]
    fn key_accepts_raw_or_hex_and_redacts_debug() {
        let raw = AccessSecretKey::from_bytes(&[3_u8; KEY_BYTES]).unwrap();
        let hex_source = format!("{}\n", encode_hex(&[3_u8; KEY_BYTES]));
        let hex = AccessSecretKey::from_bytes(hex_source.as_bytes()).unwrap();
        assert_eq!(raw, hex);
        assert_eq!(format!("{raw:?}"), "AccessSecretKey([redacted])");
        assert!(AccessSecretKey::from_bytes(&[0_u8; KEY_BYTES]).is_err());
        assert!(AccessSecretKey::from_bytes(b"short").is_err());
    }

    #[test]
    fn seal_unseal_round_trip_and_redaction() {
        let key = key();
        let raw = r#"{"spec":{"access":{"inlinePolicy":{"rules":[{"match":{"host":"api.example.test"},"setRequestHeaders":{"X-API-Key":"secret-value","X-Source":"build"}}]}}}}"#;
        let mut value: Value = serde_json::from_str(raw).unwrap();
        transform(&mut value, &Transform::Seal, Some(&key)).unwrap();
        let sealed = serde_json::to_string(&value).unwrap();
        assert!(!sealed.contains("secret-value"));
        assert!(!sealed.contains("build"));
        assert!(sealed.contains("adx-enc:v1:"));
        let mut reopened: Value = serde_json::from_str(&sealed).unwrap();
        transform(&mut reopened, &Transform::Unseal, Some(&key)).unwrap();
        assert_eq!(reopened, serde_json::from_str::<Value>(raw).unwrap());

        let mut redacted: Value = serde_json::from_str(raw).unwrap();
        transform(&mut redacted, &Transform::Redact, None).unwrap();
        let rendered = serde_json::to_string(&redacted).unwrap();
        assert!(!rendered.contains("secret-value"));
        assert!(!rendered.contains("build"));
        assert!(rendered.contains("X-API-Key"));
    }

    #[test]
    fn missing_key_plaintext_empty_and_tampered_values_fail_closed() {
        let key = key();
        let raw = r#"{"setRequestHeaders":{"X-API-Key":"secret-value"}}"#;
        let mut value: Value = serde_json::from_str(raw).unwrap();
        let missing = transform(&mut value, &Transform::Seal, None).unwrap_err();
        assert!(missing.to_string().contains("not configured"));
        let mut plaintext_value: Value = serde_json::from_str(raw).unwrap();
        transform(&mut plaintext_value, &Transform::Unseal, Some(&key)).unwrap_err();
        for bad in ["", "secret-value", "adx-enc:v1:zz"] {
            let mut value = serde_json::json!({"setRequestHeaders": {"X-API-Key": bad}});
            transform(&mut value, &Transform::Unseal, Some(&key)).unwrap_err();
        }

        let mut sealed_value: Value = serde_json::from_str(raw).unwrap();
        transform(&mut sealed_value, &Transform::Seal, Some(&key)).unwrap();
        let sealed = sealed_value["setRequestHeaders"]["X-API-Key"]
            .as_str()
            .unwrap()
            .to_string();
        let mut tampered = sealed_value.clone();
        let mut bytes = decode_hex(sealed.strip_prefix(PREFIX).unwrap().as_bytes()).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        tampered["setRequestHeaders"]["X-API-Key"] =
            Value::String(format!("{PREFIX}{}", encode_hex(&bytes)));
        transform(&mut tampered, &Transform::Unseal, Some(&key)).unwrap_err();

        let other = AccessSecretKey::from_bytes(&[9_u8; KEY_BYTES]).unwrap();
        let mut wrong_key = sealed_value.clone();
        transform(&mut wrong_key, &Transform::Unseal, Some(&other)).unwrap_err();

        let mut renamed = sealed_value;
        let value = renamed["setRequestHeaders"]
            .as_object_mut()
            .unwrap()
            .remove("X-API-Key")
            .unwrap();
        renamed["setRequestHeaders"]["X-Other"] = value;
        transform(&mut renamed, &Transform::Unseal, Some(&key)).unwrap_err();
    }

    #[test]
    fn fingerprint_is_deterministic_sensitive_and_keyed() {
        let key = key();
        let raw = r#"{"setRequestHeaders":{"X-API-Key":"secret-value","X-Source":"build"}}"#;
        let mut first: Value = serde_json::from_str(raw).unwrap();
        transform(&mut first, &Transform::Fingerprint, Some(&key)).unwrap();
        let mut second: Value = serde_json::from_str(raw).unwrap();
        transform(&mut second, &Transform::Fingerprint, Some(&key)).unwrap();
        assert_eq!(first, second);
        let rendered = serde_json::to_string(&first).unwrap();
        assert!(rendered.contains("adx-fp:v1:"));
        assert!(!rendered.contains("secret-value"));

        let mut changed: Value = serde_json::from_str(
            r#"{"setRequestHeaders":{"X-API-Key":"other-secret","X-Source":"build"}}"#,
        )
        .unwrap();
        transform(&mut changed, &Transform::Fingerprint, Some(&key)).unwrap();
        assert_ne!(first, changed);

        let other = AccessSecretKey::from_bytes(&[9_u8; KEY_BYTES]).unwrap();
        let mut keyed_elsewhere: Value = serde_json::from_str(raw).unwrap();
        transform(&mut keyed_elsewhere, &Transform::Fingerprint, Some(&other)).unwrap();
        assert_ne!(first, keyed_elsewhere);

        let mut missing: Value = serde_json::from_str(raw).unwrap();
        assert!(transform(&mut missing, &Transform::Fingerprint, None).is_err());
    }
}
