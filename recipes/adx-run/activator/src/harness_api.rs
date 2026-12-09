//! Admission callbacks from template-provided Harnesses. An individual
//! capability authorizes only its tenant, runtime and admission tuple.
use crate::{server::failure, Error, Result};
use adx_agent_core::harness::{AdmissionIdentity, HarnessIntent};
use axum::{
    extract::{Path, State},
    http::{header::AUTHORIZATION, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use sha2::Sha256;

#[derive(Clone)]
pub(crate) struct AdmissionSigner(Hmac<Sha256>);

impl AdmissionSigner {
    pub(crate) fn new(token: &str) -> Result<Self> {
        Ok(Self(Hmac::new_from_slice(token.as_bytes()).map_err(
            |_| Error::Invalid("invalid signing key".into()),
        )?))
    }

    fn mac(&self, id: &AdmissionIdentity) -> Hmac<Sha256> {
        let mut mac = self.0.clone();
        mac.update(b"adx/harness/admission/v1\0");
        mac.update(
            adx_agent_core::encode_key(&[&id.tenant, &id.runtime_id, &id.admission_id]).as_bytes(),
        );
        mac
    }

    pub(crate) fn capability(&self, id: &AdmissionIdentity) -> String {
        URL_SAFE_NO_PAD.encode(self.mac(id).finalize().into_bytes())
    }

    fn permits(&self, headers: &HeaderMap, id: &AdmissionIdentity) -> bool {
        let mut values = headers.get_all(AUTHORIZATION).iter();
        let Some(signature) = values
            .next()
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .and_then(|v| URL_SAFE_NO_PAD.decode(v).ok())
        else {
            return false;
        };
        values.next().is_none() && self.mac(id).verify_slice(&signature).is_ok()
    }
}

pub(super) async fn callback(
    State(s): State<super::server::Service>,
    Path(intent): Path<String>,
    headers: HeaderMap,
    Json(id): Json<AdmissionIdentity>,
) -> Response {
    if let Err(error) = id.validate() {
        return failure(Error::Invalid(error));
    }
    if !s.signer.permits(&headers, &id) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let intent = match intent.as_str() {
        "receive" => HarnessIntent::Receive,
        "complete" => HarnessIntent::Complete,
        "cancel" => HarnessIntent::Cancel,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    let activator = match s.activator() {
        Ok(v) => v,
        Err(e) => return failure(e),
    };
    match tokio::time::timeout(s.timeout, activator.state.harness_admission(&id, intent)).await {
        Ok(Ok(decision)) => Json(decision).into_response(),
        Ok(Err(error)) => failure(error.into()),
        Err(_) => failure(Error::OutcomeUnknown(
            "Harness registration timed out".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn capability_only_authorizes_one_attempt_at_one_runtime() {
        let signer = AdmissionSigner::new("internal-test-key").unwrap();
        let id = AdmissionIdentity::new("t1", "rt-1", "a9");
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {}", signer.capability(&id))
                .parse()
                .unwrap(),
        );
        assert!(signer.permits(&headers, &id));
        for other in [
            AdmissionIdentity::new("t2", "rt-1", "a9"),
            AdmissionIdentity::new("t1", "rt-2", "a9"),
            AdmissionIdentity::new("t1", "rt-1", "a10"),
        ] {
            assert!(!signer.permits(&headers, &other));
        }
    }
}
