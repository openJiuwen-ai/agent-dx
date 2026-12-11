use adx_agent_api::Error;
use adx_agent_core::session::SESSION_TTL_HEADER;
use http::{HeaderMap, Uri};

pub(crate) fn ttl(headers: &HeaderMap) -> Result<Option<u32>, Error> {
    let mut values = headers.get_all(SESSION_TTL_HEADER).iter();
    let ttl = values
        .next()
        .map(|value| {
            let raw = value.to_str().map_err(|_| invalid_ttl())?;
            if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(invalid_ttl());
            }
            raw.parse::<u32>().map_err(|_| invalid_ttl())
        })
        .transpose()?;
    if values.next().is_some() {
        return Err(invalid_ttl());
    }
    Ok(ttl)
}

fn invalid_ttl() -> Error {
    Error::Invalid("X-ADX-Session-TTL-Seconds requires one unsigned 32-bit decimal value".into())
}

fn session_field(field: &str) -> bool {
    let name = field.split_once('=').map_or(field, |(name, _)| name);
    url::form_urlencoded::parse(name.as_bytes())
        .next()
        .is_some_and(|(name, _)| name == "sessionId")
}

pub(crate) fn has_session(uri: &Uri) -> bool {
    uri.query()
        .is_some_and(|query| query.split('&').any(session_field))
}

pub(crate) fn session_uri(uri: &Uri) -> Result<(String, Uri), Error> {
    let mut id = None;
    let mut fields = Vec::new();
    for field in uri.query().unwrap_or_default().split('&') {
        if !session_field(field) {
            fields.push(field.to_owned());
            continue;
        }
        if id.is_some() {
            return Err(Error::Invalid("sessionId must occur exactly once".into()));
        }
        let raw = field.split_once('=').map_or("", |(_, value)| value);
        let bytes = raw.as_bytes();
        for (index, byte) in bytes.iter().enumerate() {
            if *byte == b'%'
                && !bytes
                    .get(index + 1..index + 3)
                    .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
            {
                return Err(Error::Invalid("invalid percent escape in sessionId".into()));
            }
        }
        let spaces = raw.replace('+', " ");
        let decoded = percent_encoding::percent_decode_str(&spaces)
            .decode_utf8()
            .map_err(|_| Error::Invalid("sessionId must be valid UTF-8".into()))?;
        adx_agent_core::identifier(&decoded, "sessionId").map_err(Error::Invalid)?;
        let encoded: String = url::form_urlencoded::byte_serialize(decoded.as_bytes()).collect();
        fields.push(format!("sessionId={encoded}"));
        id = Some(decoded.into_owned());
    }
    let id =
        id.ok_or_else(|| Error::Invalid("service alias requires exactly one sessionId".into()))?;
    let uri = format!("{}?{}", uri.path(), fields.join("&"))
        .parse()
        .map_err(|_| Error::Invalid("invalid service backend URI".into()))?;
    Ok((id, uri))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_session_decodes_once_and_preserves_other_query_fields() {
        let uri = "/chat?%73essionId=S%2B%252F+1&raw=%2f&raw=&k"
            .parse()
            .unwrap();
        let (id, uri) = session_uri(&uri).unwrap();
        assert_eq!(id, "S+%2F 1");
        assert_eq!(uri, "/chat?sessionId=S%2B%252F+1&raw=%2f&raw=&k");
        for bad in [
            "/?sessionId=%FF",
            "/?sessionId=%A",
            "/?sessionId=%0A",
            "/?sessionId=+",
            "/?sessionId=x&%73essionId=y",
        ] {
            assert!(session_uri(&bad.parse().unwrap()).is_err());
        }
    }

    #[test]
    fn ttl_accepts_zero_and_rejects_ambiguous_or_out_of_range_values() {
        let mut headers = HeaderMap::new();
        assert_eq!(ttl(&headers).unwrap(), None);
        headers.insert(SESSION_TTL_HEADER, "0".parse().unwrap());
        assert_eq!(ttl(&headers).unwrap(), Some(0));
        headers.append(SESSION_TTL_HEADER, "11".parse().unwrap());
        assert!(ttl(&headers).is_err());
        for invalid in ["", "+1", "-1", "12,30", "4294967296", " 1"] {
            headers.insert(SESSION_TTL_HEADER, invalid.parse().unwrap());
            assert!(ttl(&headers).is_err());
        }
    }
}

use adx_agent_api::request::RequestContext;
use adx_agent_core::{
    activator::ServiceSelector,
    session::{AdmissionRequest, Receipt, ReceiptUpdate, ReceiptUpdateKind},
    target::Target,
    TemplateRef,
};
use data_plane_gateway::ingress::{
    error_response, AccessKind, ForwardEnd, ForwardObserver, Ingress, ProxyBody,
};
use http::{Request, Response};
use hyper::body::Incoming;
use std::{sync::Arc, time::Duration};
use tokio::sync::{oneshot, watch};

use crate::{agent_access::AccessRequest, agent_api::AgentApi, agent_response};

#[derive(Clone)]
pub(crate) struct PreparedSession {
    receipt: Receipt,
    context: Arc<RequestContext>,
}

impl AgentApi {
    pub(crate) async fn prepare_session<B>(
        &self,
        request: &mut Request<B>,
        tenant: &str,
        owner: &str,
        access: &AccessRequest,
    ) -> Result<bool, Error> {
        let Target::Template { name, template_ref } = &access.target else {
            return Ok(false);
        };
        let context = Arc::new(RequestContext::new(self.request_timeout));
        let alias = match template_ref {
            TemplateRef::Version(version) => {
                if access.ttl_seconds.is_some()
                    || (access.binding_id.is_none()
                        && has_session(&access.backend_uri)
                        && self
                            .managed
                            .template(&context, tenant, name, version)
                            .await?
                            .shared_service)
                {
                    return Err(Error::Invalid(
                        "shared sessions require a service alias target".into(),
                    ));
                }
                return Ok(false);
            }
            TemplateRef::Alias(alias) => alias,
        };
        let shared = match self
            .managed
            .alias_config(&context, tenant, name, alias)
            .await
        {
            Ok(snapshot) => snapshot.service_pool.is_some(),
            Err(Error::NotFound | Error::Unsupported(_)) => false,
            Err(error) => return Err(error),
        };
        if !shared || access.binding_id.is_some() {
            if access.ttl_seconds.is_some() || (shared && has_session(&access.backend_uri)) {
                return Err(Error::Invalid(
                    "Session TTL and session access require a service alias without a Binding ID"
                        .into(),
                ));
            }
            return Ok(false);
        }
        if request
            .headers()
            .contains_key(adx_agent_core::parameters::HEADER)
        {
            return Err(Error::Invalid(
                "shared sessions do not accept startup parameters".into(),
            ));
        }
        if request.method() == http::Method::CONNECT {
            return Err(Error::Invalid(
                "shared session access does not accept CONNECT".into(),
            ));
        }
        let (session, uri) = session_uri(&access.backend_uri)?;
        let request_id = match request.headers().get("x-request-id") {
            Some(value) => value
                .to_str()
                .map_err(|_| Error::Invalid("invalid X-Request-Id".into()))?
                .to_owned(),
            None => uuid::Uuid::new_v4().to_string(),
        };
        let admission = AdmissionRequest {
            scope: adx_agent_core::session::SessionScope {
                tenant: tenant.into(),
                template: name.clone(),
                alias: alias.clone(),
                session,
            },
            request_id,
            owner: owner.into(),
            service: ServiceSelector {
                protocol: access.protocol,
                port: access.port,
            },
            ttl_seconds: access.ttl_seconds,
            metadata_digest: Some(AdmissionRequest::metadata_digest(
                request.method().as_str(),
                &uri.to_string(),
            )),
        };
        let admission_started = std::time::Instant::now();
        let result = self.managed.admit_service(&context, &admission).await;
        let outcome = match &result {
            Ok(_) => "admitted",
            Err(Error::AdmissionWaitTimeout) => "wait_timeout",
            Err(Error::OutcomeUnknown(_)) => "unknown",
            Err(_) => "rejected",
        };
        tracing::debug!(
            target: "adx_service_metrics", event = "admission", tenant,
            template = %name, alias = %alias, protocol = ?access.protocol, outcome,
            duration_ms = admission_started.elapsed().as_secs_f64() * 1000.0
        );
        let receipt = result?;
        if receipt.request.request_id != admission.request_id
            || receipt.request.scope != admission.scope
            || receipt.request.owner != admission.owner
        {
            return Err(Error::OutcomeUnknown(
                "admission response identity mismatch".into(),
            ));
        }
        *request.uri_mut() = uri;
        request
            .extensions_mut()
            .insert(PreparedSession { receipt, context });
        Ok(true)
    }

    pub(crate) async fn proxy_session(
        self: &Arc<Self>,
        ingress: &Ingress,
        request: Request<Incoming>,
        prepared: PreparedSession,
    ) -> Response<ProxyBody> {
        let receipt = prepared.receipt;
        let tenant = receipt.request.scope.tenant.clone();
        let route = match ingress
            .resolve_route(
                &receipt.mapping.environment_id,
                receipt.port,
                AccessKind::PortForwarding,
                receipt.request.request_id.clone(),
            )
            .await
        {
            Ok(route)
                if route.tenant_id == tenant
                    && route.target.workload_id == receipt.mapping.runtime_id
                    && !route.needs_resume =>
            {
                route
            }
            Ok(_) => {
                self.finish_session(receipt, ReceiptUpdateKind::Complete);
                return agent_response::session_error_response(Error::Unavailable(
                    "admitted runtime route changed".into(),
                ));
            }
            Err(error) => {
                self.finish_session(receipt, ReceiptUpdateKind::Complete);
                return error_response(error);
            }
        };

        let scope = receipt.request.scope.clone();
        let protocol = receipt.request.service.protocol;
        let start_update = receipt_update(&receipt, ReceiptUpdateKind::Forwarding);
        let (forwarding, forwarded) = oneshot::channel();
        // Own settlement before starting the RPC. A dropped frontend can lose
        // the Forwarding reply even though no upstream request was sent.
        let observer = self.observe_session(receipt, forwarded);
        if let Err(error) = self
            .managed
            .update_receipt(&prepared.context, &start_update)
            .await
        {
            return agent_response::session_error_response(error);
        }
        let _ = forwarding.send(());
        let started = std::time::Instant::now();
        let response = ingress
            .proxy_pinned_http(request, route, &tenant, observer)
            .await;
        tracing::debug!(
            target: "adx_service_metrics", event = "response_headers", tenant,
            template = %scope.template, alias = %scope.alias, ?protocol,
            status = response.status().as_u16(), duration_ms = started.elapsed().as_secs_f64() * 1000.0,
        );
        response
    }

    fn finish_session(self: &Arc<Self>, receipt: Receipt, kind: ReceiptUpdateKind) {
        let api = self.clone();
        tokio::spawn(async move {
            api.report_session(&receipt, kind).await;
        });
    }

    async fn report_session(&self, receipt: &Receipt, kind: ReceiptUpdateKind) {
        let ctx = RequestContext::new(Duration::from_secs(3));
        if let Err(error) = self
            .managed
            .update_receipt(&ctx, &receipt_update(receipt, kind))
            .await
        {
            tracing::warn!(
                %error, request_id = %receipt.request.request_id, %receipt.admission_id,
                ?kind, "Shared request receipt update was not confirmed"
            );
        }
    }

    fn observe_session(
        self: &Arc<Self>,
        receipt: Receipt,
        forwarded: oneshot::Receiver<()>,
    ) -> ForwardObserver {
        let (cancel, cancelled) = watch::channel(false);
        let (completed, mut completion) = oneshot::channel();
        let api = self.clone();
        let started = std::time::Instant::now();
        tokio::spawn(async move {
            let end = if forwarded.await.is_err() {
                Some(ForwardEnd::NotStarted)
            } else {
                let mut renew = tokio::time::interval(Duration::from_secs(5));
                renew.tick().await;
                loop {
                    tokio::select! {
                        biased;
                        result = &mut completion => break result.ok(),
                        _ = renew.tick() => {
                            let context = RequestContext::new(Duration::from_secs(3));
                            if api.managed.update_receipt(&context, &receipt_update(&receipt, ReceiptUpdateKind::Renew)).await.is_err() {
                                break completion.try_recv().ok();
                            }
                        }
                    }
                }
            };
            let kind = match end {
                Some(
                    ForwardEnd::NotStarted | ForwardEnd::Complete | ForwardEnd::DownstreamClosed,
                ) => ReceiptUpdateKind::Complete,
                _ => ReceiptUpdateKind::Suspect,
            };
            tracing::debug!(
                target: "adx_service_metrics", event = "forwarding_ended", tenant = %receipt.request.scope.tenant,
                template = %receipt.request.scope.template, alias = %receipt.request.scope.alias,
                protocol = ?receipt.request.service.protocol, outcome = ?kind,
                duration_ms = started.elapsed().as_secs_f64() * 1000.0,
            );
            let _ = cancel.send(true);
            api.report_session(&receipt, kind).await;
        });
        ForwardObserver::new(cancelled, move |end| {
            let _ = completed.send(end);
        })
    }
}

fn receipt_update(receipt: &Receipt, kind: ReceiptUpdateKind) -> ReceiptUpdate {
    ReceiptUpdate {
        request: receipt.request.clone(),
        admission_id: receipt.admission_id.clone(),
        kind,
    }
}
