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
    session::{AdmissionRequest, Receipt, ReceiptUpdateKind},
    target::Target,
    TemplateRef,
};
use data_plane_gateway::ingress::{
    error_response, ForwardEnd, ForwardObserver, Ingress, ProxyBody,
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
        let directed = access
            .binding_id
            .as_ref()
            .filter(|id| adx_agent_store::is_pool_binding(id));
        let has_id = has_session(&access.backend_uri);
        if directed.is_some() && matches!(template_ref, TemplateRef::Version(_)) {
            return Err(Error::Invalid("shared member requires its alias".into()));
        }
        if !has_id && directed.is_none() {
            return Ok(false);
        }
        let context = Arc::new(RequestContext::new(self.request_timeout));
        let alias = match template_ref {
            TemplateRef::Version(version) => {
                if request.headers().contains_key(SESSION_TTL_HEADER)
                    || (access.binding_id.is_none()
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
        let shared = self
            .managed
            .shared_alias(&context, tenant, name, alias)
            .await?;
        if !shared {
            if directed.is_some() {
                return Err(Error::Invalid(
                    "shared member requires its owning pool".into(),
                ));
            }
            return Ok(false);
        }
        if access.binding_id.is_some() && directed.is_none() {
            return Err(Error::Invalid(
                "shared session access does not accept a Binding ID".into(),
            ));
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
        let (session, uri) = if has_id {
            session_uri(&access.backend_uri)?
        } else {
            (uuid::Uuid::new_v4().to_string(), access.backend_uri.clone())
        };
        request
            .headers_mut()
            .remove(adx_agent_core::target::BINDING_ID_HEADER);
        let request_id = match request.headers().get("x-request-id") {
            Some(value) => value
                .to_str()
                .map_err(|_| Error::Invalid("invalid X-Request-Id".into()))?
                .to_owned(),
            None => uuid::Uuid::new_v4().to_string(),
        };
        let header = http::HeaderValue::from_str(&request_id)
            .map_err(|_| Error::Invalid("invalid request ID".into()))?;
        request.headers_mut().insert("x-request-id", header);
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
            ttl_seconds: if has_id {
                ttl(request.headers())?
            } else {
                Some(0)
            },
            member_id: directed.cloned(),
            retry_of: None,
            transient: !has_id,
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
        if !same_request(&receipt, &admission) {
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
        let mut receipt = prepared.receipt;
        let tenant = receipt.request.scope.tenant.clone();
        let mut delay = Duration::from_millis(20);
        let mut refreshed = false;
        // Both timestamps come from Redis. Bound the local wait without assuming
        // synchronized clocks. The Forwarding CAS checks the actual lease again.
        let route_deadline = |receipt: &Receipt| {
            let lease = receipt
                .lease_until_unix_ms
                .saturating_sub(receipt.updated_unix_ms);
            prepared
                .context
                .deadline()
                .min(tokio::time::Instant::now() + Duration::from_millis(lease))
        };
        let mut deadline = route_deadline(&receipt);
        let connection = loop {
            use data_plane_gateway::ingress::IngressOpenError;
            // Keep watching during backoff. Only an undirected request needs to
            // periodically recheck whether its original runtime was fenced.
            let retry_at = tokio::time::Instant::now() + delay;
            let route_until = if receipt.request.member_id.is_some() {
                deadline
            } else {
                retry_at.min(deadline)
            };
            let connect = async {
                let route = tokio::time::timeout_at(
                    route_until,
                    ingress.resolve_pinned_route(
                        &receipt.mapping.environment_id,
                        &receipt.mapping.runtime_id,
                        receipt.port,
                        receipt.request.request_id.clone(),
                    ),
                )
                .await
                .map_err(|_| IngressOpenError::RouteChanged)??;
                ingress.connect_pinned_http(route, &tenant).await
            };
            match tokio::time::timeout_at(deadline, connect).await {
                Ok(Ok(connection)) => break connection,
                Ok(Err(
                    error @ (IngressOpenError::Forbidden
                    | IngressOpenError::Auth(_)
                    | IngressOpenError::Draining),
                )) => {
                    self.finish_session(receipt);
                    return error_response(error);
                }
                Err(_) => {
                    self.finish_session(receipt);
                    return agent_response::session_error_response(Error::Unavailable(
                        "route deadline elapsed".into(),
                    ));
                }
                Ok(Err(_)) => {}
            }
            tokio::time::sleep_until(retry_at.min(deadline)).await;
            if tokio::time::Instant::now() >= deadline {
                self.finish_session(receipt);
                return agent_response::session_error_response(Error::Unavailable(
                    "no route to admitted runtime".into(),
                ));
            }
            delay = (delay * 2).min(Duration::from_millis(500));
            if !refreshed {
                refreshed = true;
                continue;
            }
            // Only a fenced, never-forwarded receipt on a stopped runtime can
            // advance to the next attempt. Keep request and deadline intact.
            if receipt.request.member_id.is_none() {
                let mut retry = receipt.request.clone();
                retry.retry_of = Some(receipt.admission_id.clone());
                match self.managed.admit_service(&prepared.context, &retry).await {
                    Ok(next) if same_request(&next, &retry) && next.attempt > receipt.attempt => {
                        deadline = route_deadline(&next);
                        receipt = next;
                        refreshed = false;
                    }
                    Ok(_) => {
                        return agent_response::session_error_response(Error::OutcomeUnknown(
                            "attempt identity mismatch".into(),
                        ))
                    }
                    Err(Error::NotReady(_)) => {}
                    Err(error) => {
                        self.finish_session(receipt);
                        return agent_response::session_error_response(error);
                    }
                }
            }
        };
        let receipt = Arc::new(receipt);
        let scope = &receipt.request.scope;
        let protocol = receipt.request.service.protocol;
        let (forwarding, forwarded) = oneshot::channel();
        // Own settlement before the Redis write. A dropped frontend can lose
        // the Forwarding reply even though no upstream request was sent.
        let observer = self.observe_session(receipt.clone(), forwarded);
        // Start the local deadline before the Store CAS, so reply latency never extends the lease.
        let valid_until =
            tokio::time::Instant::now() + Duration::from_millis(adx_agent_store::LEASE_MS);
        if let Err(error) = self
            .managed
            .update_receipt(&prepared.context, &receipt, ReceiptUpdateKind::Forwarding)
            .await
        {
            return agent_response::session_error_response(error);
        }
        if tokio::time::Instant::now() >= valid_until || forwarding.send(valid_until).is_err() {
            return agent_response::session_error_response(Error::NotReady(
                "forwarding lease elapsed".into(),
            ));
        }
        let started = std::time::Instant::now();
        let response = ingress
            .proxy_pinned_http(request, connection, observer)
            .await;
        if response.extensions().get::<ForwardEnd>() == Some(&ForwardEnd::Uncertain) {
            return agent_response::session_error_response(Error::OutcomeUnknown(
                "upstream disconnected before returning a response".into(),
            ));
        }
        tracing::debug!(
            target: "adx_service_metrics", event = "response_headers", tenant,
            template = %scope.template, alias = %scope.alias, ?protocol,
            status = response.status().as_u16(), duration_ms = started.elapsed().as_secs_f64() * 1000.0,
        );
        response
    }

    fn finish_session(self: &Arc<Self>, receipt: Receipt) {
        let api = self.clone();
        tokio::spawn(async move {
            api.report_session(&receipt, ReceiptUpdateKind::Complete)
                .await;
        });
    }

    async fn report_session(&self, receipt: &Receipt, kind: ReceiptUpdateKind) {
        let ctx = RequestContext::new(Duration::from_secs(3));
        if let Err(error) = self.managed.update_receipt(&ctx, receipt, kind).await {
            tracing::warn!(
                %error, request_id = %receipt.request.request_id, %receipt.admission_id,
                ?kind, "Shared request receipt update was not confirmed"
            );
        }
    }

    fn observe_session(
        self: &Arc<Self>,
        receipt: Arc<Receipt>,
        forwarded: oneshot::Receiver<tokio::time::Instant>,
    ) -> ForwardObserver {
        let (cancel, cancelled) = watch::channel(false);
        let (completed, mut completion) = oneshot::channel();
        let api = self.clone();
        let started = std::time::Instant::now();
        tokio::spawn(async move {
            let end = if let Ok(mut valid_until) = forwarded.await {
                loop {
                    tokio::select! {
                        biased;
                        result = &mut completion => break result.ok(),
                        _ = tokio::time::sleep_until(valid_until) => break None,
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {
                            let context = RequestContext::new(Duration::from_secs(3));
                            let next=tokio::time::Instant::now()+Duration::from_millis(adx_agent_store::LEASE_MS);
                            let renew=api.managed.update_receipt(&context, &receipt, ReceiptUpdateKind::Renew);
                            if !matches!(tokio::time::timeout_at(valid_until,renew).await, Ok(Ok(()))) {
                                break completion.try_recv().ok();
                            }
                            valid_until=next;
                        }
                    }
                }
            } else {
                Some(ForwardEnd::NotStarted)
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

fn same_request(receipt: &Receipt, input: &AdmissionRequest) -> bool {
    let saved = &receipt.request;
    saved.request_id == input.request_id && saved.scope == input.scope && saved.owner == input.owner
}
