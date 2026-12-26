use adx_agent_api::Error;
use adx_agent_core::affinity::{AFFINITY_HEADER, AFFINITY_TTL_HEADER};
use http::HeaderMap;

pub(crate) fn ttl(headers: &HeaderMap) -> Result<Option<u32>, Error> {
    let mut values = headers.get_all(AFFINITY_TTL_HEADER).iter();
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
    Error::Invalid("X-ADX-Affinity-TTL-Seconds requires one unsigned 32-bit decimal value".into())
}

fn affinity_key(headers: &HeaderMap) -> Result<Option<&str>, Error> {
    let mut values = headers.get_all(AFFINITY_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let id = value
        .to_str()
        .map_err(|_| Error::Invalid("invalid X-ADX-Affinity".into()))?;
    if values.next().is_some() || id.contains(',') {
        return Err(Error::Invalid("expected one X-ADX-Affinity".into()));
    }
    adx_agent_core::identifier(id, "X-ADX-Affinity").map_err(Error::Invalid)?;
    Ok(Some(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_affinity_requires_one_header_without_url_decoding() {
        let mut headers = HeaderMap::new();
        assert_eq!(affinity_key(&headers).unwrap(), None);
        headers.insert(AFFINITY_HEADER, "S+%2F".parse().unwrap());
        assert_eq!(affinity_key(&headers).unwrap(), Some("S+%2F"));
        headers.append(AFFINITY_HEADER, "other".parse().unwrap());
        assert!(affinity_key(&headers).is_err());
        for invalid in ["", " ", "a,b"] {
            headers.insert(AFFINITY_HEADER, invalid.parse().unwrap());
            assert!(affinity_key(&headers).is_err());
        }
    }

    #[test]
    fn ttl_accepts_zero_and_rejects_ambiguous_or_out_of_range_values() {
        let mut headers = HeaderMap::new();
        assert_eq!(ttl(&headers).unwrap(), None);
        headers.insert(AFFINITY_TTL_HEADER, "0".parse().unwrap());
        assert_eq!(ttl(&headers).unwrap(), Some(0));
        headers.append(AFFINITY_TTL_HEADER, "11".parse().unwrap());
        assert!(ttl(&headers).is_err());
        for invalid in ["", "+1", "-1", "12,30", "4294967296", " 1"] {
            headers.insert(AFFINITY_TTL_HEADER, invalid.parse().unwrap());
            assert!(ttl(&headers).is_err());
        }
    }
}

use adx_agent_api::request::RequestContext;
use adx_agent_core::{
    activator::ServiceSelector,
    affinity::{AdmissionRequest, Receipt, ReceiptUpdateKind},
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
pub(crate) struct PreparedAffinity {
    receipt: Receipt,
    context: Arc<RequestContext>,
}

enum ForwardGate {
    Start,
    Settled,
}

impl AgentApi {
    pub(crate) async fn prepare_affinity<B>(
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
        let affinity = affinity_key(request.headers())?;
        if affinity.is_none() && directed.is_none() {
            return Ok(false);
        }
        let TemplateRef::Alias(alias) = template_ref else {
            return Err(Error::Invalid(
                "shared affinities require a service alias target".into(),
            ));
        };
        let transient = affinity.is_none();
        let affinity = affinity
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let context = Arc::new(RequestContext::new(self.request_timeout));
        if access.binding_id.is_some() && directed.is_none() {
            return Err(Error::Invalid(
                "shared affinity access requires a pool member Binding ID when specified".into(),
            ));
        }
        if request
            .headers()
            .contains_key(adx_agent_core::parameters::HEADER)
        {
            return Err(Error::Invalid(
                "shared affinities do not accept startup parameters".into(),
            ));
        }
        if request.method() == http::Method::CONNECT {
            return Err(Error::Invalid(
                "shared affinity access does not accept CONNECT".into(),
            ));
        }
        let uri = &access.backend_uri;
        request.headers_mut().remove(AFFINITY_HEADER);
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
            scope: adx_agent_core::affinity::AffinityScope {
                tenant: tenant.into(),
                template: name.clone(),
                alias: alias.clone(),
                affinity,
            },
            request_id,
            owner: owner.into(),
            service: ServiceSelector {
                protocol: access.protocol.ok_or_else(|| {
                    Error::Invalid("template service access requires a protocol".into())
                })?,
                port: access.port,
            },
            ttl_seconds: if transient {
                Some(0)
            } else {
                ttl(request.headers())?
            },
            member_id: directed.cloned(),
            transient,
            retry_of: None,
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
        *request.uri_mut() = uri.clone();
        request
            .extensions_mut()
            .insert(PreparedAffinity { receipt, context });
        Ok(true)
    }

    pub(crate) async fn proxy_affinity(
        self: &Arc<Self>,
        ingress: &Ingress,
        request: Request<Incoming>,
        prepared: PreparedAffinity,
    ) -> Response<ProxyBody> {
        let mut receipt = prepared.receipt;
        let tenant = receipt.request.scope.tenant.clone();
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
        loop {
            let mut delay = Duration::from_millis(20);
            let mut refreshed = false;
            let mut deadline = route_deadline(&receipt);
            let connection = loop {
                use data_plane_gateway::ingress::IngressOpenError;
                let retry_at = tokio::time::Instant::now() + delay;
                let route_until = retry_at.min(deadline);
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
                        self.finish_affinity(receipt);
                        return error_response(error);
                    }
                    Err(_) => {
                        self.finish_affinity(receipt);
                        return agent_response::affinity_error_response(Error::Unavailable(
                            "route deadline elapsed".into(),
                        ));
                    }
                    Ok(Err(_)) => {}
                }
                tokio::time::sleep_until(retry_at.min(deadline)).await;
                if tokio::time::Instant::now() >= deadline {
                    self.finish_affinity(receipt);
                    return agent_response::affinity_error_response(Error::Unavailable(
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
                {
                    let mut retry = receipt.request.clone();
                    retry.retry_of = Some(receipt.admission_id.clone());
                    match self.managed.admit_service(&prepared.context, &retry).await {
                        Ok(next)
                            if same_request(&next, &retry) && next.attempt > receipt.attempt =>
                        {
                            deadline = route_deadline(&next);
                            receipt = next;
                            refreshed = false;
                        }
                        Ok(_) => {
                            return agent_response::affinity_error_response(Error::OutcomeUnknown(
                                "attempt identity mismatch".into(),
                            ))
                        }
                        Err(Error::NotReady(_)) => {}
                        Err(error) => {
                            self.finish_affinity(receipt);
                            return agent_response::affinity_error_response(error);
                        }
                    }
                }
            };
            let attempt = Arc::new(receipt.clone());
            let scope = &attempt.request.scope;
            let protocol = attempt.request.service.protocol;
            let (forwarding, forwarded) = oneshot::channel();
            // Own settlement before the Redis write. A dropped frontend can lose
            // the Forwarding reply even though no upstream request was sent.
            // Start the local deadline before the Store CAS, so reply latency never extends the lease.
            let valid_until =
                tokio::time::Instant::now() + Duration::from_millis(adx_agent_store::LEASE_MS);
            let observer = self.observe_affinity(attempt.clone(), forwarded, valid_until);
            if let Err(error) = self
                .managed
                .update_receipt(&prepared.context, &attempt, ReceiptUpdateKind::Forwarding)
                .await
            {
                if matches!(error, Error::OutcomeUnknown(_)) {
                    return agent_response::affinity_error_response(error);
                }
                let retry_confirmed = if tokio::time::Instant::now() >= prepared.context.deadline()
                {
                    false
                } else {
                    match self
                        .managed
                        .settle_fenced_unforwarded_attempt(&prepared.context, &attempt)
                        .await
                    {
                        Ok(confirmed) => confirmed,
                        Err(error @ Error::OutcomeUnknown(_)) => {
                            return agent_response::affinity_error_response(error);
                        }
                        Err(_) => false,
                    }
                };
                if !retry_confirmed {
                    return agent_response::affinity_error_response(error);
                }
                let _ = forwarding.send(ForwardGate::Settled);
                drop(observer);
                drop(connection);
                if tokio::time::Instant::now() >= prepared.context.deadline() {
                    return agent_response::affinity_error_response(Error::Unavailable(
                        "route deadline elapsed".into(),
                    ));
                }
                let mut retry = receipt.request.clone();
                retry.retry_of = Some(receipt.admission_id.clone());
                match self.managed.admit_service(&prepared.context, &retry).await {
                    Ok(next) if same_request(&next, &retry) && next.attempt > receipt.attempt => {
                        receipt = next;
                        continue;
                    }
                    Ok(_) => {
                        return agent_response::affinity_error_response(Error::OutcomeUnknown(
                            "attempt identity mismatch".into(),
                        ))
                    }
                    Err(error) => return agent_response::affinity_error_response(error),
                }
            }
            if tokio::time::Instant::now() >= valid_until
                || forwarding.send(ForwardGate::Start).is_err()
            {
                return agent_response::affinity_error_response(Error::NotReady(
                    "forwarding lease elapsed".into(),
                ));
            }
            let started = std::time::Instant::now();
            let response = ingress
                .proxy_pinned_http(request, connection, observer)
                .await;
            if response.extensions().get::<ForwardEnd>() == Some(&ForwardEnd::Uncertain) {
                return agent_response::affinity_error_response(Error::OutcomeUnknown(
                    "upstream disconnected before returning a response".into(),
                ));
            }
            tracing::debug!(
                target: "adx_service_metrics", event = "response_headers", tenant,
                template = %scope.template, alias = %scope.alias, ?protocol,
                status = response.status().as_u16(), duration_ms = started.elapsed().as_secs_f64() * 1000.0,
            );
            return response;
        }
    }

    fn finish_affinity(self: &Arc<Self>, receipt: Receipt) {
        let api = self.clone();
        tokio::spawn(async move {
            api.report_affinity(&receipt, ReceiptUpdateKind::Complete)
                .await;
        });
    }

    async fn report_affinity(&self, receipt: &Receipt, kind: ReceiptUpdateKind) {
        let ctx = RequestContext::new(Duration::from_secs(3));
        if let Err(error) = self.managed.update_receipt(&ctx, receipt, kind).await {
            tracing::warn!(
                %error, request_id = %receipt.request.request_id, %receipt.admission_id,
                ?kind, "Shared request receipt update was not confirmed"
            );
        }
    }

    fn observe_affinity(
        self: &Arc<Self>,
        receipt: Arc<Receipt>,
        forwarded: oneshot::Receiver<ForwardGate>,
        mut valid_until: tokio::time::Instant,
    ) -> ForwardObserver {
        let (lease, expires) = watch::channel(valid_until);
        let (completed, mut completion) = oneshot::channel();
        let api = self.clone();
        let started = std::time::Instant::now();
        tokio::spawn(async move {
            let end = match forwarded.await {
                Ok(ForwardGate::Settled) => {
                    lease.send_replace(tokio::time::Instant::now());
                    return;
                }
                Ok(ForwardGate::Start) => loop {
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
                            if tokio::time::Instant::now() >= valid_until {
                                break None;
                            }
                            valid_until=next;
                            lease.send_replace(next);
                        }
                    }
                },
                Err(_) => Some(ForwardEnd::NotStarted),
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
            lease.send_replace(tokio::time::Instant::now());
            api.report_affinity(&receipt, kind).await;
        });
        ForwardObserver::new(expires, move |end| {
            let _ = completed.send(end);
        })
    }
}

fn same_request(receipt: &Receipt, input: &AdmissionRequest) -> bool {
    let saved = &receipt.request;
    saved.request_id == input.request_id && saved.scope == input.scope && saved.owner == input.owner
}
