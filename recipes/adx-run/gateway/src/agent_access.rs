//! Agent HTTP/WS target selection and backend path adaptation.
use adx_agent_api::Error;
use adx_agent_core::{
    target::{decode_binding_id, encode_binding_id, Target, BINDING_ID_HEADER},
    Protocol, Scope,
};
use http::{HeaderMap, Method, Request};

/// Entry route of a data-plane request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ManagedRoute {
    /// `/agent/http`: forwarding to a declared template service.
    Http,
    /// `/agent/ws`: WebSocket forwarding to a declared template service.
    Ws,
    /// `/agent/files`: the Execd file API of the Binding's Environment.
    Files,
    /// `/agent/exec`: the Execd command API of the Binding's Environment.
    Exec,
}

/// Execd paths reachable through the runtime routes: (route, method, tail, Execd path).
/// Anything else is not forwarded, including `/pty`, `/control/v1/*`, `/healthz` and `/metrics`.
const RUNTIME_ROUTES: [(ManagedRoute, Method, &str, &str); 7] = [
    (ManagedRoute::Files, Method::POST, "/invoke", "/invoke"),
    (ManagedRoute::Files, Method::POST, "/upload", "/upload"),
    (
        ManagedRoute::Files,
        Method::GET,
        "/upload/status",
        "/upload/status",
    ),
    (
        ManagedRoute::Files,
        Method::POST,
        "/upload/commit",
        "/upload/commit",
    ),
    (ManagedRoute::Files, Method::GET, "/download", "/download"),
    (ManagedRoute::Exec, Method::POST, "/invoke", "/invoke"),
    (
        ManagedRoute::Exec,
        Method::GET,
        "/commands/watch",
        "/commands/watch",
    ),
];
const COMMAND_WATCH: &str = "/commands/watch";

#[derive(Debug)]
pub(crate) struct AccessRequest {
    pub route: ManagedRoute,
    pub target: Target,
    pub binding_id: Option<String>,
    /// Declared template service protocol. `None` on runtime routes, which do not select
    /// a template service and therefore do not use `port` either.
    pub protocol: Option<Protocol>,
    pub port: Option<u16>,
    pub backend_uri: http::Uri,
}
#[derive(Debug, Clone)]
pub(crate) struct BindingNotice {
    id: http::HeaderValue,
}
impl BindingNotice {
    pub fn new(scope: &Scope) -> Result<Self, Error> {
        Ok(Self {
            id: encode_binding_id(&scope.binding_id)
                .map_err(Error::Invalid)?
                .parse()
                .map_err(|_| {
                    Error::Invalid("AgentBinding ID is not a valid response header".into())
                })?,
        })
    }
    pub fn apply(&self, headers: &mut HeaderMap) {
        headers.insert(BINDING_ID_HEADER, self.id.clone());
        headers.remove("x-adx-binding-urn");
    }
}
impl ManagedRoute {
    /// The entry route of `path` and the request tail that follows the route prefix.
    fn of(path: &str) -> Option<(Self, &str)> {
        const ENTRIES: [(&str, ManagedRoute); 4] = [
            ("/agent/http", ManagedRoute::Http),
            ("/agent/ws", ManagedRoute::Ws),
            ("/agent/files", ManagedRoute::Files),
            ("/agent/exec", ManagedRoute::Exec),
        ];
        let (prefix, route) = ENTRIES
            .iter()
            .find(|(prefix, _)| path == *prefix || path.starts_with(&format!("{prefix}/")))?;
        Some((*route, path.strip_prefix(prefix).unwrap_or("")))
    }

    /// Routes that address the Execd API of a Binding instead of a declared template service.
    pub(crate) fn is_runtime(self) -> bool {
        matches!(self, Self::Files | Self::Exec)
    }
}

impl AccessRequest {
    pub fn parse<B>(request: &Request<B>) -> Result<Option<Self>, Error> {
        let Some((route, tail)) = ManagedRoute::of(request.uri().path()) else {
            return Ok(None);
        };
        let websocket = request
            .headers()
            .get("upgrade")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
        let mut target = None;
        let mut port = None;
        let mut port_seen = false;
        let mut seen = std::collections::BTreeSet::new();
        let mut business_fields = Vec::new();
        for field in request
            .uri()
            .query()
            .into_iter()
            .flat_map(|query| query.split('&'))
        {
            let Some((name, value)) = url::form_urlencoded::parse(field.as_bytes())
                .next()
                .filter(|(name, _)| matches!(name.as_ref(), "target" | "port"))
            else {
                business_fields.push(field);
                continue;
            };
            if !seen.insert(name.clone()) {
                return Err(Error::Invalid("duplicate target or port parameter".into()));
            }
            match name.as_ref() {
                "target" => target = Some(value.parse::<Target>().map_err(Error::Invalid)?),
                _ => {
                    port_seen = true;
                    if !value.trim().is_empty() {
                        port = Some(
                            value
                                .trim()
                                .parse::<u16>()
                                .ok()
                                .filter(|p| *p > 0)
                                .ok_or_else(|| Error::Invalid("invalid port".into()))?,
                        );
                    }
                }
            }
        }
        let target = target.ok_or_else(|| Error::Invalid("managed target required".into()))?;
        let mut values = request.headers().get_all(BINDING_ID_HEADER).iter();
        let binding_id = values
            .next()
            .map(|value| {
                let value = value
                    .to_str()
                    .map_err(|_| Error::Invalid("invalid Binding ID header".into()))?;
                decode_binding_id(value).map_err(Error::Invalid)
            })
            .transpose()?;
        if values.next().is_some() {
            return Err(Error::Invalid("duplicate Binding ID header".into()));
        }
        if matches!(target, Target::Instance(_)) && binding_id.is_some() {
            return Err(Error::Invalid(
                "Binding ID requires a template target".into(),
            ));
        }
        if route.is_runtime() {
            if binding_id.is_none() {
                return Err(Error::Invalid(
                    "runtime access requires a Binding ID header".into(),
                ));
            }
            return Self::runtime(route, tail, request.method(), websocket, port_seen).and_then(
                |execd_path| {
                    Self::backend_uri(execd_path, &business_fields).map(|backend_uri| {
                        Some(Self {
                            route,
                            target,
                            binding_id,
                            protocol: None,
                            port: None,
                            backend_uri,
                        })
                    })
                },
            );
        }
        if matches!(target, Target::Instance(_)) && port.is_none() {
            return Err(Error::Invalid(
                "instance access requires an explicit port".into(),
            ));
        }
        if websocket != (route == ManagedRoute::Ws)
            || route == ManagedRoute::Ws && request.method() != Method::GET
        {
            return Err(Error::Invalid(
                "HTTP/WS route does not match the request".into(),
            ));
        }
        let tail = if tail.is_empty() { "/" } else { tail };
        let backend_uri = Self::backend_uri(tail, &business_fields)?;
        Ok(Some(Self {
            route,
            target,
            binding_id,
            protocol: Some(if route == ManagedRoute::Ws {
                Protocol::Ws
            } else {
                Protocol::Http
            }),
            port,
            backend_uri,
        }))
    }

    /// Validate a runtime-route request and return the Execd path it may reach.
    /// Only the paths of [`RUNTIME_ROUTES`] are reachable; `port` is never accepted.
    fn runtime(
        route: ManagedRoute,
        tail: &str,
        method: &Method,
        websocket: bool,
        port_seen: bool,
    ) -> Result<&'static str, Error> {
        if port_seen {
            return Err(Error::Invalid(
                "runtime access does not accept a port parameter".into(),
            ));
        }
        let backend = RUNTIME_ROUTES
            .iter()
            .find(|(entry, verb, path, _)| *entry == route && verb == method && *path == tail)
            .map(|(_, _, _, backend)| *backend)
            .ok_or(Error::NotFound)?;
        // Only the command watch speaks WebSocket; Execd serves it as an upgraded stream.
        if websocket != (backend == COMMAND_WATCH) {
            return Err(Error::Invalid(
                "runtime route does not match the request".into(),
            ));
        }
        Ok(backend)
    }

    fn backend_uri(tail: &str, business_fields: &[&str]) -> Result<http::Uri, Error> {
        let uri = if business_fields.is_empty() {
            tail.to_owned()
        } else {
            format!("{tail}?{}", business_fields.join("&"))
        };
        uri.parse()
            .map_err(|_| Error::Invalid("invalid backend URI".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_routes_map_listed_execd_paths_without_a_service_selection() {
        let build = |method: &str, uri: &str, upgrade: bool| {
            let mut builder = Request::builder()
                .method(method)
                .uri(uri)
                .header("x-adx-binding-id", "env");
            if upgrade {
                builder = builder.header("upgrade", "websocket");
            }
            builder.body(()).unwrap()
        };
        for (path, route, method, tail, backend) in [
            (
                "/agent/files",
                ManagedRoute::Files,
                "POST",
                "/invoke",
                "/invoke",
            ),
            (
                "/agent/files",
                ManagedRoute::Files,
                "POST",
                "/upload",
                "/upload",
            ),
            (
                "/agent/files",
                ManagedRoute::Files,
                "GET",
                "/upload/status",
                "/upload/status",
            ),
            (
                "/agent/files",
                ManagedRoute::Files,
                "POST",
                "/upload/commit",
                "/upload/commit",
            ),
            (
                "/agent/files",
                ManagedRoute::Files,
                "GET",
                "/download",
                "/download",
            ),
            (
                "/agent/exec",
                ManagedRoute::Exec,
                "POST",
                "/invoke",
                "/invoke",
            ),
            (
                "/agent/exec",
                ManagedRoute::Exec,
                "GET",
                "/commands/watch",
                "/commands/watch",
            ),
        ] {
            let uri =
                format!("{path}{tail}?target=urn:adx:template:demo:production&path=%2Ftmp%2Fa+b");
            let access = AccessRequest::parse(&build(method, &uri, tail == "/commands/watch"))
                .unwrap()
                .unwrap();
            assert_eq!(access.route, route, "{method} {uri}");
            // Execd is addressed by the Binding alone: no template service or port is selected.
            assert_eq!(access.protocol, None);
            assert_eq!(access.port, None);
            assert_eq!(access.binding_id.as_deref(), Some("env"));
            assert_eq!(
                access.target,
                Target::Template {
                    name: "demo".into(),
                    template_ref: adx_agent_core::TemplateRef::Alias("production".into()),
                }
            );
            // The business query is kept as sent; Execd does not read it as form encoding.
            assert_eq!(
                access.backend_uri.to_string(),
                format!("{backend}?path=%2Ftmp%2Fa+b")
            );
        }
        // Similar prefixes are not Agent routes.
        for path in [
            "/agent/filesx/invoke",
            "/agent/execute/invoke",
            "/agent/filess",
            "/api/agent/files/invoke",
        ] {
            assert!(
                AccessRequest::parse(&build("POST", path, false))
                    .unwrap()
                    .is_none(),
                "{path}"
            );
        }
    }
    #[test]
    fn query_consumes_only_decoded_route_selectors() {
        let request = Request::builder()
            .uri("/agent/http/chat?instance=desk&%74arget=urn:adx:template:demo:production&token=a%2fb&%70ort=18092&room=A%20B&room&flag=&q=a+b&&q=%2F")
            .body(())
            .unwrap();
        let access = AccessRequest::parse(&request).unwrap().unwrap();
        assert_eq!(access.port, Some(18092));
        assert_eq!(
            access.backend_uri.to_string(),
            "/chat?instance=desk&token=a%2fb&room=A%20B&room&flag=&q=a+b&&q=%2F"
        );

        for duplicate in ["%74arget=urn:adx:template:demo:2", "%70ort=1234"] {
            let request = Request::builder()
                .uri(format!(
                    "/agent/http?target=urn:adx:template:demo:1&port=8080&{duplicate}"
                ))
                .body(())
                .unwrap();
            assert!(matches!(
                AccessRequest::parse(&request),
                Err(Error::Invalid(_))
            ));
        }
    }

    #[test]
    fn binding_header_rejects_ambiguous_or_invalid_identity() {
        for values in [
            vec!["one", "two"],
            vec![""],
            vec!["%GG"],
            vec!["%0A"],
            vec!["%FF"],
            vec!["one,two"],
            vec!["%20"],
        ] {
            let mut builder =
                Request::builder().uri("/agent/http/chat?target=urn:adx:template:demo:1");
            for value in &values {
                builder = builder.header("x-adx-binding-id", *value);
            }
            assert!(
                matches!(
                    AccessRequest::parse(&builder.body(()).unwrap()),
                    Err(Error::Invalid(_))
                ),
                "{values:?}"
            );
        }
        let request = Request::builder()
            .uri("/agent/ws?target=urn:adx:instance:env&port=8080")
            .header("upgrade", "websocket")
            .header("x-adx-binding-id", "another")
            .body(())
            .unwrap();
        assert!(matches!(
            AccessRequest::parse(&request),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    fn http_and_ws_entries_enforce_the_selected_protocol_for_all_targets() {
        for binding_id in [None, Some("env")] {
            let selector = "target=urn:adx:template:demo:1";
            let request = || {
                let mut builder = Request::builder();
                if let Some(id) = binding_id {
                    builder = builder.header(BINDING_ID_HEADER, id);
                }
                builder
            };
            for (method, path, upgrade) in [
                ("GET", "/agent/http", true),
                ("GET", "/agent/ws", false),
                ("POST", "/agent/ws", true),
            ] {
                let mut builder = request().method(method).uri(format!("{path}?{selector}"));
                if upgrade {
                    builder = builder.header("upgrade", "websocket");
                }
                assert!(
                    matches!(
                        AccessRequest::parse(&builder.body(()).unwrap()),
                        Err(Error::Invalid(_))
                    ),
                    "{method} {path}?{selector}"
                );
            }
            let http = request()
                .uri(format!("/agent/http/chat?{selector}&q=1"))
                .body(())
                .unwrap();
            assert_eq!(
                AccessRequest::parse(&http).unwrap().unwrap().backend_uri,
                "/chat?q=1"
            );
            let ws = request()
                .uri(format!("/agent/ws?{selector}&q=1"))
                .header("upgrade", "WebSocket")
                .body(())
                .unwrap();
            let access = AccessRequest::parse(&ws).unwrap().unwrap();
            assert_eq!(access.binding_id.as_deref(), binding_id);
            let expected = "/?q=1";
            assert_eq!(access.backend_uri.to_string(), expected);
        }
    }

    #[test]
    fn instance_access_requires_an_explicit_port_and_preserves_business_path() {
        for path in ["/agent/http/events", "/agent/ws/events"] {
            let ws = path.starts_with("/agent/ws");
            let make = |suffix: &str| {
                let builder = Request::builder().uri(format!(
                    "{path}?target=urn:adx:instance:default-worker{suffix}"
                ));
                let builder = if ws {
                    builder.header("upgrade", "websocket")
                } else {
                    builder
                };
                builder.body(()).unwrap()
            };
            assert!(AccessRequest::parse(&make("")).is_err());
            let access = AccessRequest::parse(&make("&port=18092&q=a&q=b"))
                .unwrap()
                .unwrap();
            assert_eq!(access.target, Target::Instance("default-worker".into()));
            assert_eq!(access.port, Some(18092));
            assert_eq!(access.backend_uri, "/events?q=a&q=b");
        }
    }
}
