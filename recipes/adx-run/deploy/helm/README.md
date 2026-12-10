# `adx-run` Recipe Helm Chart

Deploys the optional Agent recipe (`adx-activator` and `adx-run-ingress`) alongside an existing [agent-dx](../../../../deploy/helm/Chart.yaml) Core release.

For installation and the first template-backed HTTP call, see the [Agent quickstart](../quickstart.md).

`helm show values recipes/adx-run/deploy/helm` lists the default configuration. The Activator and Ingress manifests live under `templates/`.

## Prerequisites

- Install `agent-dx` Core in the target namespace (for example with `ingress.mode=disabled` if you only want `adx-run-ingress` on the data plane, or alongside Core's generic `ingress`).
- Provide container images carrying `/opt/adx/bin/adx-activator` and `/opt/adx/bin/adx-run-ingress`, or supply `images.activator` and `images.run-ingress` separately.
- Reference Core's runtime Secret (`secrets.core`), API Server URL and platform state namespace (`core.apiserver_url`, `core.platform_namespace`), and Redis host/DB (`core.redis_host`, `run.redis_db`). The Activator uses Core's `service-token` as `ADX_ACTIVATOR_SERVICE_TOKEN` for delegated tenant calls and snapshot reference updates. If `secrets.activator` refers to a separate Secret, its `service-token` must match.
- For a trusted single-tenant deployment, set the Run Chart's `core.unauthenticated_tenant` to the same tenant ID as `auth.unauthenticated_tenant` in the Core Chart. Any reachable client can then use that tenant's Agent v2 management, HTTP, and WebSocket endpoints without a key. Restrict network access to Run Ingress and Core API Server to trusted clients. Leave both values empty to require a tenant key in `X-ADX-AUTH`.
- Match `core.internal_security` to Core's `internal_security`. The default `mtls` uses Core's Ingress certificate on `service/run-ingress:8443` and defaults to `https://apiserver:8888`. The `network` mode serves HTTP on `service/run-ingress:8080`, defaults to `http://apiserver:8888`, and connects to Coordinator and Relay without TLS.
- In mTLS mode, set `secrets.ingress_cert_key` and `secrets.ingress_private_key` to use a separate certificate and private key from `secrets.core`. Set Core's `secrets.ingress_der_key` to the matching DER leaf certificate. Verify the certificate covers the Service hostname and supports server and client authentication.

## Usage

```bash
helm lint --strict recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
helm template adx-run recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
```

The [minimal values](examples/minimal/values.yaml) use Core's default Service names and runtime Secret in the same namespace. Replace the image placeholder before installation. Set `core` and `secrets` overrides if the Core release uses different connection settings.
