# `adx-run` Recipe Helm Chart

Deploys the optional Agent recipe (`adx-activator` and `adx-run-ingress`) alongside an existing [agent-dx](../../../../deploy/helm/Chart.yaml) Core release.

`helm show values recipes/adx-run/deploy/helm` lists the default configuration. The Activator and Ingress manifests live under `templates/`.

## Prerequisites

- Install `agent-dx` Core in the target namespace (for example with `ingress.mode=disabled` if you only want `adx-run-ingress` on the data plane, or alongside Core's generic `ingress`).
- Provide container images carrying `/opt/adx/bin/adx-activator` and `/opt/adx/bin/adx-run-ingress`, or supply `images.activator` and `images.run-ingress` separately.
- Reference Core's runtime Secret (`secrets.core`), Coordinator/API Server endpoints (`core.apiserver_url`, `core.platform_namespace`), and Redis host/DB (`core.redis_host`, `run.redis_db`). The Activator uses the `service-token` in that Secret (`ADX_ACTIVATOR_SERVICE_TOKEN`) for delegated tenant calls (`x-adx-agent-authorization` + `x-adx-tenant`) and snapshot reference updates; if `secrets.activator` refers to a separate Secret, ensure it matches Core's `service-token`. No static tenant or tenant API key is needed at deployment time. Agent v2 management and HTTP/WS require tenant API key validation. The `core.unauthenticated_tenant` value applies to shared Core routes served by this Ingress and should match the Core setting when using those routes in fixed-tenant mode.
- The default `run-ingress` Service uses the Core Ingress certificate. For existing certificates, verify that the serving certificate covers the hostname clients will use.

## Usage

```bash
helm lint --strict recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
helm template adx-run recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
```

The [minimal values](examples/minimal/values.yaml) use Core's default Service names and runtime Secret in the same namespace. Replace the image placeholder before installation. Set `core` and `secrets` overrides if the Core release uses different connection settings.
