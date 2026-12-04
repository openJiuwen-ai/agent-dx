# Recipes

`recipes/` contains official, production-grade reference implementations assembled on top of the core `platform/` execution substrate and `gateway/` libraries.

Recipes are **optional and decoupled** from the core platform:

- `platform/` and `gateway/` have **zero dependency** on `recipes/`.
- Each recipe consumes only the public Platform HTTP/OpenAPI contract and/or the reusable `data-plane-gateway` library.
- Default outer builds, lints, tests, and platform releases (`make build`, `make rust-check`, `make rust-test`, `make platform-release`) have zero references to `recipes/`. Build and verify `recipes/adx-run/` independently via its own Cargo workspace and Makefile (for example, `make -C recipes/adx-run check`).

## Available Recipes

| Recipe | Description | Entry |
|---|---|---|
| `adx-run/` | Official Agent product layer: Template/Alias/AgentBinding metadata, stateless `adx-activator`, single-hop `adx-run-ingress` (composing `data-plane-gateway`), and `adx` CLI. | [recipes/adx-run/README.md](adx-run/README.md) |
