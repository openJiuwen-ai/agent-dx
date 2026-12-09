# adx-run Python SDK

A typed, async-first Python client for the Agent-DX `adx-run` Agent v2 API
(management plane `/api/agent/v2/*` plus data plane `/agent/http` and
`/agent/ws`).

Status: **M1 complete** (design: `docs/adx-run/adx-run-python-sdk-design.md`).
Zero dependency on `adx_environment`; only the public Agent v2 API is used.

## Quick start

```python
import asyncio
from adx_run import AdxRun, ConnectionConfig, RunConfig, TemplateRef, BindingOptions

async def main():
    adx = AdxRun(ConnectionConfig.from_env())
    config = RunConfig(
        template=TemplateRef.version("assistant", "1"),
        binding=BindingOptions(binding_id="demo", parameters={"workspace": "w-user"}),
    )
    result = await adx.run(config, input_value={"messages": [...]})
    print(result.status, result.output, result.ids.binding_id)
    await adx.close()

asyncio.run(main())
```

Connection settings follow the `adx` CLI environment variables
(`ADX_SERVER_ADDRESS`, `ADX_TOKEN`, `ADX_CA_CERT`, `ADX_TIMEOUT_SECONDS`,
`ADX_ALLOW_HTTP`) with the same precedence: environment over `ADX_CONFIG`
file over defaults.

## The three-layer API

- **L3 facade** — `AdxRun.plan()` (purely local, zero requests), `doctor()`
  (read-only preflight; never triggers activation), `run()` (one-shot),
  `start_runtime()` / `attach()` (multi-turn over one binding identity),
  plus `templates` / `aliases` / `bindings` namespaces and the
  `low_level` escape hatch.
- **L2 adapters** — protocol normalization: `http_sse` (default, raw
  passthrough), `openai_chat` / `openai_responses` (usage extraction),
  `acp` (WebSocket sessions with protocol-level cancel; a prompt turn ends
  at its `session/prompt` response, and the updates received before it are
  the turn's events).
- **L1 transport** — the binding guardrail, the parameter first flight and
  the single absolute deadline, all enforced by mechanism.

## The five disciplines (enforced in code, locked by tests)

1. **Binding identity is fixed before the first send and never reset.** The
   SDK generates the binding id when you do not supply one, so a retry after
   an `OutcomeUnknown` always names the original binding (reusing the binding
   does not make the business request itself idempotent); there is no API to
   drop the identity and create a fresh binding to work around a lifecycle.
   `run()`/`invoke()` surface it as `RunResult(status="outcome_unknown")`,
   never as an exception; whether a resend is safe is spelled out in
   `result.error.retry` / `result.error.outcome`, never inferred from
   `status`.

   Across `run()` calls, `request_id` names the operation. After an
   `outcome_unknown` result, a `run()` with the same `request_id` is the
   retry of that operation: it continues on the original binding and
   template version. Runs with another or no `request_id` are independent
   calls with their own binding. The SDK never replays a business request
   by itself — to retry, call `run()` again:

   ```python
   result = await adx.run(config, input_value=payload, request_id="op-1")
   if result.status == "outcome_unknown":
       # Same operation: same binding and template version, no new binding.
       result = await adx.run(config, input_value=payload, request_id="op-1")
   ```

   Without a `request_id`, keep `result.ids.binding_id` and retry explicitly
   on it (`BindingOptions(binding_id=...)`; for a draft also
   `TemplateRef.version(name, result.ids.resolved_version)`).
2. **Parameters fly only on the first flight.** `X-ADX-Parameters` stops as
   soon as the server confirms a binding; `attach()` refuses parameters
   outright.
3. **One absolute deadline per invocation, ending at the response headers.**
   An established stream is never cut.
4. **Nothing is auto-replayed.** `CreationDeferredError.retry_after_unix_ms`
   is the server's authoritative wait hint; retrying is explicit.
5. **Fail-closed everywhere.** `plan()` replays the server's validation
   rules locally, so an invalid configuration never produces a request;
   unsupported capabilities raise instead of degrading.

## Security notes

`BindingOptions.parameters` are persisted by the server in **plaintext**
inside the binding metadata (platform status quo). Business credentials
belong in the per-request `Authorization` header, which the transport
forwards untouched — never in instance parameters.

## Test scope

`python -m unittest discover -s tests -v` runs 270 tests, all local: the
mock ingress (`tests/mock_ingress.py`) reproduces the server's observable
contract (envelope errors, first-flight semantics, CAS, identity echo), the
HTTP adapters are additionally exercised against truly-streaming bodies
(`httpx.ByteStream`, which unlike buffered mocks cannot be re-read), and
the ACP adapter is exercised against a real local WebSocket server.
**Real-cluster end-to-end verification is out of scope** for this suite; see
the design document for the manual procedure.

## Requirements & development

Python 3.10+, `httpx`, `websockets`. Static checks run through the
repository-wide `make python-check PYTHON_CHECK_BASE=<ref>`.
