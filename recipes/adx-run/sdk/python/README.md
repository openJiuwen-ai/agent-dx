# adx-run Python SDK

A typed, async-first Python client for the Agent-DX `adx-run` Agent v2 API
(management plane `/api/agent/v2/*` plus data plane `/agent/http` and
`/agent/ws`).

Status: **M1 complete**.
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
file over defaults. An `ADX_CONFIG` file written for the CLI stays valid
here: its `ssh_address` / `ssh_identity` fields are accepted and unused.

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
  the turn's events; only `end_turn` is a successful turn). The ACP
  handshake as a whole and each turn end at
  `RuntimeOptions.timeout_seconds`. A request the agent sends during a turn
  — a `session/request_permission` above all — is reported as an event and
  answered at once, fail closed: the permission is `cancelled` and any other
  method is refused. The SDK offers no interactive approval, so the adapter
  does not declare `input_required`.

  A stream never ends as if it completed when it did not: a failed business
  status, an error frame, an unparsable frame or a stream cut before its
  terminal marker ends it with a final `business_error` notice event (a
  platform rejection with `platform_error`).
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
   template version. Giving that `request_id` another binding id or
   another template (name, version, alias, or a draft with different
   content) is rejected before any request. The operation stays pending
   until a retry gets past the platform: one rejected before it starts
   (`error.outcome == "not_started"`, e.g. `not_ready`) leaves the next
   `run()` with that `request_id` on the same binding; to abandon the
   operation, use another `request_id`. Runs with another or no
   `request_id` are independent calls with their own binding. The SDK
   never replays a business request by itself — to retry, call `run()`
   again:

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
   soon as the server confirms a binding — on the first success status or
   completed WebSocket handshake; `attach()` refuses parameters outright.
3. **One absolute deadline per invocation, ending at the response headers.**
   An established stream is never cut.
4. **Nothing is auto-replayed.** `CreationDeferredError.retry_after_unix_ms`
   is the server's authoritative wait hint; retrying is explicit.
5. **Strict local validation.** `plan()` replays the server's validation
   rules locally, so an invalid configuration never produces a request;
   unsupported capabilities raise instead of degrading. For `get_alias()` and
   `put_alias()` responses, the SDK validates the revision and known version
   and rule fields, and drops extra fields before a subsequent write.

## Security notes

`BindingOptions.parameters` are persisted by the server in **plaintext**
inside the binding metadata (platform status quo). Business credentials
belong in the per-request `Authorization` header, which the transport
forwards untouched — never in instance parameters.

## Template lifecycle hooks and deletion waits

`TemplateDraft.lifecycle` mirrors the Template lifecycle fields, including
`hooks` (`LifecycleHooks` with `LifecycleHook` pre-pause/post-resume entries)
and `termination_grace_period_seconds`; `templates.publish()` validates and
forwards them unchanged. Management writes, including `bindings.delete()`, are
bounded by `ConnectionConfig.timeout_seconds` (default 60 seconds). A template
termination grace period can be longer than that budget; an unconfirmed delete
raises `OutcomeUnknownError` and leaves the binding in `Deleting`, so increase
the request timeout and retry the same binding rather than creating a new one.

## Test scope

`make -C recipes/adx-run sdk-test` (or `python -m unittest discover -s
tests -v` from this directory on an interpreter that already has the
dependencies) runs 377 tests, all local. The target is part of the recipe's
`make check`; its `build/ci/sdk-deps.sh` builds a venv from the pinned set
in `build/ci/sdk-requirements.txt` — offline from an `ADX_SDK_WHEELHOUSE`
directory when one is configured, from the index otherwise. The
mock ingress (`tests/mock_ingress.py`) reproduces the server's observable
contract (envelope errors, first-flight semantics, CAS, identity echo), the
HTTP adapters are additionally exercised against truly-streaming bodies
(`httpx.ByteStream`, which unlike buffered mocks cannot be re-read), and
the ACP adapter is exercised against a real local WebSocket server.
**Real-cluster end-to-end verification is out of scope** for this suite.

## Requirements & development

Python 3.10+, `httpx`, `websockets`; the tests also use `certifi`
(`pip install .[test]`). Static checks run through the
repository-wide `make python-check PYTHON_CHECK_BASE=<ref>`.
