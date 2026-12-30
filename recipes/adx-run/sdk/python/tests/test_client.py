"""AgentV2Client contract tests against a mock transport."""

from __future__ import annotations

import json
import sys
import unittest
from dataclasses import replace
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

import httpx  # noqa: E402

from adx_run.client import AgentV2Client  # noqa: E402
from adx_run.config import ConnectionConfig  # noqa: E402
from adx_run.errors import (  # noqa: E402
    ConflictError,
    NotFoundError,
    OutcomeUnknownError,
    PlanValidationError,
    PrewarmFailedError,
    RevisionConflictError,
    TransportError,
    UnavailableError,
)
from adx_run.models import (  # noqa: E402
    AliasRule,
    AliasSnapshot,
    LifecycleHook,
    LifecycleHooks,
    LifecyclePolicy,
    Resources,
    Service,
    TemplateDraft,
    TemplateRef,
    VersionWeight,
)

TOKEN = "tenant-token-abcdef0123456789"
ENDPOINT = "https://gateway.example:8443"


def make_draft():
    return TemplateDraft(
        name="assistant",
        image="registry.example/assistant:v1",
        isolation_runtime="runc",
        resources=Resources(cpu_millis=500, memory_mib=256),
        env={"APP_MODE": "production"},
        service=(Service(protocol="http", port=18092),),
    )


def alias_reference():
    return TemplateRef.alias("assistant", "production")


class MockGateway:
    """Records requests and answers with scripted responses, envelope-style."""

    def __init__(self):
        self.requests: list[httpx.Request] = []
        self.responses: list[httpx.Response | Exception] = []
        self.default_status = 200

    def queue(self, response) -> None:
        self.responses.append(response)

    def envelope(self, kind, message=None, status=200):
        body = {"code": status, "message": "outer", "error": {"kind": kind, "message": message}}
        self.responses.append(httpx.Response(status, json=body, headers={"x-trace-id": "trace-server"}))
        return self

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.responses:
            response = self.responses.pop(0)
        else:
            response = httpx.Response(self.default_status, json={})
        if isinstance(response, Exception):
            raise response
        return response


def make_client(handler, token=TOKEN):
    config = ConnectionConfig(endpoint=ENDPOINT, token=token)
    return AgentV2Client(config, transport=httpx.MockTransport(handler))


class RequestShapeTests(unittest.IsolatedAsyncioTestCase):
    async def test_publish_template_sends_validated_draft_with_headers(self):
        gateway = MockGateway()
        draft = make_draft()
        gateway.queue(httpx.Response(200, json={"template": {**draft.to_json(), "version": "1"}}))
        client = make_client(gateway)
        template = await client.publish_template(draft, idempotency_key="publish-1", trace_id="trace-req")
        await client.close()

        request = gateway.requests[0]
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.url.path, "/api/agent/v2/templates")
        self.assertEqual(request.headers["X-ADX-AUTH"], f"Bearer {TOKEN}")
        self.assertEqual(request.headers["idempotency-key"], "publish-1")
        self.assertEqual(request.headers["x-trace-id"], "trace-req")
        self.assertEqual(json.loads(request.content), draft.to_json())
        self.assertEqual(template["version"], "1")

    async def test_publish_template_preserves_lifecycle_hooks_and_grace(self):
        gateway = MockGateway()
        draft = replace(
            make_draft(),
            lifecycle=LifecyclePolicy(
                hooks=LifecycleHooks(
                    pre_pause=LifecycleHook(command=("/app/pre.sh",), timeout_seconds=10),
                    post_resume=LifecycleHook(command=("/app/post.sh",), timeout_seconds=5),
                ),
                termination_grace_period_seconds=30,
            ),
        )
        gateway.queue(
            httpx.Response(200, json={"template": {**draft.to_json(), "version": "1"}})
        )
        client = make_client(gateway)
        await client.publish_template(draft)
        await client.close()
        body = json.loads(gateway.requests[0].content)
        self.assertEqual(body["lifecycle"], draft.lifecycle.to_json())
        self.assertEqual(
            body["lifecycle"]["hooks"]["pre_pause"]["exec"]["command"], ["/app/pre.sh"]
        )
        self.assertEqual(body["lifecycle"]["termination_grace_period_seconds"], 30)

    async def test_invalid_draft_never_reaches_the_network(self):
        gateway = MockGateway()
        client = make_client(gateway)
        draft = TemplateDraft(
            name="assistant",
            image="registry.example/assistant:v1",
            isolation_runtime="runc",
            resources=Resources(cpu_millis=0, memory_mib=256),
        )
        with self.assertRaises(PlanValidationError):
            await client.publish_template(draft)
        await client.close()
        self.assertEqual(gateway.requests, [])

    async def test_invalid_idempotency_key_fails_locally(self):
        gateway = MockGateway()
        client = make_client(gateway)
        with self.assertRaises(PlanValidationError):
            await client.publish_template(make_draft(), idempotency_key="bad\nkey")
        await client.close()
        self.assertEqual(gateway.requests, [])

    async def test_get_template_routes_and_unwraps(self):
        gateway = MockGateway()
        view = {**make_draft().to_json(), "version": "7", "snapshot_preparation": {"status": "ready"}}
        gateway.queue(httpx.Response(200, json={"template": view}))
        client = make_client(gateway)
        template = await client.get_template("assistant", "7")
        await client.close()
        self.assertEqual(gateway.requests[0].url.path, "/api/agent/v2/templates/assistant/versions/7")
        self.assertEqual(template["snapshot_preparation"]["status"], "ready")

    async def test_empty_token_omits_auth_header(self):
        gateway = MockGateway()
        gateway.queue(httpx.Response(200, json={"template": {}}))
        client = make_client(gateway, token="")
        await client.get_template("assistant", "1")
        await client.close()
        self.assertNotIn("X-ADX-AUTH", gateway.requests[0].headers)

    async def test_retire_prewarm_uses_delete_route(self):
        gateway = MockGateway()
        gateway.queue(httpx.Response(200, json={}))
        client = make_client(gateway)
        await client.retire_prewarm("snapshot-1")
        await client.close()
        request = gateway.requests[0]
        self.assertEqual(request.method, "DELETE")
        self.assertEqual(request.url.path, "/api/agent/v2/prewarm-artifacts/snapshot-1")


class AliasTests(unittest.IsolatedAsyncioTestCase):
    async def test_get_alias_unwraps_snapshot(self):
        gateway = MockGateway()
        gateway.queue(
            httpx.Response(
                200,
                json={"alias": {"config": {"seed": "s", "versions": []}, "revision": "5"}},
            )
        )
        client = make_client(gateway)
        snapshot = await client.get_alias("assistant", "production")
        await client.close()
        self.assertEqual(gateway.requests[0].url.path, "/api/agent/v2/templates/assistant/aliases/production")
        self.assertEqual(snapshot.revision, "5")
        self.assertEqual(snapshot.seed, "s")

    async def test_put_alias_body_and_success(self):
        gateway = MockGateway()
        gateway.queue(httpx.Response(200, json={"alias": {"config": {}, "revision": "6"}}))
        client = make_client(gateway)
        snapshot = await client.put_alias(
            "assistant",
            "production",
            seed="s",
            versions=(("1", 9), ("2", 1)),
            expected_revision="5",
        )
        await client.close()
        request = gateway.requests[0]
        self.assertEqual(request.method, "PUT")
        self.assertEqual(request.url.path, "/api/agent/v2/templates/assistant/aliases/production")
        body = json.loads(request.content)
        self.assertEqual(body["seed"], "s")
        self.assertEqual(body["versions"], [{"version": "1", "weight": 9}, {"version": "2", "weight": 1}])
        self.assertEqual(body["expected_revision"], "5")
        self.assertEqual(snapshot.revision, "6")

    async def test_get_alias_keeps_the_targeted_rules(self):
        gateway = MockGateway()
        gateway.queue(httpx.Response(200, json={"alias": {
            "config": {
                "seed": "s",
                "versions": [{"version": "1", "weight": 1}],
                "rules": [{"pattern": "^vip-.*$", "version": "1"}],
            },
            "revision": "5",
        }}))
        client = make_client(gateway)
        snapshot = await client.get_alias("assistant", "production")
        await client.close()
        self.assertEqual(snapshot.rules, (AliasRule(pattern="^vip-.*$", version="1"),))
        self.assertEqual(snapshot.to_json()["config"]["rules"], [{"pattern": "^vip-.*$", "version": "1"}])

    async def test_alias_read_modify_write_across_gateway_versions(self):
        version = {"version": "1", "weight": 1}
        rule = {"pattern": "^vip-.*$", "version": "1"}
        for get_extra, put_extra in [({"futureHint": 1}, {}), ({}, {"futureHint": 1})]:
            with self.subTest(get_extra=get_extra):
                gateway = MockGateway()
                for revision, extra in [("5", get_extra), ("6", put_extra)]:
                    config = {"seed": "s", "versions": [{**version, **extra}], "rules": [{**rule, **extra}], **extra}
                    gateway.queue(httpx.Response(200, json={"alias": {"config": config, "revision": revision}}))
                client = make_client(gateway)
                try:
                    current = await client.get_alias("assistant", "production")
                    updated = await client.put_alias(
                        "assistant", "production", seed=current.seed, versions=current.versions,
                        rules=current.rules, expected_revision=current.revision,
                    )
                finally:
                    await client.close()
                self.assertEqual([r.method for r in gateway.requests], ["GET", "PUT"])
                self.assertEqual(json.loads(gateway.requests[1].content), {
                    "seed": "s", "versions": [version], "rules": [rule], "expected_revision": "5",
                })
                self.assertEqual(updated.revision, "6")
                self.assertEqual(updated.to_json()["config"], current.to_json()["config"])
                self.assertNotIn("futureHint", json.dumps(updated.to_json()))

    def test_alias_snapshot_extensions_do_not_relax_known_fields_or_local_input(self):
        for entry, key, valid, invalid in [
            (VersionWeight, "versions", {"version": "1", "weight": 2}, {"weight": True}),
            (AliasRule, "rules", {"pattern": "^vip-.*$", "version": "1"}, {"pattern": 2}),
        ]:
            extended = {**valid, "futureHint": 1}
            with self.subTest(key=key):
                with self.assertRaises(PlanValidationError):
                    entry.from_json(extended)
                for item in [None, {"futureHint": 1}, {**extended, **invalid}]:
                    with self.assertRaises(PlanValidationError):
                        AliasSnapshot.from_json({"revision": "5", "config": {key: [item]}})
                with self.assertRaises(PlanValidationError):
                    AliasSnapshot.from_json({"config": {key: [extended]}})

    async def test_put_alias_rules_are_omitted_cleared_or_replaced(self):
        gateway = MockGateway()
        for _ in range(3):
            gateway.queue(httpx.Response(200, json={"alias": {"config": {}, "revision": "6"}}))
        client = make_client(gateway)
        versions = (("1", 1),)
        await client.put_alias("assistant", "production", seed="s", versions=versions)
        await client.put_alias("assistant", "production", seed="s", versions=versions, rules=())
        await client.put_alias(
            "assistant", "production", seed="s", versions=versions, rules=(AliasRule("^vip-.*$", "1"),)
        )
        await client.close()
        bodies = [json.loads(request.content) for request in gateway.requests]
        self.assertNotIn("rules", bodies[0])  # omitted: the server keeps (or demands) the rules
        self.assertEqual(bodies[1]["rules"], [])  # the explicit clear
        self.assertEqual(bodies[2]["rules"], [{"pattern": "^vip-.*$", "version": "1"}])

    async def test_put_alias_rejects_a_rule_for_an_unlisted_version_locally(self):
        gateway = MockGateway()
        client = make_client(gateway)
        with self.assertRaises(PlanValidationError):
            await client.put_alias(
                "assistant", "production", seed="s", versions=(("1", 1),), rules=(AliasRule("^vip-.*$", "9"),)
            )
        await client.close()
        self.assertEqual(gateway.requests, [])

    async def test_put_alias_conflict_reads_current_revision(self):
        gateway = MockGateway()
        gateway.envelope("conflict", "revision mismatch", 409)
        gateway.queue(
            httpx.Response(200, json={"alias": {"config": {}, "revision": "9"}})
        )
        client = make_client(gateway)
        with self.assertRaises(RevisionConflictError) as context:
            await client.put_alias(
                "assistant", "production", seed="s", versions=(("1", 1),), expected_revision="5"
            )
        await client.close()
        self.assertEqual(context.exception.current_revision, "9")
        self.assertIsInstance(context.exception, ConflictError)
        self.assertEqual(gateway.requests[1].url.path, "/api/agent/v2/templates/assistant/aliases/production")

    async def test_put_alias_rejects_invalid_versions_locally(self):
        gateway = MockGateway()
        client = make_client(gateway)
        with self.assertRaises(PlanValidationError):
            await client.put_alias("assistant", "123", seed="s", versions=(("1", 1),))
        with self.assertRaises(PlanValidationError):
            await client.put_alias("assistant", "prod", seed="s", versions=(("0", 1),))
        await client.close()
        self.assertEqual(gateway.requests, [])


class BindingTests(unittest.IsolatedAsyncioTestCase):
    async def test_list_bindings_page_and_parameters(self):
        gateway = MockGateway()
        gateway.queue(
            httpx.Response(
                200, json={"bindings": [{"binding_id": "a"}, {"binding_id": "b"}], "next_page_token": "tok"}
            )
        )
        gateway.queue(httpx.Response(200, json={"bindings": [{"binding_id": "c"}]}))
        gateway.queue(
            httpx.Response(
                200, json={"bindings": [{"binding_id": "a"}, {"binding_id": "b"}], "next_page_token": "tok"}
            )
        )
        client = make_client(gateway)
        bindings = [binding async for binding in client.iter_bindings("assistant", "production", page_size=2)]
        page = await client.list_bindings("assistant", "production", page_size=2)
        await client.close()
        self.assertEqual([binding["binding_id"] for binding in bindings], ["a", "b", "c"])
        self.assertEqual(page["next_page_token"], "tok")
        first, second, _third = gateway.requests[:3]
        self.assertIn("page_size=2", str(first.url))
        self.assertIn("templates/assistant/aliases/production/bindings", first.url.path)
        self.assertIn("page_token=tok", str(second.url))

    async def test_page_size_validation_is_local(self):
        gateway = MockGateway()
        client = make_client(gateway)
        with self.assertRaises(PlanValidationError):
            await client.list_bindings("assistant", "1", page_size=101)
        with self.assertRaises(PlanValidationError):
            await client.list_bindings("assistant", "1", page_size=0)
        await client.close()
        self.assertEqual(gateway.requests, [])

    async def test_get_and_delete_binding_routes(self):
        gateway = MockGateway()
        gateway.queue(httpx.Response(200, json={"binding": {"scope": {}, "generation": "adx-1"}}))
        gateway.queue(httpx.Response(200, json={"status": "deleted"}))
        client = make_client(gateway)
        binding = await client.get_binding("assistant", "1", "demo")
        await client.delete_binding("assistant", alias_reference(), "demo")
        await client.close()
        self.assertEqual(binding["generation"], "adx-1")
        get_request, delete_request = gateway.requests
        self.assertEqual(get_request.method, "GET")
        self.assertEqual(get_request.url.path, "/api/agent/v2/templates/assistant/versions/1/bindings/demo")
        self.assertEqual(delete_request.method, "DELETE")
        self.assertEqual(
            delete_request.url.path, "/api/agent/v2/templates/assistant/aliases/production/bindings/demo"
        )

    async def test_resolve_sends_protocol_body_and_triggers_activation(self):
        gateway = MockGateway()
        gateway.queue(
            httpx.Response(200, json={"environment_id": "env-1", "port": 18092, "protocol": "http"})
        )
        client = make_client(gateway)
        resolved = await client.resolve(
            "assistant", "1", "demo", protocol="http", port=18092, bypass_cache=True
        )
        await client.close()
        request = gateway.requests[0]
        self.assertEqual(request.method, "POST")
        self.assertTrue(request.url.path.endswith("/bindings/demo/resolve"))
        self.assertEqual(
            json.loads(request.content), {"protocol": "http", "port": 18092, "bypasscache": True}
        )
        self.assertEqual(resolved["environment_id"], "env-1")

    async def test_resolve_rejects_invalid_protocol_locally(self):
        gateway = MockGateway()
        client = make_client(gateway)
        with self.assertRaises(PlanValidationError):
            await client.resolve("assistant", "1", "demo", protocol="grpc")
        with self.assertRaises(PlanValidationError):
            await client.resolve("assistant", "1", "demo", protocol="http", port=70000)
        await client.close()
        self.assertEqual(gateway.requests, [])


class ErrorMappingTests(unittest.IsolatedAsyncioTestCase):
    async def test_not_found_error_carries_trace_id(self):
        gateway = MockGateway()
        gateway.envelope("not_found", None, 404)
        client = make_client(gateway)
        with self.assertRaises(NotFoundError) as context:
            await client.get_template("assistant", "99")
        await client.close()
        self.assertEqual(context.exception.trace_id, "trace-server")
        self.assertEqual(gateway.requests[0].url.path, "/api/agent/v2/templates/assistant/versions/99")

    async def test_read_timeout_is_unavailable_and_write_timeout_is_outcome_unknown(self):
        async def timeout_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("read timed out")

        client = make_client(timeout_handler)
        with self.assertRaises(UnavailableError):
            await client.get_template("assistant", "1")
        with self.assertRaises(OutcomeUnknownError):
            await client.delete_binding("assistant", "1", "demo")
        await client.close()

    async def test_connection_failure_is_transport_error(self):
        def failing_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("refused")

        client = make_client(failing_handler)
        with self.assertRaises(TransportError):
            await client.get_template("assistant", "1")
        await client.close()

    async def test_pool_timeout_is_transport_error_for_reads_and_writes(self):
        gateway = MockGateway()
        gateway.queue(httpx.PoolTimeout("pool exhausted"))
        gateway.queue(httpx.PoolTimeout("pool exhausted"))
        client = make_client(gateway)
        with self.assertRaises(TransportError):
            await client.get_template("assistant", "1")
        with self.assertRaises(TransportError):
            await client.delete_binding("assistant", "1", "demo")
        await client.close()

    async def test_non_envelope_error_is_conservative(self):
        gateway = MockGateway()
        gateway.queue(httpx.Response(502, text="<html>bad gateway</html>"))
        client = make_client(gateway)
        with self.assertRaises(Exception) as context:
            await client.get_template("assistant", "1")
        await client.close()
        self.assertEqual(type(context.exception).__name__, "ServerError")


class PrewarmTests(unittest.IsolatedAsyncioTestCase):
    async def test_wait_prewarm_ready_polls_until_ready(self):
        gateway = MockGateway()
        gateway.queue(httpx.Response(200, json={"template": {"snapshot_preparation": {"status": "pending"}}}))
        gateway.queue(httpx.Response(200, json={"template": {"snapshot_preparation": {"status": "ready"}}}))
        client = make_client(gateway)
        template = await client.wait_prewarm_ready(
            "assistant", "1", timeout_seconds=5, poll_interval_seconds=0.01
        )
        await client.close()
        self.assertEqual(template["snapshot_preparation"]["status"], "ready")
        self.assertEqual(len(gateway.requests), 2)

    async def test_wait_prewarm_failed_raises_with_reason(self):
        gateway = MockGateway()
        gateway.queue(
            httpx.Response(
                200, json={"template": {"snapshot_preparation": {"status": "failed", "reason": "probe"}}}
            )
        )
        client = make_client(gateway)
        with self.assertRaises(PrewarmFailedError) as context:
            await client.wait_prewarm_ready("assistant", "1", timeout_seconds=5, poll_interval_seconds=0.01)
        await client.close()
        self.assertEqual(context.exception.reason, "probe")

    async def test_wait_prewarm_times_out(self):
        gateway = MockGateway()

        async def always_pending(request: httpx.Request) -> httpx.Response:
            gateway.requests.append(request)
            return httpx.Response(200, json={"template": {"snapshot_preparation": {"status": "pending"}}})

        client = make_client(always_pending)
        with self.assertRaises(TimeoutError):
            await client.wait_prewarm_ready(
                "assistant", "1", timeout_seconds=0.05, poll_interval_seconds=0.01
            )
        await client.close()


class ReviewFidelityTests(unittest.IsolatedAsyncioTestCase):
    async def test_put_alias_conflict_with_a_failed_reread_keeps_the_original(self):
        # The re-read failing (or 404) keeps the server's plain 409: a
        # misattributed "the revision moved" must not be invented from None.
        gateway = MockGateway()
        gateway.envelope("conflict", "max replicas exceeded", 409)
        gateway.queue(httpx.Response(500, content=b"read failed"))
        client = make_client(gateway)
        with self.assertRaises(ConflictError) as context:
            await client.put_alias(
                "assistant", "production", seed="s", versions=(("1", 1),), expected_revision="5"
            )
        await client.close()
        self.assertNotIsInstance(context.exception, RevisionConflictError)

    async def test_plain_503_is_unavailable_not_generic(self):
        # The ingress answers an auth-dependency outage with a plain 503
        # (error-contract.md): an unavailability, not an unknown server error.
        gateway = MockGateway()
        gateway.queue(httpx.Response(503, content=b"iam unavailable"))
        client = make_client(gateway)
        with self.assertRaises(UnavailableError):
            await client.get_template("assistant", "1")
        await client.close()

    async def test_a_broken_content_encoding_is_classified(self):
        # httpx.DecodingError rides under RequestError, not TransportError:
        # a corrupt gzip body on a read is an unavailability, never a raw
        # httpx exception.
        gateway = MockGateway()
        gateway.queue(
            httpx.Response(
                200,
                stream=httpx.ByteStream(bytes([0x1F, 0x8B, 0x08]) + b"corrupt"),
                headers={"content-encoding": "gzip"},
            )
        )
        client = make_client(gateway)
        with self.assertRaises(UnavailableError):
            await client.get_template("assistant", "1")
        await client.close()


if __name__ == "__main__":
    unittest.main()
