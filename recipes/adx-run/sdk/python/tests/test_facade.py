"""Facade integration tests: plan/doctor/run/start_runtime/attach on mock ingress."""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "tests"))

import httpx  # noqa: E402

from mock_ingress import TOKEN as INGRESS_TOKEN, MockIngress  # noqa: E402

from adx_run import (  # noqa: E402
    AdxRun,
    AliasRule,
    BindingOptions,
    ConnectionConfig,
    HarnessConfig,
    Resources,
    RunConfig,
    RuntimeOptions,
    Service,
    TemplateDraft,
    TemplateRef,
)
from adx_run.errors import (  # noqa: E402
    InvalidError,
    OutcomeUnknownError,
    PlanValidationError,
    ResponseLimitExceededError,
    UnsupportedCapabilityError,
)

ENDPOINT = "https://gateway.example:8443"


def make_config():
    return ConnectionConfig(endpoint=ENDPOINT, token=INGRESS_TOKEN)


def make_draft():
    return TemplateDraft(
        name="assistant",
        image="registry.example/assistant:v1",
        isolation_runtime="runc",
        resources=Resources(cpu_millis=500, memory_mib=256),
        env={"APP_MODE": "production"},
        service=(Service(protocol="http", port=18092),),
    )


def seed_template(ingress: MockIngress, ready: bool = True) -> None:
    """Seed one published template view (optionally Golden-ready) on the mock ingress."""
    preparation = {"status": "ready" if ready else "pending"}
    ingress.templates[("assistant", "1")] = {
        **make_draft().to_json(), "version": "1", "snapshot_preparation": preparation
    }


def make_adx(ingress: MockIngress):
    return AdxRun(make_config(), transport=ingress.transport())


class PlanTests(unittest.TestCase):
    def test_plan_is_purely_local_zero_requests(self):
        ingress = MockIngress()
        adx = make_adx(ingress)
        plan = adx.plan(RunConfig(template=TemplateRef.version("assistant", "1")))
        self.assertEqual(plan.adapter.name, "http_sse")
        self.assertTrue(plan.capabilities.streaming)
        self.assertEqual(len(ingress.requests), 0)

    def test_plan_fail_closed_on_invalid_config(self):
        adx = make_adx(MockIngress())
        cases = [
            RunConfig(template=TemplateRef.version("assistant", "01")),
            RunConfig(template=TemplateRef.alias("assistant", "123")),
            RunConfig(template=TemplateRef.version("assistant", "1"), runtime=RunConfig(
                template=TemplateRef.version("assistant", "1")
            ).runtime and type("R", (), {"timeout_seconds": 0, "max_response_bytes": 1, "max_events": 1})()),
        ]
        for config in cases:
            with self.subTest(template=config.template):
                self.assertRaises(PlanValidationError, adx.plan, config)

    def test_plan_rejects_warmup_in_m1(self):
        adx = make_adx(MockIngress())
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(warmup=True),
        )
        self.assertRaises(UnsupportedCapabilityError, adx.plan, config)


class RunTests(unittest.IsolatedAsyncioTestCase):
    async def test_run_publishes_draft_and_invokes(self):
        ingress = MockIngress()
        ingress.on_business(
            "assistant", "1", None, lambda request: httpx.Response(200, json={"marker": "ok"})
        )
        adx = make_adx(ingress)
        config = RunConfig(template=make_draft(), binding=BindingOptions())
        result = await adx.run(config, input_value={"q": 1}, parameters={"workspace": "w-user"})
        await adx.close()
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(result.output, {"marker": "ok"})
        self.assertIsNotNone(result.ids.binding_id)
        # The draft was published as version 1 and the binding persisted parameters.
        template = ingress.templates[("assistant", "1")]
        self.assertEqual(template["version"], "1")
        binding = list(ingress.bindings.values())[0]
        self.assertEqual(binding["parameters"], {"workspace": "w-user"})

    async def test_run_with_template_ref_reuses_binding(self):
        ingress = MockIngress()
        ingress.on_business("assistant", "1", "demo", lambda request: httpx.Response(200, json={"n": 1}))
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo", parameters={"workspace": "w-user"}),
        )
        first = await adx.run(config, input_value=None)
        second = await adx.run(config, input_value=None)
        await adx.close()
        self.assertEqual(first.ids.binding_id, "demo")
        self.assertEqual(second.ids.binding_id, "demo")
        self.assertEqual(first.output, {"n": 1})
        # Parameters fly only on the first request.
        data = [request for request in ingress.data_plane_requests]
        self.assertIn("x-adx-parameters", data[0].headers)
        self.assertIn("x-adx-binding-id", data[0].headers)
        self.assertIn("x-adx-binding-id", data[1].headers)

    async def test_run_rejects_double_parameters(self):
        adx = make_adx(MockIngress())
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(parameters={"a": "1"}),
        )
        with self.assertRaises(PlanValidationError):
            await adx.run(config, input_value=None, parameters={"b": "2"})
        await adx.close()

    async def test_run_rejects_an_invalid_binding_id_before_any_request(self):
        ingress = MockIngress()
        adx = make_adx(ingress)
        config = RunConfig(template=make_draft(), binding=BindingOptions(binding_id=""))
        with self.assertRaises(PlanValidationError):
            await adx.run(config, input_value=None)
        await adx.close()
        # Rejected before the draft is published: nothing reached the ingress.
        self.assertEqual(ingress.requests, [])

    async def test_run_retry_with_the_same_draft_keeps_the_template_version(self):
        ingress = MockIngress()

        def flaky(request: httpx.Request) -> httpx.Response:
            if len(ingress.data_plane_requests) == 1:
                raise httpx.ReadError("response headers lost")
            return httpx.Response(200, json={"ok": True})

        ingress.on_business("assistant", "1", "demo", flaky)
        adx = make_adx(ingress)
        config = RunConfig(template=make_draft(), binding=BindingOptions(binding_id="demo"))
        first = await adx.run(config, input_value=None, request_id="req-1")
        second = await adx.run(config, input_value=None, request_id="req-1")
        await adx.close()
        self.assertEqual(first.status, "outcome_unknown")
        self.assertEqual(second.status, "succeeded")
        # The retry landed: the operation no longer has a pending outcome.
        self.assertEqual(getattr(adx, "_pending_outcomes"), {})
        # The retried publish was idempotent: one version, and both runs target it.
        self.assertEqual(ingress.next_version["assistant"], 1)
        targets = {request.url.params["target"] for request in ingress.data_plane_requests}
        self.assertEqual(targets, {"urn:adx:template:assistant:1"})
        keys = [
            request.headers.get("idempotency-key")
            for request in ingress.requests
            if request.url.path == "/api/agent/v2/templates"
        ]
        self.assertEqual(len(keys), 2)
        self.assertEqual(keys[0], keys[1])
        self.assertTrue(keys[0].startswith("sdk-"))
        # The result names the scope actually used, so a retry can target it.
        self.assertEqual(second.ids.binding_id, "demo")
        self.assertEqual(second.ids.resolved_version, "1")

    async def test_run_reuses_the_publication_key_after_an_unknown_publish_outcome(self):
        ingress = MockIngress()
        ingress.on_business("assistant", "1", "demo", lambda request: httpx.Response(200, json={}))
        adx = make_adx(ingress)
        real_publish = adx.low_level.publish_template

        async def publish_then_blackout(draft, **kwargs):
            await real_publish(draft, **kwargs)  # the publication landed
            raise OutcomeUnknownError("publish response lost")

        config = RunConfig(template=make_draft(), binding=BindingOptions(binding_id="demo"))
        with mock.patch.object(adx.low_level, "publish_template", publish_then_blackout):
            with self.assertRaises(OutcomeUnknownError):
                await adx.run(config, input_value=None)
        result = await adx.run(config, input_value=None)
        await adx.close()
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(ingress.next_version["assistant"], 1)

    @staticmethod
    def flaky_after_write(ingress: MockIngress):
        """The server wrote the binding, then the response headers were lost once."""

        def flaky(request: httpx.Request) -> httpx.Response:
            if len(ingress.data_plane_requests) == 1:
                raise httpx.ReadError("response headers lost")
            return httpx.Response(200, json={"ok": True})

        ingress.on_business("assistant", "1", "*", flaky)

    async def test_retry_with_the_same_request_id_stays_on_the_original_operation(self):
        ingress = MockIngress()
        self.flaky_after_write(ingress)
        adx = make_adx(ingress)
        config = RunConfig(template=make_draft())  # no binding id: generated before the first send
        first = await adx.run(config, input_value=None, request_id="req-1")
        second = await adx.run(config, input_value=None, request_id="req-1")
        await adx.close()
        self.assertEqual((first.status, second.status), ("outcome_unknown", "succeeded"))
        # The retry continues the operation: same binding, same template version.
        self.assertEqual(second.ids.binding_id, first.ids.binding_id)
        self.assertEqual(second.ids.resolved_version, first.ids.resolved_version)
        self.assertEqual(len(ingress.bindings), 1)
        self.assertEqual(ingress.next_version["assistant"], 1)

    async def test_independent_calls_do_not_affect_each_other(self):
        ingress = MockIngress()
        self.flaky_after_write(ingress)
        adx = make_adx(ingress)
        config = RunConfig(template=TemplateRef.version("assistant", "1"))
        first = await adx.run(config, request_id="req-1")
        second = await adx.run(config, request_id="req-2")
        third = await adx.run(config)
        await adx.close()
        self.assertEqual(
            [result.status for result in (first, second, third)],
            ["outcome_unknown", "succeeded", "succeeded"],
        )
        # Each call is its own operation with its own binding.
        self.assertEqual(len({result.ids.binding_id for result in (first, second, third)}), 3)
        self.assertEqual(len(ingress.bindings), 3)
        # Once the first operation landed, its request id names a new operation.
        fourth = await adx.run(config, request_id="req-2")
        await adx.close()
        self.assertEqual(fourth.status, "succeeded")
        self.assertNotEqual(fourth.ids.binding_id, second.ids.binding_id)

    async def test_pending_operation_rejects_another_binding_before_any_request(self):
        ingress = MockIngress()
        self.flaky_after_write(ingress)
        adx = make_adx(ingress)
        first = await adx.run(RunConfig(template=make_draft()), request_id="req-1")
        self.assertEqual(first.status, "outcome_unknown")
        requests_so_far = len(ingress.requests)
        other = RunConfig(template=make_draft(), binding=BindingOptions(binding_id="other"))
        with self.assertRaises(PlanValidationError):
            await adx.run(other, request_id="req-1")
        await adx.close()
        # Nothing was sent for the rejected call: not even a draft publication.
        self.assertEqual(len(ingress.requests), requests_so_far)
        self.assertEqual(len(ingress.bindings), 1)

    async def test_invalid_request_shaping_is_rejected_before_the_draft_is_published(self):
        ingress = MockIngress()
        adx = make_adx(ingress)
        for path in ("relative", "/chat?target=abc", "/a/../b", "/x#y"):
            with self.subTest(path=path):
                config = RunConfig(template=make_draft(), adapter=HarnessConfig(path=path))
                with self.assertRaises(PlanValidationError):
                    adx.plan(config)
                with self.assertRaises(PlanValidationError):
                    await adx.run(config, input_value=None)
        # The same holds for what only this call adds: a transport-owned header.
        with self.assertRaises(PlanValidationError):
            await adx.run(RunConfig(template=make_draft()), input_value=None, headers={"X-ADX-Binding-Id": "x"})
        await adx.close()
        self.assertEqual(ingress.requests, [])
        self.assertEqual(ingress.templates, {})


class StartRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_multi_turn_reuses_identity_and_collects_events(self):
        ingress = MockIngress()
        ingress.on_business(
            "assistant", "1", "demo",
            lambda request: httpx.Response(200, json={"turn": len(ingress.data_plane_requests)}),
        )
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)
        async with runtime:
            first = await runtime.invoke(None)
            second = await runtime.invoke(None)
            self.assertEqual(first.output, {"turn": 1})
            self.assertEqual(second.output, {"turn": 2})
            self.assertEqual(runtime.binding_id, "demo")
        await adx.close()
        # Two turns, one binding id, parameters header never appears (none given).
        ids = [request.headers.get("x-adx-binding-id") for request in ingress.data_plane_requests]
        self.assertEqual(ids, ["demo", "demo"])

    async def test_attach_rejects_parameters(self):
        adx = make_adx(MockIngress())
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo", parameters={"a": "1"}),
        )
        with self.assertRaises(PlanValidationError):
            await adx.start_runtime(config, attach=True)
        await adx.close()

    async def test_attach_by_template_string(self):
        ingress = MockIngress()
        ingress.on_business("assistant", "prod", "demo", lambda request: httpx.Response(200, json={"ok": True}))
        adx = make_adx(ingress)
        runtime = await adx.attach("assistant:prod", "demo")
        result = await runtime.invoke(None)
        await runtime.stop(delete=False)
        await adx.close()
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(runtime.binding_id, "demo")

    async def test_collect_metadata_looks_up_preset_generated_and_attached_bindings(self):
        ingress = MockIngress()
        seed_template(ingress)  # the mock serves binding records only under a published template
        ingress.on_business("assistant", "1", "*", lambda request: httpx.Response(200, json={"ok": True}))
        adx = make_adx(ingress)
        template = TemplateRef.version("assistant", "1")
        options = RuntimeOptions(collect_metadata=True)
        preset = RunConfig(template=template, binding=BindingOptions(binding_id="demo"), runtime=options)
        attached = RunConfig(template=template, binding=BindingOptions(binding_id="attached"), runtime=options)

        async def one(config, *, attach=False):
            runtime = await adx.start_runtime(config, attach=attach)
            try:
                return await runtime.invoke(None)
            finally:
                await runtime.stop(delete=False)

        first, generated, third = (
            await one(preset),
            await one(RunConfig(template=template, runtime=options)),
            await one(attached, attach=True),
        )
        await adx.close()
        for result in (first, generated, third):
            self.assertEqual(result.status, "succeeded")
            self.assertTrue(result.ids.binding_generation, result.ids)
            self.assertEqual(result.ids.resolved_version, "1")
        self.assertEqual((first.ids.binding_id, third.ids.binding_id), ("demo", "attached"))
        self.assertNotIn(generated.ids.binding_id, ("demo", "attached"))
        # Exactly one binding GET per invocation on the management plane.
        lookups = [
            request for request in ingress.requests if request.url.path.startswith("/api/agent/v2")
        ]
        self.assertEqual(len(lookups), 3)
        self.assertEqual(
            sorted(request.url.path.rsplit("/", 1)[1] for request in lookups),
            sorted([first.ids.binding_id, generated.ids.binding_id, "attached"]),
        )

    async def test_stream_requires_streaming_capability(self):
        from adx_run import AdapterCapabilities, AdapterRegistry, HarnessAdapter

        class NoStreamAdapter(HarnessAdapter):
            name = "no_stream"
            capabilities = AdapterCapabilities(streaming=False, transports=("http",))

            async def invoke(self, transport, request):
                return None

        registry = AdapterRegistry()
        registry.register("no_stream", NoStreamAdapter)
        ingress = MockIngress()
        adx = AdxRun(make_config(), registry=registry, transport=ingress.transport())
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            adapter=HarnessConfig(name="no_stream"),
        )
        runtime = await adx.start_runtime(config, binding_id="demo")
        with self.assertRaises(UnsupportedCapabilityError):
            stream = runtime.stream(None)
            await stream.__anext__()
        await runtime.stop(delete=False)
        await adx.close()

    async def test_start_runtime_requires_published_reference(self):
        adx = make_adx(MockIngress())
        with self.assertRaises(PlanValidationError):
            await adx.start_runtime(RunConfig(template=make_draft()))
        await adx.close()

    async def test_max_response_bytes_bounds_plain_and_sse_reads(self):
        body = b"01234567"  # 8 bytes
        ingress = MockIngress()
        ingress.on_business("assistant", "1", None, lambda request: httpx.Response(200, content=body))
        adx = make_adx(ingress)

        async def read_with(limit, read):
            config = RunConfig(
                template=TemplateRef.version("assistant", "1"),
                runtime=RuntimeOptions(max_response_bytes=limit),
            )
            runtime = await adx.start_runtime(config)
            try:
                return await read(runtime)
            finally:
                await runtime.stop(delete=False)

        def invoke(runtime):
            return runtime.invoke(None)
        self.assertEqual((await read_with(9, invoke)).status, "succeeded")
        self.assertEqual((await read_with(8, invoke)).status, "succeeded")
        with self.assertRaises(ResponseLimitExceededError):
            await read_with(7, invoke)

        # The same budget bounds SSE parsing: "data: " + body + "\n\n" is 16 bytes.
        ingress.on_business(
            "assistant",
            "1",
            None,
            lambda request: httpx.Response(
                200, content=b"data: " + body + b"\n\n", headers={"content-type": "text/event-stream"}
            ),
        )

        def collect(runtime):
            return runtime.collect_events(None)
        self.assertEqual(len(await read_with(16, collect)), 1)
        with self.assertRaises(ResponseLimitExceededError):
            await read_with(15, collect)
        await adx.close()


class DoctorTests(unittest.IsolatedAsyncioTestCase):
    async def test_doctor_all_green_for_existing_template(self):
        ingress = MockIngress()
        seed_template(ingress)
        adx = make_adx(ingress)
        report = await adx.doctor(RunConfig(template=TemplateRef.version("assistant", "1")))
        await adx.close()
        self.assertTrue(report.ok, report)
        names = [check.name for check in report.checks]
        self.assertIn("local_validation", names)
        self.assertIn("template", names)
        self.assertIn("golden", names)
        self.assertIn("adapter_transport", names)

    async def test_doctor_fails_for_missing_template(self):
        adx = make_adx(MockIngress())
        report = await adx.doctor(RunConfig(template=TemplateRef.version("ghost", "9")))
        await adx.close()
        self.assertEqual(report.status, "failed")
        template_check = [check for check in report.checks if check.name == "template"]
        self.assertEqual(template_check[0].status, "failed")

    async def test_doctor_never_touches_the_data_plane(self):
        ingress = MockIngress()
        seed_template(ingress)
        adx = make_adx(ingress)
        await adx.doctor(RunConfig(template=TemplateRef.version("assistant", "1")), binding_id="demo")
        await adx.close()
        self.assertEqual(ingress.data_plane_requests, [])
        # No resolve was issued either.
        self.assertFalse(any("/resolve" in request.url.path for request in ingress.requests))

    async def test_doctor_flags_parameter_mismatch_on_existing_binding(self):
        ingress = MockIngress()
        ingress.templates[("assistant", "1")] = {**make_draft().to_json(), "version": "1"}
        ingress.bindings[("e2e", "assistant", "1", "demo")] = {
            "scope": {},
            "generation": "adx-1",
            "current": {},
            "phase": "active",
            "parameters": {"workspace": "w-other"},
        }
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo", parameters={"workspace": "w-user"}),
        )
        report = await adx.doctor(config, binding_id="demo")
        await adx.close()
        binding_check = [check for check in report.checks if check.name == "binding"]
        self.assertEqual(binding_check[0].status, "degraded")
        self.assertEqual(report.status, "degraded")

    async def test_doctor_local_failure_short_circuits(self):
        adx = make_adx(MockIngress())
        report = await adx.doctor(RunConfig(template=TemplateRef.version("assistant", "01")))
        await adx.close()
        self.assertEqual(report.status, "failed")
        self.assertEqual(report.checks[0].name, "local_validation")


class NamespaceTests(unittest.IsolatedAsyncioTestCase):
    async def test_templates_alias_and_binding_namespaces(self):
        ingress = MockIngress()
        adx = make_adx(ingress)
        published = await adx.templates.publish(make_draft(), idempotency_key="k1")
        self.assertEqual(published["version"], "1")
        # Idempotent replay.
        replay = await adx.templates.publish(make_draft(), idempotency_key="k1")
        self.assertEqual(replay["version"], "1")
        template = await adx.templates.get("assistant", "1")
        self.assertEqual(template["name"], "assistant")
        alias = await adx.aliases.put(
            "assistant", "production", seed="s", versions=(("1", 1),)
        )
        self.assertEqual(alias.revision, "1")
        await adx.close()

    async def test_alias_with_rules_is_read_modified_and_written_back(self):
        ingress = MockIngress()
        adx = make_adx(ingress)
        rule = AliasRule(pattern="^vip-", version="1")
        created = await adx.aliases.put(
            "assistant", "production", seed="s", versions=(("1", 1), ("2", 1)), rules=(rule,)
        )
        self.assertEqual(created.rules, (rule,))
        snapshot = await adx.aliases.get("assistant", "production")
        self.assertEqual(snapshot.rules, (rule,))
        # Adjusting the weights without sending the rules back would erase them;
        # the server refuses an update that omits existing rules.
        with self.assertRaises(InvalidError):
            await adx.aliases.put(
                "assistant",
                "production",
                seed=snapshot.seed,
                versions=(("1", 1), ("2", 9)),
                expected_revision=snapshot.revision,
            )
        updated = await adx.aliases.put(
            "assistant",
            "production",
            seed=snapshot.seed,
            versions=(("1", 1), ("2", 9)),
            expected_revision=snapshot.revision,
            rules=snapshot.rules,
        )
        self.assertEqual(updated.rules, (rule,))
        self.assertEqual([(entry.version, entry.weight) for entry in updated.versions], [("1", 1), ("2", 9)])
        # An explicit empty list is the only way to clear them.
        cleared = await adx.aliases.put(
            "assistant",
            "production",
            seed="s",
            versions=(("1", 1), ("2", 9)),
            expected_revision=updated.revision,
            rules=(),
        )
        self.assertEqual(cleared.rules, ())
        await adx.close()

    async def test_list_bindings_via_namespace(self):
        ingress = MockIngress()
        seed_template(ingress)
        ingress.bindings[("e2e", "assistant", "1", "b1")] = {
            "scope": {}, "generation": "g", "current": {}, "phase": "active"
        }
        adx = make_adx(ingress)
        page = await adx.bindings.list("assistant", "1")
        self.assertEqual(len(page["bindings"]), 1)
        await adx.close()


async def start_raw_http_server(frames, *, header_delay=0.0, frame_gap=0.0):
    """A real TCP server answering with chunked SSE ``frames``.

    ``header_delay`` postpones the response headers and ``frame_gap`` separates
    the frames. ``MockTransport`` never applies socket timeouts, so the
    data-plane deadline is only observable over a real socket.
    """

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await reader.readuntil(b"\r\n\r\n")
            await asyncio.sleep(header_delay)
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                b"X-ADX-Binding-Id: demo\r\nTransfer-Encoding: chunked\r\n\r\n"
            )
            for index, frame in enumerate(frames):
                if index:
                    await asyncio.sleep(frame_gap)
                writer.write(f"{len(frame):x}\r\n".encode() + frame + b"\r\n")
                await writer.drain()
            writer.write(b"0\r\n\r\n")
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass  # the client hit its deadline and closed; expected
        finally:
            writer.close()

    return await asyncio.start_server(handle, "127.0.0.1", 0)


class RealSocketDeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def start_runtime(self, port: int, timeout_seconds: float, *, transport=None):
        adx = AdxRun(
            ConnectionConfig(endpoint=f"http://127.0.0.1:{port}", allow_http=True), transport=transport
        )
        runtime = await adx.start_runtime(
            RunConfig(
                template=TemplateRef.version("assistant", "1"),
                runtime=RuntimeOptions(timeout_seconds=timeout_seconds),
            )
        )
        return adx, runtime

    async def test_established_sse_survives_a_frame_gap_longer_than_the_deadline(self):
        server = await start_raw_http_server([b"data: first\n\n", b"data: second\n\n"], frame_gap=0.8)
        try:
            adx, runtime = await self.start_runtime(server.sockets[0].getsockname()[1], 0.25)
            events = await runtime.collect_events(None)
            await runtime.stop(delete=False)
            await adx.close()
            self.assertEqual([event.data for event in events], ["first", "second"])
        finally:
            server.close()
            await server.wait_closed()

    async def test_an_abandoned_stream_frees_its_connection_for_the_next_request(self):
        # A pool of exactly one connection: the first response is left unread
        # (the stream is closed after its first frame), and the next request on
        # the same runtime must still get the connection.
        open_responses = 0

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            nonlocal open_responses
            try:
                await reader.readuntil(b"\r\n\r\n")
                open_responses += 1
                if open_responses == 1:
                    writer.write(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                        b"X-ADX-Binding-Id: demo\r\nTransfer-Encoding: chunked\r\n\r\n"
                        b"f\r\ndata: first\n\n\r\n"
                    )
                    await writer.drain()
                    await reader.read(1)  # held open until the client releases it
                else:
                    body = b'{"ok": true}'
                    writer.write(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                        b"X-ADX-Binding-Id: demo\r\n"
                        b"Content-Length: " + str(len(body)).encode("ascii") + b"\r\n\r\n" + body
                    )
                    await writer.drain()
            except (ConnectionError, asyncio.IncompleteReadError):
                pass
            finally:
                writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        try:
            transport = httpx.AsyncHTTPTransport(limits=httpx.Limits(max_connections=1))
            adx, runtime = await self.start_runtime(
                server.sockets[0].getsockname()[1], 5.0, transport=transport
            )
            events = runtime.stream(None)
            self.assertEqual((await asyncio.wait_for(events.__anext__(), 3)).data, "first")
            await events.aclose()
            # Blocked on the unreleased connection, this would wait forever.
            result = await asyncio.wait_for(runtime.invoke(None), 3)
            await runtime.stop(delete=False)
            await adx.close()
            self.assertEqual((result.status, result.output), ("succeeded", {"ok": True}))
        finally:
            server.close()
            await server.wait_closed()

    async def test_deadline_still_ends_at_the_response_headers(self):
        server = await start_raw_http_server([], header_delay=0.6)
        try:
            adx, runtime = await self.start_runtime(server.sockets[0].getsockname()[1], 0.25)
            result = await runtime.invoke(None)
            await runtime.stop(delete=False)
            await adx.close()
            self.assertEqual(result.status, "outcome_unknown")
        finally:
            server.close()
            await server.wait_closed()


if __name__ == "__main__":
    unittest.main()
