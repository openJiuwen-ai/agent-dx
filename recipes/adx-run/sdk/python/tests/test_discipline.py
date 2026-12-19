"""Discipline tests: the constitutional clauses, enforced by mechanism.

1. binding identity: fixed before the first send, never reset, echoed forever;
2. outcome-unknown retry must use the same id (no fresh-binding bypass);
3. cleanup pending: the handle retries the same scope;
4. one active invocation per runtime;
5. the guardrail exposes no reset API (source-level assertion).
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "tests"))

import httpx  # noqa: E402

from mock_ingress import MockIngress, envelope  # noqa: E402

from adx_run import (  # noqa: E402
    AdxRun,
    BindingOptions,
    ConnectionConfig,
    RunConfig,
    RuntimeOptions,
    TemplateRef,
)
from adx_run.errors import (  # noqa: E402
    CleanupPendingError,
    InvalidStateError,
    OutcomeUnknownError,
)
from adx_run.runtime import CleanupHandle  # noqa: E402
from adx_run.transport import BindingGuardrail  # noqa: E402

ENDPOINT = "https://gateway.example:8443"


def seed_binding(ingress: MockIngress, binding_id: str = "demo") -> None:
    """Seed one published template and one active binding on the mock ingress."""
    ingress.templates[("assistant", "1")] = {"name": "assistant", "version": "1"}
    ingress.bindings[("e2e", "assistant", "1", binding_id)] = {
        "scope": {}, "generation": "adx-1", "current": {}, "phase": "active"
    }


def make_adx(ingress: MockIngress):
    return AdxRun(
        ConnectionConfig(endpoint=ENDPOINT, token=ingress.token), transport=ingress.transport()
    )


class IdentityDisciplineTests(unittest.IsolatedAsyncioTestCase):
    async def test_guardrail_has_no_reset_api(self):
        members = [name for name in dir(BindingGuardrail) if not name.startswith("__")]
        for forbidden in ("reset", "clear", "unpin", "forget", "drop"):
            for member in members:
                self.assertFalse(
                    member.lower().startswith(forbidden),
                    f"BindingGuardrail must not expose {member!r}",
                )

    async def test_identity_is_fixed_before_the_first_send(self):
        ingress = MockIngress()
        ingress.on_business("assistant", "1", None, lambda request: httpx.Response(200, json={}))
        adx = make_adx(ingress)
        config = RunConfig(template=TemplateRef.version("assistant", "1"))
        runtime = await adx.start_runtime(config)
        first = await runtime.invoke(None)
        captured = first.ids.binding_id
        self.assertIsNotNone(captured)
        second = await runtime.invoke(None)
        self.assertEqual(second.ids.binding_id, captured)
        self.assertEqual(runtime.binding_id, captured)
        # Even the first request names the identity, and the server echoes it.
        ids = [request.headers.get("x-adx-binding-id") for request in ingress.data_plane_requests]
        self.assertEqual(ids, [captured, captured])
        await runtime.stop(delete=False)
        await adx.close()

    async def test_retry_after_a_lost_response_reuses_the_binding(self):
        ingress = MockIngress()

        def flaky(request: httpx.Request) -> httpx.Response:
            if len(ingress.data_plane_requests) == 1:
                raise httpx.ReadError("response headers lost")
            return httpx.Response(200, json={"ok": True})

        ingress.on_business("assistant", "1", None, flaky)
        adx = make_adx(ingress)
        config = RunConfig(template=TemplateRef.version("assistant", "1"))
        runtime = await adx.start_runtime(config)
        first = await runtime.invoke(None)
        self.assertEqual(first.status, "outcome_unknown")
        self.assertEqual(first.error.retry, "same_operation")
        binding_id = first.ids.binding_id
        self.assertIsNotNone(binding_id, "the result must carry a reusable identity")
        second = await runtime.invoke(None)
        await runtime.stop(delete=False)
        await adx.close()
        self.assertEqual(second.status, "succeeded")
        self.assertEqual(second.ids.binding_id, binding_id)
        # The retry named the original identity: one binding for both attempts.
        ids = [request.headers.get("x-adx-binding-id") for request in ingress.data_plane_requests]
        self.assertEqual(ids, [binding_id, binding_id])
        self.assertEqual(len(ingress.bindings), 1)
        # Reusing the binding does not deduplicate the business POST itself.
        self.assertEqual(len(ingress.data_plane_requests), 2)

    async def test_outcome_unknown_keeps_identity_for_retry(self):
        ingress = MockIngress()

        def flaky(request: httpx.Request) -> httpx.Response:
            if len(ingress.data_plane_requests) == 1:
                return httpx.Response(
                    503,
                    content=envelope("outcome_unknown", "write may have landed"),
                    headers={"x-adx-binding-id": "demo"},
                )
            return httpx.Response(200, json={"ok": True}, headers={"x-adx-binding-id": "demo"})

        ingress.on_business("assistant", "1", "demo", flaky)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)
        first = await runtime.invoke(None)
        self.assertEqual(first.status, "outcome_unknown")
        self.assertEqual(first.ids.binding_id, "demo")
        second = await runtime.invoke(None)
        self.assertEqual(second.status, "succeeded")
        self.assertEqual(second.ids.binding_id, "demo")
        ids = [request.headers.get("x-adx-binding-id") for request in ingress.data_plane_requests]
        self.assertEqual(ids, ["demo", "demo"])
        await runtime.stop(delete=False)
        await adx.close()


class CleanupDisciplineTests(unittest.IsolatedAsyncioTestCase):
    async def test_delete_unknown_raises_cleanup_pending_with_same_scope_handle(self):
        ingress = MockIngress()
        seed_binding(ingress)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)

        # Make the DELETE time out: management timeout, delivery failure.
        async def timing_out_request(*args, **kwargs):
            raise OutcomeUnknownError("request timed out")

        with mock.patch.object(adx.low_level, "_request", timing_out_request):
            with self.assertRaises(CleanupPendingError) as context:
                await runtime.stop(delete=True)
        handle = context.exception.handle
        self.assertIsInstance(handle, CleanupHandle)
        self.assertEqual(handle.binding_id, "demo")
        self.assertEqual(runtime.state, "cleanup_pending")

        # Retrying with the handle completes the lifecycle: the binding is gone.
        await handle.retry()
        self.assertIsNone(ingress.binding_record("assistant", "1", "demo"))
        status = await handle.status()
        self.assertIsNone(status)
        await adx.close()

    async def test_stop_delete_success_sets_stopped(self):
        ingress = MockIngress()
        seed_binding(ingress)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)
        await runtime.stop(delete=True)
        self.assertEqual(runtime.state, "stopped")
        self.assertIsNone(ingress.binding_record("assistant", "1", "demo"))
        await adx.close()

    async def test_cleanup_retry_treats_a_lost_delete_response_as_complete(self):
        ingress = MockIngress()
        seed_binding(ingress)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)

        # The DELETE lands server-side, but its response is lost on the way back.
        async def delete_then_blackout(*args, **kwargs):
            ingress.bindings.pop(("e2e", "assistant", "1", "demo"))
            raise OutcomeUnknownError("response lost")

        with mock.patch.object(adx.low_level, "_request", delete_then_blackout):
            with self.assertRaises(CleanupPendingError) as context:
                await runtime.stop(delete=True)
        handle = context.exception.handle
        # The re-issued DELETE now sees 404: the confirmed end state.
        await handle.retry()
        self.assertIsNone(await handle.status())
        await adx.close()


class SerializationTests(unittest.IsolatedAsyncioTestCase):
    async def test_second_concurrent_invoke_is_rejected(self):
        ingress = MockIngress()

        async def slow_business(request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(0.2)
            return httpx.Response(200, json={"ok": True})

        ingress.on_business("assistant", "1", "demo", slow_business)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)
        first = asyncio.create_task(runtime.invoke(None))
        await asyncio.sleep(0.05)
        with self.assertRaises(InvalidStateError):
            await runtime.invoke(None)
        await first
        await runtime.stop(delete=False)
        await adx.close()

    async def test_invoke_after_stop_is_rejected(self):
        ingress = MockIngress()
        adx = make_adx(ingress)
        config = RunConfig(template=TemplateRef.version("assistant", "1"))
        runtime = await adx.start_runtime(config)
        await runtime.stop(delete=False)
        with self.assertRaises(InvalidStateError):
            await runtime.invoke(None)
        await adx.close()


class RetryHelperTests(unittest.IsolatedAsyncioTestCase):
    async def test_creation_deferred_hints_are_structured(self):
        from adx_run.errors import CreationDeferredError

        ingress = MockIngress()

        def deferred(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                503,
                content=envelope("creation_deferred", {"retry_after_unix_ms": 1733640000000}),
                headers={"x-adx-binding-id": "demo"},
            )

        ingress.on_business("assistant", "1", "demo", deferred)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)
        result = await runtime.invoke(None)
        self.assertEqual(result.status, "failed")
        platform_error = result.metadata.get("platform_error")
        self.assertIsInstance(platform_error, CreationDeferredError)
        self.assertEqual(platform_error.retry_after_unix_ms, 1733640000000)
        await runtime.stop(delete=False)
        await adx.close()

    async def test_not_ready_keeps_its_backoff_retry_advice(self):
        ingress = MockIngress()
        ingress.on_business(
            "assistant", "1", "demo", lambda request: httpx.Response(503, content=envelope("not_ready", "creating"))
        )
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)
        result = await runtime.invoke(None)
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "not_ready")
        self.assertEqual(result.error.retry, "after_backoff")
        self.assertEqual(result.error.outcome, "not_started")
        await runtime.stop(delete=False)
        await adx.close()


class MetadataLookupTests(unittest.IsolatedAsyncioTestCase):
    """``collect_metadata`` is best effort: a failed lookup never masks the business result."""

    async def invoke_with_failing_lookup(self, responder):
        ingress = MockIngress()
        ingress.on_business("assistant", "1", None, responder)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            runtime=RuntimeOptions(collect_metadata=True),
        )
        runtime = await adx.start_runtime(config)

        async def refused(*args, **kwargs):
            raise httpx.ConnectError("refused")

        with mock.patch.object(adx.low_level, "get_binding", refused):
            result = await runtime.invoke(None)
        await runtime.stop(delete=False)
        await adx.close()
        return result

    async def test_lookup_failure_keeps_a_successful_business_result(self):
        result = await self.invoke_with_failing_lookup(lambda request: httpx.Response(200, json={"ok": True}))
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(result.output, {"ok": True})
        self.assertIsNone(result.error)
        self.assertIsInstance(result.metadata["metadata_error"], httpx.ConnectError)

    async def test_lookup_failure_keeps_the_outcome_unknown_retry_advice(self):
        result = await self.invoke_with_failing_lookup(
            lambda request: httpx.Response(503, content=envelope("outcome_unknown", "write may have landed"))
        )
        self.assertEqual(result.status, "outcome_unknown")
        self.assertEqual(result.error.retry, "same_operation")
        self.assertIn("platform_error", result.metadata)
        self.assertIsInstance(result.metadata["metadata_error"], httpx.ConnectError)


if __name__ == "__main__":
    unittest.main()
