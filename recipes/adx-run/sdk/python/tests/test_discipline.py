"""Discipline tests: the constitutional clauses, enforced by mechanism.

1. binding identity: fixed before the first send, never reset, echoed forever;
2. outcome-unknown retry must use the same id (no fresh-binding bypass);
3. cleanup pending: the handle retries the same scope at its generation;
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
    RunResult,
    TemplateRef,
)
from adx_run.errors import (  # noqa: E402
    CleanupPendingError,
    ConflictError,
    InvalidStateError,
    NotFoundError,
    OutcomeUnknownError,
    ResponseLimitExceededError,
    TransportError,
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


def lose_delete_response(adx: AdxRun):
    """Make the management DELETE land server-side, then lose its response."""
    delete = adx.low_level.delete_binding

    async def delete_then_blackout(*args, **kwargs):
        await delete(*args, **kwargs)
        raise OutcomeUnknownError("response lost")

    return mock.patch.object(adx.low_level, "delete_binding", delete_then_blackout)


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
        async def timing_out_delete(*args, **kwargs):
            raise OutcomeUnknownError("request timed out")

        with mock.patch.object(adx.low_level, "delete_binding", timing_out_delete):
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

    async def test_stop_with_delete_before_the_first_send_ends_stopped(self):
        # The identity was only generated locally: the server answers 404,
        # which is the confirmed end state rather than an error.
        ingress = MockIngress()
        adx = make_adx(ingress)
        runtime = await adx.start_runtime(RunConfig(template=TemplateRef.version("assistant", "1")))
        await runtime.stop(delete=True)
        self.assertEqual(runtime.state, "stopped")
        # The runtime is closed for good: a typed rejection, not a closed-client error.
        with self.assertRaises(InvalidStateError):
            await runtime.invoke(None)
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
        with lose_delete_response(adx):
            with self.assertRaises(CleanupPendingError) as context:
                await runtime.stop(delete=True)
        handle = context.exception.handle
        # The conditional DELETE conflicts on the missing record; reading it
        # back as 404 is the confirmed end state.
        await handle.retry()
        self.assertIsNone(await handle.status())

        # A 404 on the re-issued DELETE is that end state as well.
        async def already_gone(*args, **kwargs):
            raise NotFoundError("already deleted")

        with mock.patch.object(adx.low_level, "delete_binding", already_gone):
            await handle.retry()
        await adx.close()

    async def test_cleanup_retry_keeps_a_binding_rebuilt_under_the_same_id(self):
        ingress = MockIngress()
        seed_binding(ingress)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)

        # The DELETE lands server-side, but its response is lost on the way back.
        with lose_delete_response(adx):
            with self.assertRaises(CleanupPendingError) as context:
                await runtime.stop(delete=True)
        handle = context.exception.handle
        # The same id is rebuilt under another generation before the retry.
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}
        ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
        self.assertEqual((await handle.status())["generation"], "replacement")
        with self.assertRaises(ConflictError):
            await handle.retry()
        # The newer binding is untouched, and both DELETEs named the
        # generation read before the first one.
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        deletes = [request for request in ingress.requests if request.method == "DELETE"]
        self.assertEqual(
            [request.url.params.get("expected_generation") for request in deletes],
            ["adx-1", "adx-1"],
        )
        await adx.close()

    async def test_an_undelivered_deletion_leaves_a_handle_that_retries(self):
        # The DELETE, or the read of the generation before it, never reaches
        # the server: the binding is still there and the handle deletes it.
        ingress = MockIngress()
        seed_binding(ingress)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        for failing in ("delete_binding", "get_binding"):
            with self.subTest(failing=failing):
                seed_binding(ingress)
                runtime = await adx.start_runtime(config)

                async def undelivered(*args, **kwargs):
                    raise TransportError("connection to the gateway failed")

                with mock.patch.object(adx.low_level, failing, undelivered):
                    with self.assertRaises(CleanupPendingError) as context:
                        await runtime.stop(delete=True)
                self.assertEqual(runtime.state, "cleanup_pending")
                self.assertIsNotNone(ingress.binding_record("assistant", "1", "demo"))
                await context.exception.handle.retry()
                self.assertIsNone(ingress.binding_record("assistant", "1", "demo"))
        await adx.close()

    async def rebuilt_binding_survives_the_stop(self, options: RuntimeOptions) -> RunResult:
        """Use ``demo`` once, rebuild it under another generation, stop with delete."""
        ingress = MockIngress()
        seed_binding(ingress)
        ingress.on_business("assistant", "1", "demo", lambda request: httpx.Response(200, json={"ok": True}))
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
            runtime=options,
        )
        runtime = await adx.start_runtime(config)
        result = await runtime.invoke(None)
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}
        ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
        with self.assertRaises(ConflictError):
            await runtime.stop(delete=True)
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        deletes = [request for request in ingress.requests if request.method == "DELETE"]
        self.assertEqual([request.url.params.get("expected_generation") for request in deletes], ["adx-1"])
        await adx.close()
        return result

    async def test_a_binding_rebuilt_before_the_first_stop_is_kept(self):
        # The runtime has read the generation of its binding; another client
        # then rebuilds the same id. The runtime's own cleanup must leave that
        # newer binding alone: it reports the conflict instead of deleting it.
        result = await self.rebuilt_binding_survives_the_stop(RuntimeOptions(collect_metadata=True))
        self.assertEqual(result.ids.binding_generation, "adx-1")

    async def test_a_binding_rebuilt_before_the_first_stop_is_kept_by_default(self):
        # The default options read the generation after the first use all the
        # same, without enriching the ids.
        result = await self.rebuilt_binding_survives_the_stop(RuntimeOptions())
        self.assertIsNone(result.ids.binding_generation)

    async def test_deletion_contention_leaves_a_retryable_handle(self):
        # The server refuses the DELETE while the record stays at this
        # generation (its deletion compare-and-set lost): the deletion is not
        # confirmed, which is not a conflict with a rebuilt id.
        ingress = MockIngress()
        seed_binding(ingress)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)

        async def contended(*args, **kwargs):
            raise ConflictError("binding deletion contention", status=409)

        with mock.patch.object(adx.low_level, "delete_binding", contended):
            with self.assertRaises(CleanupPendingError) as context:
                await runtime.stop(delete=True)
        self.assertEqual(runtime.state, "cleanup_pending")
        self.assertEqual(ingress.binding_record("assistant", "1", "demo")["generation"], "adx-1")
        # The handle retries the same generation and completes the deletion.
        await context.exception.handle.retry()
        self.assertIsNone(ingress.binding_record("assistant", "1", "demo"))
        deletes = [request for request in ingress.requests if request.method == "DELETE"]
        self.assertEqual([request.url.params.get("expected_generation") for request in deletes], ["adx-1"])
        await adx.close()

    async def test_a_rebuild_inside_the_first_response_is_not_adopted(self):
        # Another client rebuilds the binding while the first request is
        # still being served: the generation read before that send keeps
        # the runtime's DELETE off the replacement record.
        ingress = MockIngress()
        seed_binding(ingress)
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}

        def business(request: httpx.Request) -> httpx.Response:
            ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
            return httpx.Response(200, json={"ok": True})

        ingress.on_business("assistant", "1", "demo", business)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)
        self.assertEqual((await runtime.invoke(None)).status, "succeeded")
        with self.assertRaises(ConflictError):
            await runtime.stop(delete=True)
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        deletes = [request for request in ingress.requests if request.method == "DELETE"]
        self.assertEqual([request.url.params.get("expected_generation") for request in deletes], ["adx-1"])
        await adx.close()

    async def test_a_rebuild_after_one_failed_generation_read_is_not_adopted(self):
        # One transient management failure on the first pre-send read: a
        # preset id never adopts a post-send record, so the deletion fails
        # closed whatever rebuild lands later — during or after the response.
        ingress = MockIngress()
        seed_binding(ingress)
        ingress.on_business("assistant", "1", "demo", lambda request: httpx.Response(200, json={"ok": True}))
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)

        get = adx.low_level.get_binding
        calls = {"count": 0}

        async def unavailable_once(*args, **kwargs):
            calls["count"] += 1
            if calls["count"] == 1:
                raise TransportError("management GET unavailable once")
            return await get(*args, **kwargs)

        with mock.patch.object(adx.low_level, "get_binding", unavailable_once):
            self.assertEqual((await runtime.invoke(None)).status, "succeeded")
        # The pre-send read failed once; a read after the send cannot prove
        # the record is the one the send used, so it is not even attempted.
        self.assertEqual(calls["count"], 1)
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}
        ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
        with self.assertRaises(CleanupPendingError) as context:
            await runtime.stop(delete=True)
        self.assertEqual(runtime.state, "cleanup_pending")
        with self.assertRaises(CleanupPendingError):
            await context.exception.handle.retry()
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        self.assertEqual([request for request in ingress.requests if request.method == "DELETE"], [])
        await adx.close()

    async def test_a_rebuild_inside_the_first_response_after_a_failed_pin_is_not_adopted(self):
        # The reviewer's scenario: the pre-send read fails transiently and
        # another client rebuilds the binding while the first request is
        # still being served. The post-response read is never taken for a
        # preset id, so the replacement is not adopted and not deleted.
        ingress = MockIngress()
        seed_binding(ingress)
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}

        def business(request: httpx.Request) -> httpx.Response:
            ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
            return httpx.Response(200, json={"ok": True})

        ingress.on_business("assistant", "1", "demo", business)
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)

        async def unavailable_once(*args, **kwargs):
            raise TransportError("management GET unavailable once")

        with mock.patch.object(adx.low_level, "get_binding", unavailable_once):
            self.assertEqual((await runtime.invoke(None)).status, "succeeded")
        self.assertIsNone(runtime.generation)
        with self.assertRaises(CleanupPendingError):
            await runtime.stop(delete=True)
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        self.assertEqual([request for request in ingress.requests if request.method == "DELETE"], [])
        await adx.close()

    async def test_refresh_status_does_not_adopt_for_a_used_preset_binding(self):
        # The public lookup reports the current record but never fixes the
        # generation of a used preset binding: a rebuild read through it must
        # not become the generation the DELETE is conditional on.
        ingress = MockIngress()
        seed_binding(ingress)
        ingress.on_business("assistant", "1", "demo", lambda request: httpx.Response(200, json={"ok": True}))
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)

        async def unavailable(*args, **kwargs):
            raise TransportError("management GET unavailable")

        with mock.patch.object(adx.low_level, "get_binding", unavailable):
            self.assertEqual((await runtime.invoke(None)).status, "succeeded")
        self.assertIsNone(runtime.generation)
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}
        ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
        # The lookup works again: it reports the rebuilt record, and that
        # record's generation is not adopted as this runtime's own.
        record = await runtime.refresh_status()
        self.assertIsNotNone(record)
        self.assertIsNone(runtime.generation)
        with self.assertRaises(CleanupPendingError):
            await runtime.stop(delete=True)
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        self.assertEqual([request for request in ingress.requests if request.method == "DELETE"], [])
        await adx.close()

    async def test_stop_with_an_unread_generation_fails_closed_after_use(self):
        # The generation could not be read at any use: a runtime that used
        # its binding does not fall back to deleting by the current record —
        # not at the stop, not on the handle's retry.
        ingress = MockIngress()
        seed_binding(ingress)
        ingress.on_business("assistant", "1", "demo", lambda request: httpx.Response(200, json={"ok": True}))
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        runtime = await adx.start_runtime(config)

        async def unavailable(*args, **kwargs):
            raise TransportError("management GET unavailable")

        with mock.patch.object(adx.low_level, "get_binding", unavailable):
            self.assertEqual((await runtime.invoke(None)).status, "succeeded")
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}
        ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
        with self.assertRaises(CleanupPendingError) as context:
            await runtime.stop(delete=True)
        self.assertEqual(runtime.state, "cleanup_pending")
        with self.assertRaises(CleanupPendingError):
            await context.exception.handle.retry()
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        self.assertEqual([request for request in ingress.requests if request.method == "DELETE"], [])
        await adx.close()

    async def test_a_post_delivery_exception_still_fails_closed_after_a_rebuild(self):
        # The response was delivered and the adapter raised reading it (over
        # budget): the send still counts as use, so a runtime whose generation
        # was never read does not delete a rebuilt record.
        ingress = MockIngress()
        seed_binding(ingress)
        ingress.on_business(
            "assistant", "1", "demo", lambda request: httpx.Response(200, json={"padding": "x" * 200})
        )
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
            runtime=RuntimeOptions(max_response_bytes=16),
        )
        runtime = await adx.start_runtime(config)

        get = adx.low_level.get_binding
        calls = {"count": 0}

        async def unavailable_once(*args, **kwargs):
            calls["count"] += 1
            if calls["count"] == 1:
                raise TransportError("management GET unavailable once")
            return await get(*args, **kwargs)

        with mock.patch.object(adx.low_level, "get_binding", unavailable_once):
            with self.assertRaises(ResponseLimitExceededError):
                await runtime.invoke(None)
        # Only the pre-send read ran and failed; the exception skipped the
        # post-response one, so the generation is unread although the request
        # was served.
        self.assertEqual(calls["count"], 1)
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}
        ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
        with self.assertRaises(CleanupPendingError) as context:
            await runtime.stop(delete=True)
        self.assertEqual(runtime.state, "cleanup_pending")
        with self.assertRaises(CleanupPendingError):
            await context.exception.handle.retry()
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        self.assertEqual([request for request in ingress.requests if request.method == "DELETE"], [])
        await adx.close()

    async def test_a_stream_exception_still_fails_closed_without_a_generation(self):
        # The stream entry sets ``used`` before its first event, so a stream
        # that raises mid-response with the generation never read fails its
        # deletion closed too.
        ingress = MockIngress()
        seed_binding(ingress)
        ingress.on_business(
            "assistant", "1", "demo", lambda request: httpx.Response(200, json={"padding": "x" * 200})
        )
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
            runtime=RuntimeOptions(max_response_bytes=16),
        )
        runtime = await adx.start_runtime(config)

        async def unavailable(*args, **kwargs):
            raise TransportError("management GET unavailable")

        with mock.patch.object(adx.low_level, "get_binding", unavailable):
            with self.assertRaises(ResponseLimitExceededError):
                async for _event in runtime.stream(None):
                    pass
        rebuilt = {"scope": {}, "generation": "replacement", "current": {}, "phase": "active"}
        ingress.bindings[("e2e", "assistant", "1", "demo")] = rebuilt
        with self.assertRaises(CleanupPendingError) as context:
            await runtime.stop(delete=True)
        self.assertEqual(runtime.state, "cleanup_pending")
        with self.assertRaises(CleanupPendingError):
            await context.exception.handle.retry()
        self.assertEqual(ingress.binding_record("assistant", "1", "demo"), rebuilt)
        self.assertEqual([request for request in ingress.requests if request.method == "DELETE"], [])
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

    async def test_admission_rejections_advise_a_backoff_retry(self):
        ingress = MockIngress()
        adx = make_adx(ingress)
        config = RunConfig(
            template=TemplateRef.version("assistant", "1"),
            binding=BindingOptions(binding_id="demo"),
        )
        for kind in ("admission_queue_full", "admission_wait_timeout"):
            with self.subTest(kind=kind):
                ingress.on_business(
                    "assistant",
                    "1",
                    "demo",
                    lambda request, kind=kind: httpx.Response(429, content=envelope(kind, "busy", 429)),
                )
                runtime = await adx.start_runtime(config)
                result = await runtime.invoke(None)
                self.assertEqual(result.status, "failed")
                self.assertEqual(
                    (result.error.code, result.error.retry, result.error.outcome),
                    (kind, "after_backoff", "not_started"),
                )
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
