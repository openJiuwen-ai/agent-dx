"""HTTP adapter tests: http_sse, openai_chat, openai_responses (mock SSE)."""

from __future__ import annotations

import asyncio
import functools
import sys
import unittest
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

import httpx  # noqa: E402

from adx_run.adapters import (  # noqa: E402
    AdapterCapabilities,
    AdapterRequest,
    default_registry,
    drain_events,
)
from adx_run.adapters.http_sse import HttpSseAdapter, SseParser  # noqa: E402
from adx_run.adapters.openai_chat import OpenAiChatAdapter  # noqa: E402
from adx_run.adapters.openai_responses import OpenAiResponsesAdapter  # noqa: E402
from adx_run.errors import PlanValidationError, UnsupportedCapabilityError  # noqa: E402
from adx_run.results import Event, UsageMetrics  # noqa: E402
from adx_run.transport import DataPlaneTransport  # noqa: E402

ENDPOINT = "https://gateway.example:8443"
TOKEN = "tenant-token-abcdef0123456789"


def make_transport(handler, parameters=None):
    client = httpx.AsyncClient(
        base_url=ENDPOINT, transport=httpx.MockTransport(handler), follow_redirects=False
    )
    transport = DataPlaneTransport(
        client,
        template="assistant",
        reference="prod",
        timeout_seconds=30.0,
        token=TOKEN,
        parameters=parameters,
    )
    return transport, client


async def invoke(handler, adapter, request):
    """Invoke one adapter against a mock handler; the client is always closed."""
    transport, client = make_transport(handler)
    try:
        return await adapter.invoke(transport, request)
    finally:
        await client.aclose()


async def collect_stream(handler, adapter, request):
    """Drain one adapter stream against a mock handler; the client is always closed."""
    transport, client = make_transport(handler)
    try:
        return [event async for event in adapter.stream(transport, request)]
    finally:
        await client.aclose()


def envelope_error(status, kind, message=None):
    body = {"code": status, "message": "outer", "error": {"kind": kind, "message": message}}
    return httpx.Response(status, json=body, headers={"x-adx-binding-id": "demo", "x-trace-id": "t-1"})


class SseParserTests(unittest.TestCase):
    def test_frames_event_data_and_dispatch(self):
        parser = SseParser(1024)
        frames = list(parser.feed(b"event: status\ndata: {\"a\":1}\n\ndata: two\n\ndata: l1\ndata: l2\n\n"))
        self.assertEqual(frames, [("status", '{"a":1}'), (None, "two"), (None, "l1\nl2")])
        self.assertEqual(list(parser.finish()), [])

    def test_crlf_comments_and_done(self):
        parser = SseParser(1024)
        frames = list(parser.feed(b": keepalive\r\ndata: [DONE]\r\n\r\n"))
        self.assertEqual(frames, [(None, "[DONE]")])

    def test_multibyte_split_across_chunks(self):
        parser = SseParser(1024)
        text = "data: 助手\n\n"
        raw = text.encode("utf-8")
        mid = 4
        frames = list(parser.feed(raw[:mid])) + list(parser.feed(raw[mid:]))
        self.assertEqual(frames, [(None, "助手")])

    def test_no_trailing_newline_still_dispatches(self):
        parser = SseParser(1024)
        frames = list(parser.feed(b"data: tail"))
        self.assertEqual(frames, [])
        self.assertEqual(list(parser.finish()), [(None, "tail")])

    def test_budget_exceeded_fails_closed(self):
        parser = SseParser(10)
        from adx_run.errors import ResponseLimitExceededError

        with self.assertRaises(ResponseLimitExceededError):
            list(parser.feed(b"x" * 11))


class HttpSseAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_json_response_normalizes_to_output(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200, json={"marker": "ok"}, headers={"x-adx-binding-id": "demo", "x-trace-id": "t-1"}
            )

        result = await invoke(handler, HttpSseAdapter(), AdapterRequest(input={"q": 1}, path="/echo"))
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(result.output, {"marker": "ok"})
        self.assertEqual(result.ids.binding_id, "demo")
        self.assertEqual(result.ids.trace_id, "t-1")
        self.assertIsNone(result.usage)

    async def test_text_body_falls_back_to_raw_mode(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, text="plain text output")

        result = await invoke(handler, HttpSseAdapter(), AdapterRequest(input="query", path="/"))
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(result.output, "plain text output")

    async def test_business_error_is_failed_with_raw_body(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(404, json={"error": "business miss"})

        result = await invoke(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "http_404")
        self.assertEqual(result.raw.status, 404)

    async def test_platform_error_maps_to_outcome_unknown(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return envelope_error(503, "outcome_unknown", "write may have landed")

        result = await invoke(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual(result.status, "outcome_unknown")
        self.assertEqual(result.error.code, "outcome_unknown")
        self.assertEqual(result.ids.binding_id, "demo")

    async def test_sse_stream_yields_delta_events(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                content=b"event: status\ndata: {\"a\":1}\n\ndata: [DONE]\n\n",
                headers={"content-type": "text/event-stream", "x-adx-binding-id": "demo"},
            )

        events = await collect_stream(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual([event.kind for event in events], ["delta", "delta"])
        self.assertEqual(events[0].name, "status")
        self.assertEqual(events[0].data, '{"a":1}')

    async def test_query_and_headers_reach_the_business_request(self):
        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(200, json={})

        transport, client = make_transport(handler)
        adapter = HttpSseAdapter()
        await adapter.invoke(
            transport,
            AdapterRequest(
                input={"q": 1},
                path="/echo",
                query=[("x", "1")],
                headers=(("Authorization", "Bearer biz"),),
            ),
        )
        await client.aclose()
        request = captured[0]
        self.assertEqual(request.method, "POST")
        self.assertIn("/agent/http/echo", str(request.url))
        self.assertIn("x=1", str(request.url))
        self.assertIn("target=urn", str(request.url))
        self.assertEqual(request.headers["authorization"], "Bearer biz")
        self.assertEqual(request.headers["content-type"], "application/json")

    async def test_stream_reports_a_business_failure_instead_of_streaming_it(self):
        # A failed status without a platform envelope ends the stream with the
        # same failure signal as ``invoke``, whatever the body looks like.
        cases = (
            (404, "application/json", b'{"detail": "no such resource"}'),
            (500, "application/json", b'{"detail": "boom"}'),
            (503, "text/event-stream", b"data: boom\n\n"),
        )

        async def failing(request: httpx.Request, status: int, content_type: str, body: bytes) -> httpx.Response:
            # A forwarded business response always carries the identity echo
            # (the gateway writes it) — that is what tells a plain 503 of the
            # business apart from one answered at the gateway edge.
            return httpx.Response(
                status,
                content=body,
                headers={"content-type": content_type, "x-adx-binding-id": "demo"},
            )

        for status, content_type, body in cases:
            with self.subTest(status=status, content_type=content_type):
                handler = functools.partial(failing, status=status, content_type=content_type, body=body)
                events = await collect_stream(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
                self.assertEqual([(event.kind, event.name) for event in events], [("notice", "business_error")])
                self.assertEqual(events[0].data["code"], f"http_{status}")


class StreamingBusinessErrorTests(unittest.IsolatedAsyncioTestCase):
    """Truly-streaming business error bodies (no buffered mock shortcut).

    ``httpx.Response(content=...)`` is buffered and can be read twice; only a
    ``stream=`` body enforces the one-pass httpx contract. Adapters peek at the
    body via ``platform_error()`` and then read it again, so a non-envelope
    error body crashed with ``httpx.StreamConsumed`` before the body cache was
    introduced. These tests lock the regression in for all three HTTP adapters.
    """

    ADAPTERS = (
        ("http_sse", lambda: HttpSseAdapter(), AdapterRequest(input=None, path="/")),
        (
            "openai_chat",
            lambda: OpenAiChatAdapter(),
            AdapterRequest(
                input={"messages": [{"role": "user", "content": "hi"}]},
                path="/v1/chat/completions",
            ),
        ),
        (
            "openai_responses",
            lambda: OpenAiResponsesAdapter(),
            AdapterRequest(input={"input": "hi"}, path="/v1/responses"),
        ),
    )

    async def test_streamed_business_error_body_survives_classification(self):
        for name, factory, request in self.ADAPTERS:
            with self.subTest(adapter=name):
                async def handler(request_: httpx.Request) -> httpx.Response:
                    return httpx.Response(404, stream=httpx.ByteStream(b"no such resource"))

                result = await invoke(handler, factory(), request)
                self.assertEqual(result.status, "failed")
                self.assertEqual(result.error.code, "http_404")

    async def test_streamed_platform_envelope_still_classifies(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return envelope_error(503, "outcome_unknown", "write may have landed")

        result = await invoke(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual(result.status, "outcome_unknown")
        self.assertEqual(result.error.code, "outcome_unknown")

    async def test_classification_peek_leaves_large_business_body_intact(self):
        # 1 MiB + 100 bytes: beyond the platform-envelope peek budget, but well
        # within the adapter body budget; the full body must stay available.
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(404, stream=httpx.ByteStream(b"x" * (1024 * 1024 + 100)))

        result = await invoke(
            handler, HttpSseAdapter(body_budget=2 * 1024 * 1024), AdapterRequest(input=None, path="/")
        )
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "http_404")
        self.assertEqual(len(result.raw.body), 1024 * 1024 + 100)

    async def test_a_redirect_is_a_failure_never_output(self):
        # The client follows no redirects: an unexpected 3xx answer (a login
        # redirect from a proxy) is a failure signal like a 4xx, not HTML to
        # hand back as the business output.
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                302,
                content=b"<html>login</html>",
                headers={"location": "/login", "x-adx-binding-id": "demo"},
            )

        result = await invoke(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "http_302")
        events = await collect_stream(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual([(event.kind, event.name) for event in events], [("notice", "business_error")])
        self.assertEqual(events[0].data["code"], "http_302")

    async def test_a_bom_before_sse_frames_does_not_eat_the_first_frame(self):
        # The SSE grammar allows one U+FEFF ahead of the stream.
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                stream=httpx.ByteStream(
                    b"\xef\xbb\xbf" + b'data: {"a":1}\n\n' + b"data: [DONE]\n\n"
                ),
                headers={"content-type": "text/event-stream", "x-adx-binding-id": "demo"},
            )

        events = await collect_stream(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual([event.kind for event in events], ["delta", "delta"])
        self.assertEqual(events[0].data, '{"a":1}')

    async def test_a_bom_before_a_json_body_is_ignored(self):
        # RFC 8259 lets a JSON parser ignore one leading BOM.
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                content=b"\xef\xbb\xbf" + b'{"marker": "ok"}',
                headers={"x-adx-binding-id": "demo"},
            )

        result = await invoke(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(result.output, {"marker": "ok"})

    async def test_sse_media_type_matching_ignores_case_params_and_suffixes(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                stream=httpx.ByteStream(b'data: {"a":1}\n\n'),
                headers={"content-type": "Text/Event-Stream; charset=utf-8"},
            )

        events = await collect_stream(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual([event.kind for event in events], ["delta"])

        async def suffixed(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200, json={"a": 1}, headers={"content-type": "text/event-stream+xml"}
            )

        events = await collect_stream(suffixed, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual([event.kind for event in events], ["delta"])
        self.assertEqual(events[0].data, {"a": 1})

    async def test_plain_503_without_identity_is_platform_unavailability(self):
        # A forwarded business response always carries the binding identity
        # echo; a plain 503 without it was answered at the gateway edge (the
        # auth dependency, error-contract.md) and never reached the harness.
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(503, content=b"iam unavailable")

        result = await invoke(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "unavailable")
        self.assertEqual(result.error.retry, "after_backoff")

        async def business(request: httpx.Request) -> httpx.Response:
            return httpx.Response(503, content=b"business overload", headers={"x-adx-binding-id": "demo"})

        result = await invoke(business, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "http_503")

    async def test_caller_content_type_is_replaced_case_insensitively(self):
        # The adapter serializes a JSON body, so its content type is the one
        # on the wire — a caller's differently-cased variant must not produce
        # two headers.
        captured: dict[str, str] = {}

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.update(request.headers)
            return httpx.Response(200, json={}, headers={"x-adx-binding-id": "demo"})

        await invoke(
            handler,
            HttpSseAdapter(),
            AdapterRequest(input={"q": 1}, path="/", headers=(("Content-Type", "text/xml"),)),
        )
        values = [value for key, value in captured.items() if key.lower() == "content-type"]
        self.assertEqual(values, ["application/json"])

    async def test_bytes_input_keeps_the_callers_content_type(self):
        captured: dict[str, str] = {}

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.update(request.headers)
            return httpx.Response(200, json={}, headers={"x-adx-binding-id": "demo"})

        await invoke(
            handler,
            HttpSseAdapter(),
            AdapterRequest(input=b"raw", path="/", headers=(("Content-Type", "image/png"),)),
        )
        values = [value for key, value in captured.items() if key.lower() == "content-type"]
        self.assertEqual(values, ["image/png"])

    async def test_streamed_sse_events_are_parsed_incrementally(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                stream=httpx.ByteStream(b'event: status\ndata: {"a":1}\n\ndata: [DONE]\n\n'),
                headers={"content-type": "text/event-stream", "x-adx-binding-id": "demo"},
            )

        events = await collect_stream(handler, HttpSseAdapter(), AdapterRequest(input=None, path="/"))
        self.assertEqual([event.kind for event in events], ["delta", "delta"])
        self.assertEqual(events[0].name, "status")


class OpenAiChatAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_chat_completion_with_usage(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "id": "chatcmpl-1",
                    "object": "chat.completion",
                    "model": "gpt-x",
                    "choices": [
                        {"index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}
                    ],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 5,
                        "total_tokens": 15,
                        "prompt_tokens_details": {"cached_tokens": 4},
                    },
                },
                headers={"x-adx-binding-id": "demo"},
            )

        transport, client = make_transport(handler)
        adapter = OpenAiChatAdapter()
        result = await adapter.invoke(
            transport, AdapterRequest(input={"messages": [{"role": "user", "content": "hi"}]})
        )
        await client.aclose()
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(result.output["content"], "hi")
        self.assertEqual(
            result.usage,
            UsageMetrics(input_tokens=10, cached_input_tokens=4, output_tokens=5, total_tokens=15),
        )
        self.assertEqual(result.metadata["model"], "gpt-x")

    async def test_missing_usage_stays_unknown_not_zero(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={"id": "c", "object": "chat.completion", "choices": [{"index": 0, "message": {"content": "x"}}]},
            )

        result = await invoke(handler, OpenAiChatAdapter(), AdapterRequest(input={"messages": []}))
        self.assertIsNone(result.usage)

    async def test_protocol_mismatch_is_a_failed_result_not_an_exception(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, text="this is not openai")

        result = await invoke(handler, OpenAiChatAdapter(), AdapterRequest(input={"messages": []}))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "protocol_mismatch")
        self.assertEqual(result.output, "this is not openai")

    async def test_business_error_extracts_openai_error_object(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                401,
                json={"error": {"code": "invalid_api_key", "message": "bad key", "param": None}},
            )

        result = await invoke(handler, OpenAiChatAdapter(), AdapterRequest(input={"messages": []}))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "invalid_api_key")
        self.assertEqual(result.error.message, "bad key")

    async def test_stream_sets_stream_flag_and_yields_chunks(self):
        captured: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            body = (
                b'data: {"id":"c1","choices":[{"delta":{"content":"he"}}]}\n\n'
                b'data: {"choices":[{"delta":{"content":"llo"}}]}\n\n'
                b"data: {\"usage\":{\"prompt_tokens\":3,\"total_tokens\":4}}\n\n"
                b"data: [DONE]\n\n"
            )
            return httpx.Response(
                200,
                content=body,
                headers={"content-type": "text/event-stream", "x-adx-binding-id": "demo"},
            )

        transport, client = make_transport(handler)
        request = AdapterRequest(input={"messages": []}, request_id="req-1")
        stream = OpenAiChatAdapter().stream(transport, request)
        events = [event async for event in stream]
        await client.aclose()
        self.assertIn('"stream": true', captured[0].content.decode("utf-8"))
        chunks = [event for event in events if event.kind == "chunk"]
        self.assertEqual(len(chunks), 3)
        self.assertEqual(chunks[0].data["choices"][0]["delta"]["content"], "he")
        self.assertEqual(chunks[2].data["usage"]["total_tokens"], 4)

    async def test_request_missing_messages_fails_closed(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        transport, client = make_transport(handler)
        with self.assertRaises(PlanValidationError):
            await OpenAiChatAdapter().invoke(transport, AdapterRequest(input={"no": "messages"}))
        await client.aclose()

    async def stream_chat(self, body: bytes) -> list[Event]:
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200, content=body, headers={"content-type": "text/event-stream"}
            )

        return await collect_stream(handler, OpenAiChatAdapter(), AdapterRequest(input={"messages": []}))

    async def test_stream_error_frame_ends_the_stream_as_a_failure(self):
        # A 200 stream can report an error mid-way: it is a failure, and
        # nothing after it is delivered as output.
        events = await self.stream_chat(
            b'data: {"id":"c1","choices":[{"delta":{"content":"he"}}]}\n\n'
            b'data: {"error":{"code":"server_error","message":"boom"}}\n\n'
            b'data: {"id":"c1","choices":[{"delta":{"content":"late"}}]}\n\n'
        )
        self.assertEqual([event.kind for event in events], ["chunk", "notice"])
        self.assertEqual(events[-1].name, "business_error")
        self.assertEqual(events[-1].data["code"], "server_error")
        self.assertEqual(events[-1].data["outcome"], "terminal")

    async def test_stream_ended_before_the_turn_is_complete_is_a_failure(self):
        # No [DONE] and no chunk carrying a finish_reason: the output is cut.
        events = await self.stream_chat(b'data: {"id":"c1","choices":[{"delta":{"content":"he"}}]}\n\n')
        self.assertEqual(
            [(event.kind, event.name) for event in events], [("chunk", None), ("notice", "business_error")]
        )
        self.assertEqual(events[-1].data["code"], "stream_truncated")
        # A finish_reason completes the turn when a server omits [DONE].
        events = await self.stream_chat(b'data: {"id":"c1","choices":[{"delta":{},"finish_reason":"stop"}]}\n\n')
        self.assertEqual([(event.kind, event.name) for event in events], [("chunk", None)])

    async def test_unparsable_stream_frame_is_a_failure(self):
        events = await self.stream_chat(b"data: {not a chunk\n\ndata: [DONE]\n\n")
        self.assertEqual([(event.kind, event.name) for event in events], [("notice", "business_error")])
        self.assertEqual(events[0].data["code"], "protocol_mismatch")



class OpenAiResponsesAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_done_without_a_terminal_event_reports_truncation(self):
        # Compat proxies append a bare [DONE] after a truncation: it only
        # ends the loop, never counts as the terminal event.
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                stream=httpx.ByteStream(
                    b'event: response.output_text.delta\n'
                    b'data: {"type":"response.output_text.delta","delta":"hi"}\n\n'
                    b"data: [DONE]\n\n"
                ),
                headers={"content-type": "text/event-stream", "x-adx-binding-id": "demo"},
            )

        events = await collect_stream(
            handler, OpenAiResponsesAdapter(), AdapterRequest(input={"input": "hi"})
        )
        self.assertEqual(events[-1].name, "business_error")
        self.assertEqual(events[-1].data["code"], "stream_truncated")


    async def test_response_object_with_usage(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "id": "resp_1",
                    "object": "response",
                    "model": "gpt-x",
                    "status": "completed",
                    "output": [{"type": "message", "content": "hi"}],
                    "usage": {"input_tokens": 7, "output_tokens": 2, "total_tokens": 9},
                },
                headers={"x-adx-binding-id": "demo"},
            )

        result = await invoke(handler, OpenAiResponsesAdapter(), AdapterRequest(input={"input": "hi"}))
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(result.output["id"], "resp_1")
        self.assertEqual(result.usage.total_tokens, 9)
        self.assertEqual(result.usage.input_tokens, 7)

    async def test_unfinished_response_object_is_a_business_failure(self):
        cases = (
            ("failed", {"error": {"code": "server_error", "message": "the model failed"}}, "the model failed"),
            ("incomplete", {"incomplete_details": {"reason": "max_output_tokens"}}, "max_output_tokens"),
        )

        async def handler(request: httpx.Request, status: str, extra: dict) -> httpx.Response:
            return httpx.Response(
                200, json={"id": "r1", "object": "response", "status": status, **extra}
            )

        for status, extra, reason in cases:
            with self.subTest(status=status):
                result = await invoke(
                    functools.partial(handler, status=status, extra=extra),
                    OpenAiResponsesAdapter(),
                    AdapterRequest(input={"input": "hi"}),
                )
                self.assertEqual(result.status, "failed")
                self.assertEqual(result.error.code, f"response.{status}")
                self.assertEqual(result.error.message, reason)
                self.assertEqual(result.error.detail, next(iter(extra.values())))
                self.assertEqual(result.output["status"], status)

    async def test_response_object_without_status_stays_succeeded(self):
        # ``status`` is optional in the Responses schema: an object that omits
        # it is not evidence of an unfinished response.
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"id": "r1", "object": "response", "output": []})

        result = await invoke(handler, OpenAiResponsesAdapter(), AdapterRequest(input={"input": "hi"}))
        self.assertEqual(result.status, "succeeded")

    async def test_protocol_mismatch_is_failed(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"nope": True})

        result = await invoke(handler, OpenAiResponsesAdapter(), AdapterRequest(input={"input": "hi"}))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.error.code, "protocol_mismatch")

    async def test_stream_yields_typed_lifecycle_events(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            body = (
                b'data: {"type":"response.created","response":{"id":"r1"}}\n\n'
                b'data: {"type":"response.output_text.delta","delta":"he"}\n\n'
                b'data: {"type":"response.completed","response":{"id":"r1",'
                b'"usage":{"input_tokens":1,"total_tokens":2}}}\n\n'
                b"data: [DONE]\n\n"
            )
            return httpx.Response(
                200,
                content=body,
                headers={"content-type": "text/event-stream", "x-adx-binding-id": "demo"},
            )

        transport, client = make_transport(handler)
        request = AdapterRequest(input={"input": "hi"})
        stream = OpenAiResponsesAdapter().stream(transport, request)
        events = [event async for event in stream]
        await client.aclose()
        self.assertEqual(
            [event.kind for event in events],
            ["response.response.created", "response.response.output_text.delta", "response.response.completed"],
        )
        self.assertEqual(events[2].data["response"]["usage"]["total_tokens"], 2)

    async def test_request_missing_input_fails_closed(self):
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        transport, client = make_transport(handler)
        with self.assertRaises(PlanValidationError):
            await OpenAiResponsesAdapter().invoke(transport, AdapterRequest(input={"other": 1}))
        await client.aclose()

    async def stream_responses(self, body: bytes) -> list[Event]:
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=body, headers={"content-type": "text/event-stream"})

        return await collect_stream(handler, OpenAiResponsesAdapter(), AdapterRequest(input={"input": "hi"}))

    async def test_stream_error_event_ends_the_stream_as_a_failure(self):
        events = await self.stream_responses(
            b'data: {"type":"response.created","response":{"id":"r1"}}\n\n'
            b'data: {"type":"error","code":"server_error","message":"boom"}\n\n'
            b'data: {"type":"response.output_text.delta","delta":"late"}\n\n'
        )
        self.assertEqual([event.kind for event in events], ["response.response.created", "notice"])
        self.assertEqual(events[-1].data["code"], "server_error")

    async def test_stream_ended_without_a_terminal_event_is_a_failure(self):
        cut = await self.stream_responses(b'data: {"type":"response.created","response":{"id":"r1"}}\n\n')
        self.assertEqual(cut[-1].name, "business_error")
        self.assertEqual(cut[-1].data["code"], "stream_truncated")
        # The terminal event completes the response when a server omits [DONE].
        whole = await self.stream_responses(b'data: {"type":"response.completed","response":{"id":"r1"}}\n\n')
        self.assertEqual([event.kind for event in whole], ["response.response.completed"])

    async def test_unparsable_stream_event_is_a_failure(self):
        events = await self.stream_responses(b"data: {not an event\n\n")
        self.assertEqual([(event.kind, event.name) for event in events], [("notice", "business_error")])
        self.assertEqual(events[0].data["code"], "protocol_mismatch")


class OpenEndStream(httpx.AsyncByteStream):
    """A streaming body whose end never arrives; it records its release."""

    def __init__(self, chunks):
        self._chunks = chunks
        self.closed = False

    async def __aiter__(self):
        for chunk in self._chunks:
            yield chunk
        await asyncio.Event().wait()  # the server keeps the stream open

    async def aclose(self):
        self.closed = True


class ResponseReleaseTests(unittest.IsolatedAsyncioTestCase):
    """Stopping before the end of a stream releases the response and its connection.

    httpx closes a response by itself only when the body is read to its end;
    these are the ways a caller stops earlier.
    """

    async def open_stream(self, adapter, request, body):
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, stream=body, headers={"content-type": "text/event-stream"})

        transport, client = make_transport(handler)
        self.addAsyncCleanup(client.aclose)
        return adapter.stream(transport, request)

    async def test_chat_stream_releases_the_response_at_done(self):
        body = OpenEndStream([b'data: {"id":"c1","choices":[]}\n\n', b"data: [DONE]\n\n"])
        stream = await self.open_stream(OpenAiChatAdapter(), AdapterRequest(input={"messages": []}), body)
        events = [event async for event in stream]
        self.assertEqual([event.kind for event in events], ["chunk"])
        self.assertTrue(body.closed)

    async def test_exceeding_the_byte_budget_releases_the_response(self):
        from adx_run.errors import ResponseLimitExceededError

        body = OpenEndStream([b"data: " + b"x" * 64 + b"\n\n"])
        stream = await self.open_stream(HttpSseAdapter(body_budget=32), AdapterRequest(input=None), body)
        with self.assertRaises(ResponseLimitExceededError):
            async for _event in stream:
                pass
        self.assertTrue(body.closed)

    async def test_closing_the_consumer_stream_releases_the_response(self):
        body = OpenEndStream([b"data: first\n\n", b"data: second\n\n"])
        stream = await self.open_stream(HttpSseAdapter(), AdapterRequest(input=None), body)
        self.assertEqual((await stream.__anext__()).data, "first")
        await stream.aclose()
        self.assertTrue(body.closed)


class DrainEventsTests(unittest.IsolatedAsyncioTestCase):
    """``drain_events`` collects any async iterator; only a closable one is closed."""

    class Countdown:
        """A bare ``AsyncIterator``: ``__aiter__`` / ``__anext__`` only, no ``aclose``."""

        def __init__(self, count):
            self.left = count

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self.left == 0:
                raise StopAsyncIteration
            self.left -= 1
            return Event(kind="delta")

    class ClosableCountdown(Countdown):
        def __init__(self, count):
            super().__init__(count)
            self.closed = False

        async def aclose(self):
            self.closed = True

    async def test_source_without_aclose_is_drained(self):
        events = await drain_events(self.Countdown(3), limit=5)
        self.assertEqual([event.kind for event in events], ["delta"] * 3)

    async def test_source_without_aclose_over_budget_fails_closed(self):
        from adx_run.errors import ResponseLimitExceededError

        with self.assertRaises(ResponseLimitExceededError):
            await drain_events(self.Countdown(3), limit=2)

    async def test_source_with_aclose_is_closed_on_every_exit(self):
        from adx_run.errors import ResponseLimitExceededError

        finished = self.ClosableCountdown(1)
        await drain_events(finished, limit=5)
        self.assertTrue(finished.closed)
        over_budget = self.ClosableCountdown(3)
        with self.assertRaises(ResponseLimitExceededError):
            await drain_events(over_budget, limit=2)
        self.assertTrue(over_budget.closed)


class RegistryTests(unittest.TestCase):
    def test_default_registry_contains_builtin_adapters(self):
        registry = default_registry()
        self.assertEqual(registry.names(), ("acp", "http_sse", "openai_chat", "openai_responses"))

    def test_aliases_resolve(self):
        registry = default_registry()
        self.assertEqual(registry.create("http").name, "http_sse")
        self.assertEqual(registry.create("openai").name, "openai_chat")
        self.assertEqual(registry.create("responses").name, "openai_responses")

    def test_unknown_adapter_fails_closed(self):
        registry = default_registry()
        with self.assertRaises(UnsupportedCapabilityError):
            registry.create("nonexistent")


class CapabilityContractTests(unittest.IsolatedAsyncioTestCase):
    async def test_adapters_declare_streaming_and_http_transport(self):
        for adapter in (HttpSseAdapter(), OpenAiChatAdapter(), OpenAiResponsesAdapter()):
            with self.subTest(adapter=adapter.name):
                self.assertIsInstance(adapter.capabilities, AdapterCapabilities)
                self.assertTrue(adapter.capabilities.streaming)
                self.assertEqual(adapter.capabilities.transports, ("http",))
                self.assertFalse(adapter.capabilities.cancel)
                self.assertFalse(adapter.capabilities.artifacts)

    async def test_base_stream_fails_closed_when_not_overridden(self):
        from adx_run.adapters import HarnessAdapter

        class NoStreamAdapter(HarnessAdapter):
            name = "no_stream"
            capabilities = AdapterCapabilities(streaming=False, transports=("http",))

            async def invoke(self, transport, request):
                raise AssertionError("invoke should not be called")

        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        transport, client = make_transport(handler)
        adapter = NoStreamAdapter()
        with self.assertRaises(UnsupportedCapabilityError):
            async for _event in adapter.stream(transport, AdapterRequest(input=None)):
                pass
        with self.assertRaises(UnsupportedCapabilityError):
            await adapter.cancel(transport)
        await client.aclose()


if __name__ == "__main__":
    unittest.main()
