"""Unit tests for the inference-wait detector (M1, design §5.2(a)/D4)."""

import unittest

from adx_environment.inference_wait import (
    AnthropicDetector,
    DefaultInferenceDetector,
    TunnelRequestInfo,
    parse_stream_flag,
)


def info(method, path, body, headers=()):
    return TunnelRequestInfo.from_request(method, path, headers, body)


class ParseStreamFlagTests(unittest.TestCase):
    def test_none_body_yields_none_stream(self):
        self.assertIsNone(parse_stream_flag(None))

    def test_absent_field_defaults_non_streaming(self):
        self.assertIs(parse_stream_flag(b'{"model":"m"}'), False)

    def test_true_and_false(self):
        self.assertIs(parse_stream_flag(b'{"stream":true}'), True)
        self.assertIs(parse_stream_flag(b'{"stream":false}'), False)

    def test_invalid_json_and_non_object_yield_none(self):
        self.assertIsNone(parse_stream_flag(b"not json"))
        self.assertIsNone(parse_stream_flag(b'"string"'))
        self.assertIsNone(parse_stream_flag(b"null"))

    def test_non_boolean_stream_field_yields_none(self):
        self.assertIsNone(parse_stream_flag(b'{"stream":"yes"}'))

    def test_from_request_with_none_body_sets_none_stream(self):
        record = TunnelRequestInfo.from_request("POST", "/x", [], None)
        self.assertIsNone(record.stream)
        self.assertIsNone(record.body)


class DetectorTests(unittest.TestCase):
    def setUp(self):
        self.detector = DefaultInferenceDetector()

    def test_openai_paths(self):
        for path in (
            "/v1/chat/completions",
            "/v1/completions",
            "/v1/responses",
            "/v1/embeddings",
        ):
            self.assertTrue(
                self.detector.is_inference_request(
                    info("POST", path, b'{"stream": true}')
                ),
                path,
            )

    def test_anthropic_paths(self):
        for path in (
            "/v1/messages",
            "/v1/messages/count_tokens",
            "/v1/embeddings",
        ):
            self.assertTrue(
                AnthropicDetector().is_inference_request(
                    info("POST", path, b'{"stream": true}')
                ),
                path,
            )

    def test_query_string_ignored(self):
        self.assertTrue(
            self.detector.is_inference_request(
                info("POST", "/v1/chat/completions?stream=1", b'{"stream": true}')
            )
        )

    def test_non_streaming_model_call_rejected(self):
        # v2 scope (design §1): only SSE (stream=true) requests are
        # inference calls; non-streaming ones count as ordinary traffic.
        self.assertFalse(
            self.detector.is_inference_request(
                info("POST", "/v1/chat/completions", b'{"stream": false}')
            )
        )
        self.assertFalse(
            self.detector.is_inference_request(
                info("POST", "/v1/chat/completions", b"{}")
            )
        )

    def test_get_rejected_even_on_inference_path(self):
        self.assertFalse(
            self.detector.is_inference_request(info("GET", "/v1/chat/completions", b""))
        )

    def test_unrelated_path_rejected(self):
        self.assertFalse(self.detector.is_inference_request(info("POST", "/api/tool", b"{}")))

    def test_incomplete_body_never_classified(self):
        record = TunnelRequestInfo.from_request(
            "POST", "/v1/chat/completions", [], None
        )
        self.assertFalse(self.detector.is_inference_request(record))

    def test_custom_detector_injection(self):
        class OnlyHealth:
            @staticmethod
            def is_inference_request(info_):
                return info_.path == "/health"

        detector = DefaultInferenceDetector(detectors=[OnlyHealth()])
        self.assertTrue(detector.is_inference_request(info("POST", "/health", b"{}")))
        self.assertFalse(
            detector.is_inference_request(info("POST", "/v1/chat/completions", b"{}"))
        )

    def test_streaming_flag_does_not_change_classification(self):
        self.assertTrue(
            self.detector.is_inference_request(
                info("POST", "/v1/chat/completions", b'{"stream":true}')
            )
        )


if __name__ == "__main__":
    unittest.main()
