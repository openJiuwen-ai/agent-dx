"""Encoding boundary tests: URN segments, binding ids, parameters, business paths."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

from adx_run.encoding import (  # noqa: E402
    build_target_urn,
    decode_binding_id,
    encode_binding_id,
    encode_parameters,
    encode_segment,
    parse_parameters,
    validate_business_path,
)
from adx_run.errors import PlanValidationError  # noqa: E402

# Fixed vectors derived from the Rust encoders (crates/core/src/target.rs).
# form_urlencoded::byte_serialize keeps exactly A-Za-z0-9*-._; spaces become
# '+' there and are then replaced with %20, so '~' escapes and '+' escapes.
SEGMENT_VECTORS = [
    ("", ""),
    ("assistant", "assistant"),
    ("foo_bar-baz.qux", "foo_bar-baz.qux"),
    ("*", "*"),
    ("hello world", "hello%20world"),
    ("a+b", "a%2Bb"),
    ("100%", "100%25"),
    ("a,b c", "a%2Cb%20c"),
    ("~", "%7E"),
    ("助手", "%E5%8A%A9%E6%89%8B"),
    ("a/b", "a%2Fb"),
    ("a:b", "a%3Ab"),
]

BINDING_ID_ROUNDTRIPS = [
    "demo",
    "w-user",
    "a+b",
    "100%",
    "助手",
    "team/namespace",
    "x" * 512,
]


class SegmentEncodingTests(unittest.TestCase):
    def test_fixed_vectors(self):
        for value, expected in SEGMENT_VECTORS:
            with self.subTest(value=value):
                self.assertEqual(encode_segment(value), expected)

    def test_output_is_ascii(self):
        self.assertTrue(encode_segment("助手\n混合").isascii())


class BindingIdTests(unittest.TestCase):
    def test_roundtrip(self):
        for binding_id in BINDING_ID_ROUNDTRIPS:
            with self.subTest(binding_id=binding_id[:32]):
                encoded = encode_binding_id(binding_id)
                self.assertTrue(encoded.isascii())
                self.assertEqual(decode_binding_id(encoded), binding_id)

    def test_invalid_identifier_is_rejected_before_encoding(self):
        for binding_id in ("", "   ", "a\bb", "x" * 513, "助" * 171):
            with self.subTest(binding_id=binding_id[:16]):
                self.assertRaises(PlanValidationError, encode_binding_id, binding_id)

    def test_decode_rejects_non_ascii_input(self):
        self.assertRaises(PlanValidationError, decode_binding_id, "助手")

    def test_decode_rejects_oversized_input(self):
        self.assertRaises(PlanValidationError, decode_binding_id, "a" * 1537)

    def test_decode_input_length_boundary(self):
        # 1536 input characters that decode to a valid 512-byte identifier.
        self.assertEqual(decode_binding_id("%41" * 512), "A" * 512)

    def test_decode_rejects_bare_whitespace_and_commas(self):
        for value in ("a b", "a\tb", "a,b"):
            with self.subTest(value=value):
                self.assertRaises(PlanValidationError, decode_binding_id, value)

    def test_decode_rejects_malformed_escapes(self):
        for value in ("abc%", "a%z", "a%zz", "a%2"):
            with self.subTest(value=value):
                self.assertRaises(PlanValidationError, decode_binding_id, value)

    def test_decode_rejects_invalid_decoded_identifiers(self):
        for value in ("", "%01", "x" * 513, "%E5%8A%A9" * 171):
            with self.subTest(value=value[:16]):
                self.assertRaises(PlanValidationError, decode_binding_id, value)


class TargetUrnTests(unittest.TestCase):
    def test_simple_reference(self):
        self.assertEqual(build_target_urn("assistant", "1"), "urn:adx:template:assistant:1")

    def test_segments_are_encoded(self):
        self.assertEqual(build_target_urn("助手", "prod"), "urn:adx:template:%E5%8A%A9%E6%89%8B:prod")
        self.assertEqual(build_target_urn("a b", "v+1"), "urn:adx:template:a%20b:v%2B1")


class ParameterHeaderTests(unittest.TestCase):
    def test_fixed_form_vectors(self):
        self.assertEqual(encode_parameters({}), "")
        self.assertEqual(encode_parameters({"workspace": "w-user"}), "workspace=w-user")
        self.assertEqual(encode_parameters({"a": "b c"}), "a=b+c")
        self.assertEqual(encode_parameters({"a": "b+c"}), "a=b%2Bc")
        self.assertEqual(encode_parameters({"a": "100%"}), "a=100%25")
        self.assertEqual(encode_parameters({"b": "2", "a": "1"}), "b=2&a=1")

    def test_parameter_limits(self):
        sixty_four = {f"p_{index:02d}": "v" for index in range(64)}
        self.assertEqual(len(parse_parameters(encode_parameters(sixty_four))), 64)
        with self.assertRaises(PlanValidationError):
            encode_parameters({f"p_{index:03d}": "v" for index in range(65)})
        with self.assertRaises(PlanValidationError):
            encode_parameters({"k": "x" * 8193})
        with self.assertRaises(PlanValidationError):
            encode_parameters({"k" * 65: "v"})
        with self.assertRaises(PlanValidationError):
            encode_parameters({"k": "v\0"})

    def test_parse_roundtrip(self):
        parameters = {"workspace": "w-user", "url": "https://model.example/v1", "note": "a+b c"}
        self.assertEqual(parse_parameters(encode_parameters(parameters)), parameters)

    def test_parse_rejects_malformed_input(self):
        for header in ("novalue", "a=1&a=2", "a=%zz", "a=%"):
            with self.subTest(header=header):
                self.assertRaises(PlanValidationError, parse_parameters, header)

    def test_parse_rejects_oversized_input(self):
        oversized = "&".join(f"p{index:02d}={'x' * 1100}" for index in range(65))
        self.assertGreater(len(oversized.encode("utf-8")), 65536)
        self.assertRaises(PlanValidationError, parse_parameters, oversized)


class BusinessPathTests(unittest.TestCase):
    def test_valid_paths(self):
        for path in ("/", "/chat", "/a/b/c", "/chat?q=1&x=2", "/a?x=target", "/a?x=port"):
            with self.subTest(path=path):
                validate_business_path(path)

    def test_invalid_paths(self):
        for path in (
            "",
            "chat",
            "//a",
            "/a#b",
            "/a\\b",
            "/a\nb",
            "/a/./b",
            "/a/../b",
            "/%2e%2e/b",
            "/%2E/b",
            "/a?target=x",
            "/a?port=1",
        ):
            with self.subTest(path=path):
                self.assertRaises(PlanValidationError, validate_business_path, path)


if __name__ == "__main__":
    unittest.main()
