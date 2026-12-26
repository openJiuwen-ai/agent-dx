"""Envelope parsing and error taxonomy tests."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

from adx_run.errors import (  # noqa: E402
    AdmissionQueueFullError,
    AdmissionWaitTimeoutError,
    AuthenticationError,
    ConflictError,
    CreationDeferredError,
    InvalidError,
    NotFoundError,
    NotReadyError,
    OutcomeUnknownError,
    RevisionConflictError,
    SchedulingCancelledError,
    ServerError,
    UnavailableError,
    UnsupportedError,
    classify_platform_error,
    error_from_response,
)


def envelope(kind, message=None, status=200):
    body = {"code": status, "message": "outer", "error": {"kind": kind, "message": message}}
    return json.dumps(body)


class EnvelopeMappingTests(unittest.TestCase):
    def test_every_server_kind_maps_to_its_typed_error(self):
        cases = [
            ("invalid", "bad name", 400, InvalidError),
            ("unsupported", "nope", 501, UnsupportedError),
            ("not_found", None, 404, NotFoundError),
            ("not_ready", "still creating", 503, NotReadyError),
            ("conflict", "key reused", 409, ConflictError),
            ("unavailable", "read failed", 503, UnavailableError),
            ("outcome_unknown", "write may have landed", 503, OutcomeUnknownError),
        ]
        for kind, message, status, expected in cases:
            with self.subTest(kind=kind):
                error = error_from_response(status, envelope(kind, message, status), trace_id="trace-1")
                self.assertIsInstance(error, expected)
                self.assertEqual(error.status, status)
                self.assertEqual(error.trace_id, "trace-1")
                self.assertIn(str(status), str(error))
                self.assertIn(error.kind, str(error))
                self.assertEqual(error.raw_body["error"]["kind"], kind)

    def test_not_found_has_no_detail_message(self):
        error = error_from_response(404, envelope("not_found", None, 404))
        self.assertIsInstance(error, NotFoundError)
        self.assertEqual(error.raw_body["error"]["message"], None)

    def test_creation_deferred_carries_retry_after(self):
        body = envelope("creation_deferred", {"retry_after_unix_ms": 1733640000000}, 503)
        error = error_from_response(503, body)
        self.assertIsInstance(error, CreationDeferredError)
        self.assertEqual(error.retry_after_unix_ms, 1733640000000)
        self.assertIn("1733640000000", str(error))

    def test_scheduling_cancelled_preserves_failure_object(self):
        failure = {"reason": "capacity", "node": "node-2"}
        error = error_from_response(503, envelope("scheduling_cancelled", failure, 503))
        self.assertIsInstance(error, SchedulingCancelledError)
        self.assertEqual(error.failure["reason"], "capacity")

    def test_unknown_kind_degrades_to_conservative_server_error(self):
        body = envelope("brand_new_kind", "surprise", 503)
        error = error_from_response(503, body, trace_id="t")
        self.assertEqual(type(error), ServerError)
        self.assertNotIsInstance(error, InvalidError)
        self.assertIn("brand_new_kind", str(error))
        self.assertEqual(error.raw_body["error"]["kind"], "brand_new_kind")

    def test_non_json_body_degrades_to_conservative_server_error(self):
        for body in (b"gateway html page", "", None, "plain text"):
            with self.subTest(body=body):
                error = error_from_response(502, body, trace_id="t")
                self.assertEqual(type(error), ServerError)

    def test_body_without_envelope_degrades_to_conservative_server_error(self):
        error = error_from_response(500, json.dumps({"unexpected": "shape"}))
        self.assertEqual(type(error), ServerError)

    def test_malformed_creation_deferred_degrades_instead_of_guessing(self):
        body = envelope("creation_deferred", {"wrong_field": 1}, 503)
        error = error_from_response(503, body)
        self.assertEqual(type(error), ServerError)
        self.assertIn("malformed creation_deferred", str(error))

    def test_authentication_error_is_status_driven(self):
        error = error_from_response(401, b"unauthorized")
        self.assertIsInstance(error, AuthenticationError)

    def test_bytes_and_string_bodies_are_equivalent(self):
        text = envelope("invalid", "x", 400)
        from_bytes = error_from_response(400, text.encode("utf-8"))
        from_text = error_from_response(400, text)
        self.assertEqual(type(from_bytes), type(from_text))
        self.assertEqual(str(from_bytes), str(from_text))


class ErrorBehaviorTests(unittest.TestCase):
    def test_outcome_unknown_embeds_binding_id_guidance(self):
        error = OutcomeUnknownError("", binding_id="demo", status=503)
        self.assertEqual(error.binding_id, "demo")
        self.assertIn("demo", str(error))
        self.assertIn("never create a new binding", str(error))

    def test_outcome_unknown_without_identity_still_warns(self):
        error = OutcomeUnknownError("write may have landed")
        self.assertIn("original identity", str(error))

    def test_revision_conflict_is_a_conflict_and_carries_revision(self):
        error = RevisionConflictError("alias changed", current_revision="42")
        self.assertIsInstance(error, ConflictError)
        self.assertEqual(error.current_revision, "42")

    def test_token_is_redacted_from_detail_and_raw_body(self):
        token = "secret-tenant-key-123"
        body = envelope("invalid", f"bad token {token} rejected", 400)
        error = error_from_response(400, body, token=token)
        self.assertNotIn(token, str(error))
        self.assertNotIn(token, json.dumps(error.raw_body))
        self.assertIn("[redacted]", str(error))

    def test_error_hierarchy_root(self):
        from adx_run.errors import AdxRunError

        for error in (
            InvalidError("x", status=400),
            OutcomeUnknownError("x"),
            RevisionConflictError("x"),
            CreationDeferredError("x"),
        ):
            self.assertIsInstance(error, AdxRunError)


class AdmissionErrorTests(unittest.TestCase):
    """Admission rejections arrive as HTTP 429 on both planes."""

    ADMISSION = (
        ("admission_queue_full", AdmissionQueueFullError),
        ("admission_wait_timeout", AdmissionWaitTimeoutError),
    )

    def test_management_plane_maps_both_kinds(self):
        for kind, expected in self.ADMISSION:
            with self.subTest(kind=kind):
                error = error_from_response(429, envelope(kind, "retry later", 429))
                self.assertIsInstance(error, expected)
                self.assertEqual(error.status, 429)

    def test_data_plane_classifies_both_kinds_as_platform_errors(self):
        for kind, expected in self.ADMISSION:
            with self.subTest(kind=kind):
                error = classify_platform_error(429, envelope(kind, "retry later", 429))
                self.assertIsInstance(error, expected)

    def test_business_429_is_not_an_admission_rejection(self):
        body = json.dumps({"error": {"message": "rate limited", "type": "rate_limit_exceeded"}})
        self.assertIsNone(classify_platform_error(429, body))


from adx_run.results import RunError  # noqa: E402


class OutcomeMappingTests(unittest.TestCase):
    def test_not_found_is_a_terminal_absence(self):
        # error-contract.md: NOT_FOUND is the authoritative absence —
        # terminal, never "rejected before it started".
        error = RunError.from_platform(NotFoundError("missing", status=404))
        self.assertEqual((error.retry, error.outcome), ("never", "terminal"))


if __name__ == "__main__":
    unittest.main()
