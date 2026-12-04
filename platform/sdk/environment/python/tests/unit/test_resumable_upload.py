"""Exercise resumable transfers through the public upload entry point."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

from adx_environment._transport import EnvironmentClient, EnvironmentError as SDKEnvironmentError, EnvironmentHTTPError
from adx_environment.filesystem import Filesystem
from adx_environment.types import ConnectionConfig


class ResumableUploadTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.source = Path(directory.name) / "file"
        self.source.write_bytes(b"abcDEF12")

    def upload(self, handler):
        config = ConnectionConfig(server_address="localhost:8889", token="test", use_tls=False)
        settings = {"ADX_RESUME_MIN_SIZE": "1", "ADX_RESUME_CHUNK_SIZE": "3"}
        with httpx.Client(transport=httpx.MockTransport(handler)) as http, patch.dict(os.environ, settings):
            with patch("adx_environment._transport.acquire_shared_http_client", return_value=http):
                client = EnvironmentClient(connection=config)
            Filesystem(client, "env").copy_from_local(str(self.source), "/remote")

    def test_reads_from_confirmed_offset_after_partial_write(self):
        uploaded = bytearray()
        offsets = []
        commits = []

        def handler(request):
            if request.url.path.endswith("/status"):
                return httpx.Response(200, json={"offset": len(uploaded)})
            if request.url.path.endswith("/commit"):
                commits.append(bytes(uploaded))
                return httpx.Response(200, json={"committed": True})
            offset = int(request.url.params["offset"])
            self.assertEqual(offset, len(uploaded))
            offsets.append(offset)
            if len(offsets) == 1:
                uploaded.extend(request.content[:2])
                raise httpx.ReadError("incomplete response", request=request)
            uploaded.extend(request.content)
            return httpx.Response(200, json={"offset": len(uploaded)})

        self.upload(handler)
        self.assertEqual(commits, [self.source.read_bytes()])
        self.assertEqual(offsets, [0, 2, 5])

    def test_quota_stops_upload_and_preserves_context(self):
        for failed_phase in ("status", "upload", "commit"):
            with self.subTest(phase=failed_phase):
                self.check_quota(failed_phase)

    def check_quota(self, failed_phase):
        calls = []

        def handler(request):
            phase = request.url.path.rsplit("/", 1)[-1]
            calls.append((phase, request.headers["x-adx-request-id"]))
            if phase == failed_phase:
                return httpx.Response(507, json={
                    "error": "quota", "error_code": "FILESYSTEM_QUOTA_EXCEEDED",
                    "filesystem": {"errno": 122}, "retry": "never", "outcome": "terminal",
                })
            offset = int(request.url.params.get("offset", 0)) + len(request.content)
            return httpx.Response(200, json={"offset": offset})

        with self.assertRaises(EnvironmentHTTPError) as caught:
            self.upload(handler)
        error = caught.exception
        self.assertEqual(calls[-1][0], failed_phase)
        self.assertEqual(sum(phase == failed_phase for phase, _ in calls), 1)
        self.assertEqual((error.code, error.status_code), ("FILESYSTEM_QUOTA_EXCEEDED", 507))
        self.assertEqual((error.filesystem, error.retry, error.outcome), ({"errno": 122}, "never", "terminal"))
        self.assertEqual((error.environment_id, error.request_id), ("env", calls[-1][1]))

    def test_malformed_offsets_cannot_advance_or_commit(self):
        cases = (
            ("initial", ["status"]),
            ("recovery", ["status", "upload", "status"]),
            ("ack", ["status", "upload"]),
        )
        # Offset 4 fits the eight-byte file, but the first upload sent only three bytes.
        invalid_payloads = (
            {}, [], {"offset": False}, {"offset": 1.9}, {"offset": "1"},
            {"offset": -1}, {"offset": 4}, {"offset": 9},
        )
        for phase, expected_calls in cases:
            for payload in invalid_payloads:
                with self.subTest(phase=phase, payload=payload):
                    self.check_offset(phase, payload, expected_calls)

    def check_offset(self, failed_phase, payload, expected_calls):
        calls = []

        def handler(request):
            phase = request.url.path.rsplit("/", 1)[-1]
            calls.append(phase)
            if phase == "status" and len(calls) == 1 and failed_phase != "initial":
                return httpx.Response(200, json={"offset": 0})
            if phase == "upload" and len(calls) == 2 and failed_phase == "recovery":
                raise httpx.ReadError("lost acknowledgement", request=request)
            return httpx.Response(200, json=payload)

        with self.assertRaises(SDKEnvironmentError) as caught:
            self.upload(handler)
        self.assertEqual(calls, expected_calls)
        self.assertEqual(caught.exception.code, "INVALID_UPLOAD_RESPONSE")
        self.assertEqual(caught.exception.environment_id, "env")
