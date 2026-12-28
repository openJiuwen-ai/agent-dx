"""ConnectionConfig resolution and validation tests."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "src"))

from adx_run.config import ConnectionConfig  # noqa: E402
from adx_run.errors import ConfigError  # noqa: E402

VALID_ENDPOINT = "https://gateway.example:8443"


class EndpointValidationTests(unittest.TestCase):
    def test_valid_https_origin(self):
        config = ConnectionConfig(endpoint=VALID_ENDPOINT, token="x" * 40)
        self.assertEqual(config.endpoint, VALID_ENDPOINT)

    def test_plaintext_http_requires_explicit_opt_in(self):
        self.assertRaises(ConfigError, ConnectionConfig, endpoint="http://127.0.0.1:8080")
        ConnectionConfig(endpoint="http://127.0.0.1:8080", allow_http=True)

    def test_origin_must_be_bare(self):
        for endpoint in (
            "https://user:pass@gateway.example",
            "https://gateway.example/path",
            "https://gateway.example/?q=1",
            "https://gateway.example#frag",
            "ftp://gateway.example",
            "not a url",
            "https://",
        ):
            with self.subTest(endpoint=endpoint):
                self.assertRaises(ConfigError, ConnectionConfig, endpoint=endpoint)

    def test_token_and_timeout_rules(self):
        self.assertRaises(ConfigError, ConnectionConfig, endpoint=VALID_ENDPOINT, token="bad\ntoken")
        self.assertRaises(ConfigError, ConnectionConfig, endpoint=VALID_ENDPOINT, timeout_seconds=0)
        self.assertRaises(ConfigError, ConnectionConfig, endpoint=VALID_ENDPOINT, timeout_seconds=-1)

    def test_repr_redacts_the_token(self):
        config = ConnectionConfig(endpoint=VALID_ENDPOINT, token="super-secret-value")
        self.assertNotIn("super-secret-value", repr(config))
        self.assertIn("[redacted]", repr(config))
        empty = ConnectionConfig(endpoint=VALID_ENDPOINT)
        self.assertNotIn("[redacted]", repr(empty))


class FromEnvTests(unittest.TestCase):
    def test_defaults(self):
        config = ConnectionConfig.from_env(env={})
        self.assertEqual(config.endpoint, "https://localhost:8443")
        self.assertEqual(config.token, "")
        self.assertEqual(config.timeout_seconds, 60.0)
        self.assertFalse(config.allow_http)
        self.assertIsNone(config.ca)

    def test_environment_overrides_config_file(self):
        with tempfile.TemporaryDirectory() as directory:
            token_file = Path(directory) / "token"
            token_file.write_text("file-token\n", encoding="utf-8")
            config_file = Path(directory) / "config.json"
            config_file.write_text(
                json.dumps(
                    {
                        "endpoint": "https://file.example",
                        "token_file": str(token_file),
                        "timeout_seconds": 30,
                        "allow_http": False,
                    }
                ),
                encoding="utf-8",
            )
            config = ConnectionConfig.from_env(
                {
                    "ADX_SERVER_ADDRESS": VALID_ENDPOINT,
                    "ADX_TOKEN": "env-token",
                    "ADX_TIMEOUT_SECONDS": "15",
                    "ADX_ALLOW_HTTP": "true",
                    "ADX_CONFIG": str(config_file),
                }
            )
            self.assertEqual(config.endpoint, VALID_ENDPOINT)
            self.assertEqual(config.token, "env-token")
            self.assertEqual(config.timeout_seconds, 15.0)
            self.assertTrue(config.allow_http)

    def test_config_file_values_apply_when_env_is_missing(self):
        with tempfile.TemporaryDirectory() as directory:
            token_file = Path(directory) / "token"
            token_file.write_text("file-token", encoding="utf-8")
            config_file = Path(directory) / "config.json"
            config_file.write_text(
                json.dumps(
                    {
                        "endpoint": "https://file.example",
                        "token_file": str(token_file),
                        "timeout_seconds": 30,
                        "ca": str(Path(directory) / "ca.pem"),
                    }
                ),
                encoding="utf-8",
            )
            config = ConnectionConfig.from_env(env={}, config_file=config_file)
            self.assertEqual(config.endpoint, "https://file.example")
            self.assertEqual(config.token, "file-token")
            self.assertEqual(config.timeout_seconds, 30.0)
            self.assertEqual(config.ca, str(Path(directory) / "ca.pem"))

    def test_invalid_environment_values_fail_closed(self):
        for env in ({"ADX_TIMEOUT_SECONDS": "abc"}, {"ADX_ALLOW_HTTP": "yes"}, {"ADX_SERVER_ADDRESS": "http://x"}):
            with self.subTest(env=env):
                self.assertRaises(ConfigError, ConnectionConfig.from_env, env)

    def test_an_empty_environment_variable_is_an_explicit_empty_value(self):
        # The CLI keeps ``Some("")``: an emptied variable must not fall back to
        # the file, whose saved token would then follow a switched endpoint.
        with tempfile.TemporaryDirectory() as directory:
            token_file = Path(directory) / "token"
            token_file.write_text("stored-secret\n", encoding="utf-8")
            ca_file = Path(directory) / "ca.pem"
            ca_file.write_text("ca", encoding="utf-8")
            config_file = Path(directory) / "config.json"
            config_file.write_text(
                json.dumps(
                    {
                        "endpoint": "https://trusted.example",
                        "token_file": str(token_file),
                        "ca": str(ca_file),
                    }
                ),
                encoding="utf-8",
            )
            for env in (
                {"ADX_TOKEN": "", "ADX_SERVER_ADDRESS": "https://other.example"},
                {"ADX_TOKEN": ""},
            ):
                with self.subTest(env=sorted(env)):
                    config = ConnectionConfig.from_env(env, config_file=config_file)
                    self.assertEqual(config.token, "")
            # An emptied CA is an explicit clear, not the file's trust anchor.
            with self.assertRaises(ConfigError):
                ConnectionConfig.from_env({"ADX_CA_CERT": ""}, config_file=config_file)
            # An emptied endpoint never silently falls back to the file's.
            with self.assertRaises(ConfigError):
                ConnectionConfig.from_env({"ADX_SERVER_ADDRESS": ""}, config_file=config_file)

    def test_config_file_rejects_unknown_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            config_file = Path(directory) / "config.json"
            config_file.write_text(json.dumps({"endpoint": "https://x", "ssh_user": "y"}), encoding="utf-8")
            with self.assertRaises(ConfigError):
                ConnectionConfig.from_env(env={}, config_file=config_file)

    def test_cli_config_file_with_ssh_fields_is_accepted(self):
        # The CLI's ``ssh`` fields are not used here, but a file written for
        # the CLI stays valid for the SDK.
        with tempfile.TemporaryDirectory() as directory:
            config_file = Path(directory) / "config.json"
            config_file.write_text(
                json.dumps({"endpoint": "https://x", "ssh_address": "gateway:22", "ssh_identity": "key"}),
                encoding="utf-8",
            )
            config = ConnectionConfig.from_env(env={}, config_file=config_file)
        self.assertEqual(config.endpoint, "https://x")

    def test_explicit_config_file_beats_environment_pointer(self):
        with tempfile.TemporaryDirectory() as directory:
            pointed = Path(directory) / "pointed.json"
            pointed.write_text(json.dumps({"endpoint": "https://pointed.example"}), encoding="utf-8")
            explicit = Path(directory) / "explicit.json"
            explicit.write_text(json.dumps({"endpoint": "https://explicit.example"}), encoding="utf-8")
            config = ConnectionConfig.from_env(
                {"ADX_CONFIG": str(pointed)}, config_file=explicit
            )
            self.assertEqual(config.endpoint, "https://explicit.example")


    def test_timeout_must_be_finite_and_numeric(self):
        # NaN and infinities parse as floats but are no deadline; a file
        # value follows the CLI's u64, not a string or a bool.
        for env in (
            {"ADX_TIMEOUT_SECONDS": "nan"},
            {"ADX_TIMEOUT_SECONDS": "inf"},
            {"ADX_TIMEOUT_SECONDS": "1e309"},
        ):
            with self.subTest(env=env):
                self.assertRaises(ConfigError, ConnectionConfig.from_env, env)
        self.assertRaises(
            ConfigError, ConnectionConfig, endpoint=VALID_ENDPOINT, timeout_seconds=float("nan")
        )
        self.assertRaises(
            ConfigError, ConnectionConfig, endpoint=VALID_ENDPOINT, timeout_seconds=float("inf")
        )
        self.assertRaises(
            ConfigError, ConnectionConfig, endpoint=VALID_ENDPOINT, timeout_seconds=True
        )
        with tempfile.TemporaryDirectory() as directory:
            config_file = Path(directory) / "config.json"
            for value in ("15", 1.5, True):
                with self.subTest(file_value=value):
                    config_file.write_text(
                        json.dumps({"endpoint": VALID_ENDPOINT, "timeout_seconds": value}),
                        encoding="utf-8",
                    )
                    with self.assertRaises(ConfigError):
                        ConnectionConfig.from_env(env={}, config_file=config_file)


if __name__ == "__main__":
    unittest.main()
