"""Command-line entry point for remote ADX administration."""

# CLI tables, JSON output and errors intentionally use stdout/stderr.
# ruff: noqa: T201

import argparse
import json
import os
import sys
import unicodedata
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path
from typing import TextIO

from .client import AdminClient, ClientOptions
from .credentials import read_token, write_secret
from .errors import AdminError


def build_parser(environ: Mapping[str, str] | None = None) -> argparse.ArgumentParser:
    values = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(
        prog="adxadmin", description="Administer a remote ADX cluster"
    )
    parser.add_argument(
        "--version", action="version", version=f"adxadmin {_package_version()}"
    )
    parser.add_argument(
        "--endpoint",
        default=values.get("ADX_ENDPOINT"),
        required="ADX_ENDPOINT" not in values,
        help="public ADX origin (env: ADX_ENDPOINT)",
    )
    parser.add_argument(
        "--ca",
        dest="ca_file",
        default=values.get("ADX_CA_FILE"),
        help="additional PEM CA file (env: ADX_CA_FILE)",
    )
    parser.add_argument(
        "--token-file",
        type=Path,
        default=values.get("ADX_ADMIN_TOKEN_FILE"),
        help="administrator API Key file (env: ADX_ADMIN_TOKEN_FILE)",
    )
    parser.add_argument(
        "--verify-tls",
        action="store_true",
        help="verify the HTTPS certificate using system CAs; --ca also enables verification",
    )
    parser.add_argument(
        "--output",
        choices=("table", "json"),
        default=values.get("ADX_ADMIN_OUTPUT", "table"),
    )
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=float(values.get("ADX_ADMIN_TIMEOUT_SECONDS", "30")),
    )
    parser.add_argument("--allow-loopback-http", action="store_true")
    parser.add_argument(
        "--allow-http-credentials",
        action="store_true",
        help="allow administrator credentials over HTTP on a deployment-controlled network",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    key = commands.add_parser("key", help="manage tenant API Keys")
    key_commands = key.add_subparsers(dest="key_command", required=True)

    create = key_commands.add_parser("create", help="create a tenant API Key")
    create.add_argument("--tenant", required=True)
    expiry = create.add_mutually_exclusive_group()
    expiry.add_argument("--expires-at", type=int, default=0)
    expiry.add_argument("--no-expiry", action="store_true")
    create.add_argument("--output-file", type=Path)

    listing = key_commands.add_parser("list", help="list tenant Key metadata")
    listing.add_argument("--tenant")
    listing.add_argument("--page-size", type=int, default=100)
    listing.add_argument("--page-token")

    revoke = key_commands.add_parser("revoke", help="revoke a tenant Key")
    revoke.add_argument("key_id")
    return parser


def run(
    arguments: Sequence[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    stdout: TextIO = sys.stdout,
) -> int:
    parser = build_parser(environ)
    options = parser.parse_args(arguments)
    token = read_token(Path(options.token_file)) if options.token_file else ""
    client_options = ClientOptions(
        endpoint=options.endpoint,
        token=token,
        timeout_seconds=options.timeout_seconds,
        ca_file=options.ca_file,
        allow_loopback_http=options.allow_loopback_http,
        allow_http_credentials=options.allow_http_credentials,
        verify_tls=options.verify_tls,
    )
    with AdminClient(client_options) as client:
        if options.key_command == "create":
            created = client.create_key(options.tenant, options.expires_at)
            if options.output_file:
                write_secret(options.output_file, created["apiKey"])
                created = {
                    "key": created["key"],
                    "outputFile": str(options.output_file),
                }
            _print_created(created, options.output, stdout)
        elif options.key_command == "list":
            page = client.list_keys(
                tenant=options.tenant,
                page_size=options.page_size,
                page_token=options.page_token,
            )
            _print_page(page, options.output, stdout)
        else:
            client.revoke_key(options.key_id)
            _print({"revoked": options.key_id}, options.output, stdout)
    return 0


def main() -> None:
    try:
        raise SystemExit(run())
    except AdminError as error:
        print(f"adxadmin: {error}", file=sys.stderr)
        raise SystemExit(1) from error
    except OSError as error:
        print(f"adxadmin: {error}", file=sys.stderr)
        raise SystemExit(1) from error


def _print_created(value: dict, output: str, stream: TextIO) -> None:
    if output == "json":
        _print(value, output, stream)
        return
    _print_key_table([value["key"]], stream)
    if "apiKey" in value:
        print(f"API_KEY\t{value['apiKey']}", file=stream)
    elif "outputFile" in value:
        print(f"OUTPUT_FILE\t{value['outputFile']}", file=stream)


def _print_page(value: dict, output: str, stream: TextIO) -> None:
    if output == "json":
        _print(value, output, stream)
        return
    _print_key_table(value["items"], stream)
    if value["nextPageToken"]:
        print(f"NEXT_PAGE_TOKEN\t{value['nextPageToken']}", file=stream)


def _display_width(value: str) -> int:
    return sum(
        0
        if unicodedata.combining(char)
        else 2
        if unicodedata.east_asian_width(char) in ("W", "F")
        else 1
        for char in value
    )


def _print_key_table(keys: Sequence[dict], stream: TextIO) -> None:
    rows = [["ID", "TENANT", "EXPIRES_AT"]]
    rows.extend(
        [key["id"], key["tenantId"], _expiry(key["expiresAtUnixSeconds"])]
        for key in keys
    )
    widths = [max(_display_width(row[column]) for row in rows) for column in range(3)]
    for row in rows:
        cells = [
            row[index] + " " * (widths[index] - _display_width(row[index]))
            for index in range(2)
        ]
        print("  ".join([*cells, row[2]]), file=stream)


def _print(value: dict, output: str, stream: TextIO) -> None:
    if output == "json":
        print(json.dumps(value, separators=(",", ":")), file=stream)
    else:
        for key, item in value.items():
            print(f"{key.upper()}\t{item}", file=stream)


def _expiry(value: int) -> str:
    if value == 0:
        return "never"
    try:
        return (
            datetime.fromtimestamp(value, timezone.utc)
            .astimezone()
            .isoformat(sep=" ", timespec="seconds")
        )
    except (OverflowError, OSError, ValueError):
        return f"{value} (outside date range)"


def _package_version() -> str:
    try:
        return metadata.version("adxadmin")
    except metadata.PackageNotFoundError:
        return "source"


if __name__ == "__main__":
    main()
