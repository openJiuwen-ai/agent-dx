"""Command-line client for the Environment API and direct runtime operations."""

import argparse
import logging
import os
import re
import sys
from contextlib import closing, contextmanager
from dataclasses import replace
from urllib.parse import urlsplit, urlunsplit

import httpx

from ._cli_resources import resource_report
from ._cli_terminal import interactive
from ._transport import EnvironmentClient, _certificate_rejected, validate_environment_id
from .types import ConnectionConfig


def _flag(name, default):
    raw = os.getenv(name, "").strip().lower() if name in os.environ else None
    if raw is None:
        return default
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"{name} must be a boolean")


def _connection(args):
    raw = os.environ.get("ADX_SERVER_ADDRESS", "")
    if raw and not raw.isprintable():
        raise ValueError("invalid ADX_SERVER_ADDRESS")
    raw = raw.strip()
    if not raw:
        raise RuntimeError("ADX_SERVER_ADDRESS is not set")
    address = urlsplit(raw if "://" in raw else urlunsplit(("", raw, "", "", "")))
    if address.scheme not in ("", "https", "http") or not address.hostname or address.username is not None:
        raise ValueError("invalid ADX_SERVER_ADDRESS")
    if address.query or address.fragment or address.path not in ("", "/"):
        raise ValueError("ADX_SERVER_ADDRESS must not contain a path, query or fragment")
    try:
        port = address.port
    except ValueError as error:
        raise ValueError("invalid ADX_SERVER_ADDRESS port") from error
    if port == 0 or re.search(r"[\\\s%$]", raw) or address.netloc.endswith(":"):
        raise ValueError("invalid ADX_SERVER_ADDRESS")
    tls = _flag("ADX_TLS", address.scheme != "http")
    if address.scheme and tls != (address.scheme == "https"):
        raise ValueError("ADX_TLS conflicts with ADX_SERVER_ADDRESS")
    verify = args.verify_tls if args.verify_tls is not None else _flag("ADX_VERIFY_TLS", False)
    if args.ca_file is not None:
        if args.verify_tls is False:
            raise ValueError("--ca-file cannot be combined with --no-verify-tls")
        if not os.path.isfile(args.ca_file):
            raise ValueError("--ca-file must name a certificate file")
        verify = True
    try:
        config = ConnectionConfig.from_env(server_address=address.netloc, verify_tls=verify)
    except ValueError as error:
        raise ValueError(_error(error)) from error
    # /direct and the CLI PTY share the authenticated API entrypoint.
    return replace(config, use_tls=tls, gateway_address=None)


@contextmanager
def _cli_context(ca_file):
    # One invocation owns its CA override. Both HTTPX and the PTY SSL context read it.
    previous = os.environ.get("SSL_CERT_FILE")
    if ca_file:
        os.environ["SSL_CERT_FILE"] = ca_file
    # Transient SDK diagnostics can contain raw server messages. The CLI
    # emits one redacted error per failed operation on stderr.
    logger = logging.getLogger("adx_environment._transport")
    disabled = logger.disabled
    logger.disabled = True
    try:
        yield
    finally:
        logger.disabled = disabled
        if ca_file:
            if previous is None:
                os.environ.pop("SSL_CERT_FILE", None)
            else:
                os.environ["SSL_CERT_FILE"] = previous


def _parser():
    parser = argparse.ArgumentParser(prog="adx-environment", description="Agent DX environment CLI")
    parser.add_argument("--verify-tls", action=argparse.BooleanOptionalAction,
                        help="verify HTTPS/WSS certificates (ADX_VERIFY_TLS)")
    parser.add_argument("--ca-file", help="trusted CA bundle, enables certificate verification")
    sub = parser.add_subparsers(dest="cmd")
    resources = sub.add_parser("resources", help="show available nodes and allocated resources")
    resources.add_argument("--debug", action="store_true", help="also show the raw resource response")
    listing = sub.add_parser("list", help="list running environments")
    listing.add_argument("-q", "--quiet", action="store_true", help="print only environment IDs")
    create = sub.add_parser("create", help="create an environment")
    create.add_argument("--image")
    create.add_argument("--cpu", type=int, default=1000)
    create.add_argument("--memory", type=int, default=4096)
    delete = sub.add_parser("delete", help="delete one or more environments")
    delete.add_argument("ids", metavar="ID", nargs="+")
    execute = sub.add_parser("exec", help="execute a command or open a PTY",
                             usage='%(prog)s ID "COMMAND" [--timeout SECONDS] | %(prog)s -it ID [--] [ARGV ...]')
    execute.add_argument("-it", dest="interactive", action="store_true",
                         help="attach a terminal, default /bin/bash (Ctrl+] disconnects)")
    execute.add_argument("environment_id", metavar="ID")
    execute.add_argument("command", nargs="*", help="one command string or PTY argv after --")
    execute.add_argument("--timeout", type=int, help="ordinary command timeout in seconds (1-86400, default 60)")
    files = sub.add_parser("ls", help="list a directory inside an environment")
    files.add_argument("environment_id", metavar="ID")
    files.add_argument("path")
    return parser


def _validate_id(value):
    validate_environment_id(value)
    if value.startswith("-"):
        raise ValueError("invalid environment ID")
    return value


def _running(client):
    token = None
    seen = set()
    rows = []
    while True:
        page = client.list_environments(page_token=token, page_size=1000)
        for item in page["items"]:
            if not isinstance(item, dict):
                raise ValueError("invalid instance list response")
            if item.get("status") == "running":
                tenant = item.get("tenant_id") or "-"
                if not isinstance(tenant, str) or not tenant.isprintable():
                    raise ValueError("invalid tenant in instance list")
                rows.append((_validate_id(item.get("id")), tenant))
        token = page.get("nextPageToken")
        if token is None:
            return rows
        if not isinstance(token, str) or token in seen:
            raise ValueError("invalid or repeated instance page token")
        if not token:
            return rows
        seen.add(token)


def _list(client, quiet):
    # Finish every page before writing any IDs to a downstream delete command.
    rows = _running(client)
    if quiet:
        sys.stdout.writelines(f"{env_id}\n" for env_id, _ in rows)
    elif not rows:
        sys.stdout.write("No running instances found.\n")
    else:
        width = max(2, max(len(row[0]) for row in rows))
        tenant_width = max(6, max(len(row[1]) for row in rows))
        sys.stdout.write(f"{'ID':<{width}}  {'TENANT':<{tenant_width}}  STATUS\n")
        sys.stdout.write(f"{'-' * width}  {'-' * tenant_width}  ------\n")
        for env_id, tenant in rows:
            sys.stdout.write(f"{env_id:<{width}}  {tenant:<{tenant_width}}  running\n")


def _single_line(text):
    return "".join(char if char.isprintable() else repr(char)[1:-1] for char in text)


def _error(error):
    secret = os.environ.get("ADX_TOKEN", "").strip()
    message = str(error)
    if secret and secret in message:
        # Never let short credentials bypass redaction. Avoid corrupting a
        # known diagnostic by replacing every occurrence in ordinary words.
        if isinstance(error, BaseException) and _certificate_rejected(error):
            message = "TLS certificate verify failed"
        elif len(secret) < 8:
            message = "request failed (details redacted)"
        else:
            message = message.replace(secret, "[redacted]")
        request_id = getattr(error, "request_id", None)
        if request_id and secret not in request_id:
            message += f" (requestId={request_id})"
    if getattr(error, "outcome", None) == "unknown":
        message += " (outcome=unknown)"
    return _single_line(message)


def _delete(client, ids):
    result = 0
    for env_id in ids:
        try:
            client.delete(_validate_id(env_id))
        except (ValueError, RuntimeError, httpx.HTTPError, OSError) as error:
            sys.stderr.write(f"failed to delete {_error(env_id)}: {_error(error)}\n")
            result = 1
        else:
            sys.stdout.write(f"deleted: {env_id}\n")
    return result


def _exec_result(result):
    if not isinstance(result, dict):
        raise ValueError("invalid process.exec response")
    error = result.get("error")
    code = result.get("exit_code")
    if error:
        sys.stderr.write(f"Error: {_error(error)}\n")
        if code is None or code == 0:
            return 1
    stdout = result.get("stdout", "")
    stderr = result.get("stderr", "")
    if type(code) is not int or not -1 <= code <= 255:
        raise ValueError("invalid process.exec exit code")
    if not isinstance(stdout, str) or not isinstance(stderr, str):
        raise ValueError("invalid process.exec response")
    sys.stdout.write(stdout)
    sys.stderr.write(stderr)
    return code


def _entries(result):
    entries = result.get("entries") if isinstance(result, dict) else None
    if not isinstance(entries, list) or result.get("error"):
        raise ValueError("invalid file.list response")
    for entry in entries:
        if not isinstance(entry, dict) or not isinstance(entry.get("permissions"), str):
            raise ValueError("invalid file.list entry")
        if type(entry.get("size")) is not int or not isinstance(entry.get("name"), str):
            raise ValueError("invalid file.list entry")
    return entries


def _dispatch(client, args):
    if args.cmd == "resources":
        sys.stdout.write(resource_report(client.resources(), args.debug))
    elif args.cmd == "list":
        _list(client, args.quiet)
    elif args.cmd == "create":
        body = {"cpu": args.cpu, "memory": args.memory, "namespace": "default"}
        if args.image:
            body["rootfs"] = {"runtime": "runsc", "type": "image", "readonly": False, "imageurl": args.image}
        sys.stdout.write(f"{client.create(body)}\n")
    elif args.cmd == "delete":
        return _delete(client, args.ids)
    elif args.cmd == "exec":
        timeout = args.timeout if args.timeout is not None else 60
        result = client.invoke(args.environment_id, "process.exec", {"cmd": args.command[0], "timeout": timeout},
                               timeout=timeout)
        return _exec_result(result)
    elif args.cmd == "ls":
        result = client.invoke(args.environment_id, "file.list", {"path": args.path, "depth": 1})
        for entry in _entries(result):
            sys.stdout.write(f"{entry['permissions']}\t{entry['size']}\t{entry['name']}\n")
    return 0


def main(argv=None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if not args.cmd:
        parser.print_help()
        return 0
    if args.cmd == "exec":
        if args.interactive and args.timeout is not None:
            parser.error("--timeout applies only to non-interactive exec")
        if args.timeout is not None and not 1 <= args.timeout <= 86400:
            parser.error("--timeout must be between 1 and 86400 seconds")
        if not args.interactive and len(args.command) != 1:
            parser.error("exec requires one command string or -it")
    try:
        try:
            if args.cmd in ("exec", "ls"):
                _validate_id(args.environment_id)
            config = _connection(args)
        except ValueError as error:
            parser.error(_single_line(str(error)))
        with _cli_context(args.ca_file):
            if args.cmd == "exec" and args.interactive:
                return interactive(config, args.environment_id, args.command or ["/bin/bash"])
            with closing(EnvironmentClient(connection=config)) as client:
                return _dispatch(client, args)
    except KeyboardInterrupt:
        return 130
    except (RuntimeError, ValueError, httpx.HTTPError, OSError) as error:
        sys.stderr.write(f"Error: {_error(error)}\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())
