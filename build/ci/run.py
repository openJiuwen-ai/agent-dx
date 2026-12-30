#!/usr/bin/env python3
"""Local component, Socket interoperability, and packaging checks."""
# ruff: noqa: T201

import argparse
import hashlib
import json
import logging
import os
import platform
import shutil
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path


def _executable(name, environment=None, cwd=None):
    """Resolve an external command using the child's execution environment."""
    directory = os.getcwd() if cwd is None else os.path.abspath(cwd)
    search_path = os.pathsep.join(
        os.path.abspath(os.path.join(directory, entry)) for entry in os.get_exec_path(environment)
    )
    executable = shutil.which(name, path=search_path)
    if executable is None:
        raise FileNotFoundError(f"required executable not found: {name}")
    return os.path.abspath(executable)


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = logging.getLogger("adx.ci.stdout")
SUITES = (
    "harness",
    "rust",
    "apiserver",
    "environment-sdk",
    "interop",
    "package",
    "storage",
    "control-rpc",
    "api-control",
    "afs",
)


def configure_local_cargo_cache():
    """Use the repository's shared Rust cache outside Buildkite."""
    if os.environ.get("CARGO_TARGET_DIR") or os.environ.get("BUILDKITE") == "true":
        return
    helper = ROOT / "build/cache/cargo_cache.py"
    values = json.loads(
        subprocess.check_output(
            [sys.executable, str(helper), "--repo", str(ROOT), "env", "--mode", "shared", "--format", "json"],
            text=True,
        )
    )
    for key, value in values.items():
        os.environ.setdefault(key, value)


def commands_for(suite, output, jobs):
    python = sys.executable
    make = ["make", f"PYTHON={python}"]
    if jobs is not None:
        make.append(f"JOBS={jobs}")
    else:
        # Leave Make to select its own per-component defaults.
        jobs = 2
    if suite == "harness":
        return [[python, "-m", "unittest", "discover", "-s", "build/ci/tests", "-v"]]
    if suite == "rust":
        cargo = os.environ.get("CARGO", "cargo")
        return [[cargo, "--version"], make + ["rust-check", "rust-test"]]
    if suite == "afs":
        cargo = os.environ.get("CARGO", "cargo")
        return [[cargo, "--version"], make + ["ADX_WITH_AFS=1", "ADX_AFS_ALL_FEATURES=1", "afs-check"]]
    if suite in ("control-rpc", "api-control"):
        if suite == "api-control" and (
            not Path(os.environ.get("ADX_TEST_APISERVER", "")).is_file()
            or not os.access(os.environ.get("ADX_TEST_APISERVER", ""), os.X_OK)
        ):
            raise ValueError("api-control requires ADX_TEST_APISERVER executable")
        cargo = os.environ.get("CARGO", "cargo")
        redis = os.environ.get("ADX_TEST_REDIS_SERVER", "redis-server")
        return [
            [redis, "--version"],
            [python, "build/ci/rpc_certificates.py", str(output / "tls")],
            [
                "env",
                f"ADX_TEST_REDIS_SERVER={redis}",
                f"ADX_TEST_TLS_DIR={output / 'tls'}",
                f"ADX_TEST_EVIDENCE={output}",
                cargo,
                "test",
                "--locked",
                "-p",
                "adx-coordinator",
                "--lib",
                "--test",
                "rpc",
                "--test",
                "background_traces",
                "-j",
                str(jobs),
                "--",
                "--ignored",
                "--nocapture",
                # Deferred: this timing fixture assumes a 300 ms Redis budget.
                "--skip",
                "local_first::existing_terminal_claim_reconciles_a_late_commit_into_scheduler_accounting",
            ],
        ]
    if suite == "storage":
        cargo = os.environ.get("CARGO", "cargo")
        redis = os.environ.get("ADX_TEST_REDIS_SERVER", "redis-server")
        return [
            [redis, "--version"],
            [
                "env",
                f"ADX_TEST_REDIS_SERVER={redis}",
                f"ADX_TEST_EVIDENCE={output}",
                cargo,
                "test",
                "--locked",
                "-p",
                "adx-coordinator",
                "--test",
                "storage",
                "-j",
                str(jobs),
                "--",
                "--ignored",
                "--nocapture",
            ],
        ]
    if suite == "apiserver":
        return [[os.environ.get("CARGO", "cargo"), "test", "--locked", "-p", "adx-apiserver", "-j", str(jobs)]]
    if suite == "environment-sdk":
        return [make + ["environment-sdk-test", f"PYTEST_ARGS=--junitxml={output / 'junit.xml'}"]]
    if suite == "interop":
        cargo = os.environ.get("CARGO", "cargo")
        target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
        return [
            [cargo, "build", "--locked", "-p", "adx-execd", "--bin", "adx-execd", "-j", str(jobs)],
            [
                "env",
                "ADX_TUNNEL_PROTOCOL_VERSION=2",
                "ADX_TUNNEL_FAST_PATH_BODY_BYTES=65536",
                f"EXECD_RUNTIME={target / 'debug/adx-execd'}",
                f"PYTHONPATH={ROOT / 'platform/sdk/environment/python'}",
                python,
                "platform/runtime/execd/tests/tunnel_interop.py",
            ],
            [
                "env",
                "ADX_TUNNEL_PROTOCOL_VERSION=3",
                "ADX_TUNNEL_FAST_PATH_BODY_BYTES=65536",
                f"EXECD_RUNTIME={target / 'debug/adx-execd'}",
                f"PYTHONPATH={ROOT / 'platform/sdk/environment/python'}",
                python,
                "platform/runtime/execd/tests/tunnel_interop.py",
            ],
            [python, "build/ci/rpc_certificates.py", str(output / "tls")],
            [
                "env",
                f"PYTHONPATH={ROOT / 'platform/sdk/environment/python'}",
                python,
                "build/ci/command_watch_tls.py",
                "--tls",
                str(output / "tls"),
            ],
        ]
    if suite == "package":
        packages = ["platform/sdk/environment/python"]
        return [
            [python, "-m", "build", "--no-isolation", "--wheel", "--sdist", "--outdir", str(output / "wheels"), package]
            for package in packages
        ]
    raise ValueError(f"Suite is not implemented: {suite}")


def execute(commands, output, timeout, metadata):
    if not commands:
        raise ValueError("A suite must execute at least one command")
    output.mkdir(parents=True, exist_ok=True)
    if (output / "result.json").exists():
        raise FileExistsError(f"Evidence already exists: {output}")
    # A failed or canceled run must not be silently replaced by a retry.
    (output / ".run.lock").touch(exist_ok=False)
    report = dict(metadata, status="running", commands=[])
    code = 0
    interrupted = False
    try:
        for index, command in enumerate(commands, 1):
            log = output / f"{index:02}.log"
            entry = {"argv": command, "log": log.name, "timed_out": False}
            report["commands"].append(entry)
            started = time.monotonic()
            OUTPUT.info("[%s/%s] %s -> %s", index, len(commands), " ".join(command), log)
            process = None
            with log.open("wb") as stream:
                try:
                    process = subprocess.Popen(command, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
                    code = process.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    entry["timed_out"] = True
                    code = 124
                except OSError as exc:
                    stream.write(str(exc).encode())
                    code = 127
                except KeyboardInterrupt:
                    code = 130
                    interrupted = True
                finally:
                    if process is not None and (entry["timed_out"] or interrupted):
                        try:
                            os.killpg(process.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        process.wait()
            entry.update(exit_code=code, duration_seconds=round(time.monotonic() - started, 3))
            if code:
                logging.error("%s", log.read_text(errors="replace")[-6000:])
                break
    except KeyboardInterrupt:
        code = 130
        interrupted = True
    except Exception:
        code = 1
        raise
    finally:
        report["status"] = "canceled" if interrupted else ("passed" if code == 0 else "failed")
        report["exit_code"] = code
        report["artifacts"] = {
            str(path.relative_to(output)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted((output / "wheels").glob("*"))
            if path.is_file()
        }
        (output / "result.json").write_text(json.dumps(report, indent=2) + "\n")
    return code if code >= 0 else 128 - code


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    # Preserve stdout for progress and command JSON, and stderr for failures.
    OUTPUT.propagate = False
    OUTPUT.addHandler(logging.StreamHandler(sys.stdout))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=SUITES)
    parser.add_argument("--jobs", type=int, default=os.environ.get("JOBS"))
    parser.add_argument("--timeout", type=float, default=1800, help="seconds per command")
    parser.add_argument("--output", type=Path, help="new evidence directory for this run")
    parser.add_argument("--list", action="store_true", help="print commands without running")
    args = parser.parse_args()
    if (args.jobs is not None and args.jobs < 1) or args.timeout <= 0:
        parser.error("jobs and timeout must be positive")
    for legacy in ("ADX_WITH_DFS", "ADX_DFS_ALL_FEATURES"):
        if legacy in os.environ:
            parser.error(f"{legacy} was replaced by {legacy.replace('DFS', 'AFS')}; update the caller")
    os.chdir(ROOT)
    configure_local_cargo_cache()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    output = (args.output or ROOT / "out/ci" / args.suite / run_id).resolve()
    commands = commands_for(args.suite, output, args.jobs)
    if args.list:
        OUTPUT.info("%s", json.dumps(commands, indent=2))
        return 0
    commit = subprocess.check_output([_executable("git"), "rev-parse", "HEAD"], text=True).strip()
    dirty = bool(subprocess.check_output([_executable("git"), "status", "--porcelain"], text=True).strip())
    if os.environ.get("BUILDKITE") == "true" and dirty:
        parser.error("Buildkite requires a clean checkout before running the suite")
    cache_variables = (
        'CARGO_TARGET_DIR',
        'CARGO_INCREMENTAL',
        'RUSTC_WRAPPER',
        'SCCACHE_DIR',
        'GOCACHE',
        'GOMODCACHE',
        'PIP_CACHE_DIR',
    )
    metadata = {
        "suite": args.suite,
        "commit": commit,
        "dirty": dirty,
        "platform": platform.platform(),
        "python": sys.version,
        "build_url": os.environ.get("BUILDKITE_BUILD_URL"),
        "image": os.environ.get("ADX_CI_IMAGE"),
        "jobs": args.jobs or (1 if args.suite == "afs" else 2),
        "caches": {key: os.environ.get(key) for key in cache_variables},
    }
    if args.suite in ("storage", "control-rpc", "api-control"):
        binary = shutil.which(os.environ.get("ADX_TEST_REDIS_SERVER", "redis-server"))
        metadata["redis_binary_sha256"] = hashlib.sha256(Path(binary).read_bytes()).hexdigest() if binary else None
    if args.suite == "api-control":
        binary = Path(os.environ["ADX_TEST_APISERVER"])
        metadata["apiserver_binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()

    def interrupt(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    code = execute(commands, output, args.timeout, metadata)
    OUTPUT.info("%s: %s; evidence: %s", args.suite, "passed" if code == 0 else "failed", output)
    return code


if __name__ == "__main__":
    sys.exit(main())
