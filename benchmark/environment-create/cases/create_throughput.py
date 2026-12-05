#!/usr/bin/env python3
# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0
"""Reproduce SDK create-to-Running throughput with asynchronous deletion."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import importlib.metadata
import json
import logging
import math
import multiprocessing
import os
from pathlib import Path
import queue
import signal
import statistics
import threading
import time
import uuid


@dataclass(frozen=True)
class Settings:
    concurrency: int
    seconds: float
    output: Path
    image: str = ""
    warmup: int = 2


class SDK:
    """Only use public SDK interfaces; credentials never enter result files."""

    def __init__(self, target, token_file, image, verify_tls):
        from adx_environment import ConnectionConfig, Environment

        self.environment = Environment
        self.connection = ConnectionConfig(
            server_address=target, token=token_file.read_text().strip(), use_tls=True, verify_tls=verify_tls
        )
        self.image = image

    def create(self, name):
        options = {"image": self.image} if self.image else {}
        return self.environment(
            connection=self.connection,
            name=name,
            cpu=100,
            memory=128,
            cpu_limit=1000,
            mem_limit=512,
            schedule_timeout=10,
            create_timeout=70,
            init_timeout=20,
            mounts=[],
            **options,
        )

    def delete(self, environment_id):
        self.environment.delete(environment_id, connection=self.connection)


class Workload:
    """C creators, C deleters, and at most 2C admitted lifecycles."""

    def __init__(self, settings, client, stop):
        self.settings = settings
        self.client = client
        self.stop = stop
        self.lock = threading.Lock()
        self.sequence = 0
        self.run_id = "cq-" + uuid.uuid4().hex[:20]
        self.pending = queue.Queue(maxsize=2 * settings.concurrency)
        self.permits = threading.BoundedSemaphore(2 * settings.concurrency)
        self.journal = None

    def record(self, row):
        with self.lock:
            self.journal.write(json.dumps(row) + "\n")
            self.journal.flush()

    def create(self, warmup):
        with self.lock:
            self.sequence += 1
            name = f"{self.run_id}-{self.sequence:06d}"
        environment_id = "default-" + name
        self.record({"event": "admitted", "id": environment_id, "warmup": warmup})
        started = time.monotonic()
        handle = None
        error = ""
        try:
            handle = self.client.create(name)
            if handle.id != environment_id:
                self.stop.set()
                raise ValueError("unexpected_environment_identity")
        except Exception as exc:
            error = type(exc).__name__
        finished = time.monotonic()
        return handle, {
            "event": "finished",
            "id": environment_id,
            "warmup": warmup,
            "started": started,
            "create_finished": finished,
            "create_ms": (finished - started) * 1000,
            "create_error": error,
        }

    def delete(self, ticket):
        handle, row = ticket
        started = time.monotonic()
        row.update(delete_error="", close_error="")
        try:
            self.client.delete(row["id"])
        except Exception as exc:
            row["delete_error"] = type(exc).__name__
        row["delete_ms"] = (time.monotonic() - started) * 1000
        if handle is not None:
            try:
                handle.close()
            except Exception as exc:
                row["close_error"] = type(exc).__name__
        self.record(row)
        return row

    def creator(self, end):
        while not self.stop.is_set():
            if time.monotonic() >= end:
                return
            if not self.permits.acquire(timeout=0.05):
                continue
            if self.stop.is_set() or time.monotonic() >= end:
                self.permits.release()
                return
            self.pending.put(self.create(False))

    def deleter(self):
        while True:
            ticket = self.pending.get()
            if ticket is None:
                return
            row = self.delete(ticket)
            # A failed create can still arrive late after DELETE returned 404.
            # Retain its permit; record its exact ID for external reconciliation.
            if not row["create_error"] and not row["delete_error"]:
                self.permits.release()

    def run(self, gate):
        self.settings.output.mkdir(parents=True, exist_ok=False)
        with (self.settings.output / "events.jsonl").open("x", encoding="utf-8") as journal:
            self.journal = journal
            for _ in range(self.settings.warmup):
                row = self.delete(self.create(True))
                if row["create_error"] or row["delete_error"] or row["close_error"]:
                    self.stop.set()
                    raise RuntimeError("warmup_failed")
            start = gate()
            end = start + self.settings.seconds
            concurrency = self.settings.concurrency
            with ThreadPoolExecutor(max_workers=2 * concurrency) as pool:
                deletions = [pool.submit(self.deleter) for _ in range(concurrency)]
                creations = [pool.submit(self.creator, end) for _ in range(concurrency)]
                try:
                    for future in creations:
                        future.result()
                finally:
                    for _ in range(concurrency):
                        self.pending.put(None)
                for future in deletions:
                    future.result()
        return start


def distribution(values):
    samples = sorted(values)
    result = {"count": len(samples), "mean": statistics.fmean(samples) if samples else None}
    for name, rank in (("p95", 0.95), ("p99", 0.99)):
        result[name] = samples[math.ceil(len(samples) * rank) - 1] if samples else None
    return result


def summarize(output, parts, start, seconds):
    create = []
    delete = []
    all_create = []
    all_delete = []
    uncertain = set()
    errors = {"create": 0, "delete": 0, "close": 0}
    unfinished = set()
    for index in range(len(parts)):
        with (output / f"p{index}" / "events.jsonl").open(encoding="utf-8") as journal:
            for line in journal:
                row = json.loads(line)
                if row["event"] == "admitted":
                    unfinished.add(row["id"])
                    continue
                unfinished.discard(row["id"])
                if row["create_error"] or row["delete_error"]:
                    uncertain.add(row["id"])
                for phase in errors:
                    errors[phase] += bool(row[phase + "_error"])
                if row["warmup"]:
                    continue
                if not row["create_error"]:
                    all_create.append(row["create_ms"])
                if not row["delete_error"]:
                    all_delete.append(row["delete_ms"])
                in_window = start <= row["create_finished"] < start + seconds
                if row["create_error"] or not in_window:
                    continue
                create.append(row["create_ms"])
                if not row["delete_error"]:
                    delete.append(row["delete_ms"])
    return {
        "parts": parts,
        "concurrency": sum(parts),
        "lifecycle_inflight_limit": 2 * sum(parts),
        "window_seconds": seconds,
        "window_start_monotonic": start,
        "successful_running": len(create),
        "qps": len(create) / seconds,
        "scored_create_ms": distribution(create),
        "scored_cohort_delete_ms": distribution(delete),
        "all_admitted_create_ms": distribution(all_create),
        "all_admitted_delete_ms": distribution(all_delete),
        "errors_including_warmup_and_drain": errors,
        "requires_reconciliation": sorted(uncertain | unfinished),
    }


def participant(settings, index, targets, token_file, verify_tls, ready, release, start, stop):
    try:
        client = SDK(targets[index % len(targets)], token_file, settings.image, verify_tls)

        def gate():
            ready.put(index)
            while not release.wait(0.1):
                if stop.is_set():
                    raise InterruptedError("cancelled_before_window")
            if stop.wait(max(0, start.value - time.monotonic())):
                raise InterruptedError("cancelled_before_window")
            return start.value

        measured_start = Workload(settings, client, stop).run(gate)
        metadata = {"start": measured_start, "sdk_version": importlib.metadata.version("adx-environment")}
        (settings.output / "participant.json").write_text(json.dumps(metadata), encoding="utf-8")
    except Exception as exc:
        stop.set()
        logging.error("participant %d failed: %s", index, type(exc).__name__)
        raise RuntimeError("participant_failed") from None


def wait_for_ready(children, ready, stop):
    received = set()
    deadline = time.monotonic() + 200
    while len(received) < len(children):
        if stop.is_set() or any(child.exitcode is not None for child in children):
            raise RuntimeError("participant_failed_before_window")
        if time.monotonic() >= deadline:
            raise TimeoutError("warmup_timeout")
        try:
            received.add(ready.get(timeout=0.1))
        except queue.Empty:
            continue


def execute(args):
    targets = os.environ["ADX_QPS_TARGET"].split(",")
    token_file = Path(os.environ["ADX_QPS_KEY_PATH"])
    args.output.mkdir(parents=True, exist_ok=False)
    os.environ["ADX_HTTP_MAX_CONNECTIONS"] = "1024"
    os.environ["ADX_HTTP_MAX_KEEPALIVE_CONNECTIONS"] = "1024"
    context = multiprocessing.get_context("spawn")
    ready = context.Queue()
    release = context.Event()
    stop = context.Event()
    start = context.Value("d", 0.0)
    children = []
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda _signum, _frame: stop.set())
    try:
        for index, concurrency in enumerate(args.parts):
            settings = Settings(concurrency, args.seconds, args.output / f"p{index}", args.image)
            child = context.Process(
                target=participant,
                args=(settings, index, targets, token_file, args.verify_tls, ready, release, start, stop),
            )
            child.start()
            children.append(child)
        wait_for_ready(children, ready, stop)
        start.value = time.monotonic() + 2
        release.set()
        deadline = start.value + args.seconds + 200
        for child in children:
            child.join(timeout=max(0, deadline - time.monotonic()))
        if stop.is_set() or any(child.exitcode != 0 for child in children):
            raise RuntimeError("interrupted_or_incomplete_drain")
        result = summarize(args.output, args.parts, start.value, args.seconds)
        result["status"] = (
            "completed_with_errors" if any(result["errors_including_warmup_and_drain"].values()) else "passed"
        )
        (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        logging.info("QPS %.2f; results: %s", result["qps"], args.output)
        return 0 if result["status"] == "passed" else 1
    finally:
        stop.set()
        for child in children:
            child.join(timeout=5)
            if child.is_alive():
                child.terminate()
                child.join(timeout=5)
        ready.close()
        ready.join_thread()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory on the evidence disk")
    parser.add_argument("--parts", type=int, nargs="+", required=True, help="per-process create concurrency")
    parser.add_argument("--seconds", type=float, default=60.0)
    parser.add_argument("--image", default="", help="omit for default EROFS; use the published Nydus image for AFS")
    parser.add_argument("--verify-tls", action="store_true")
    args = parser.parse_args()
    if not 1 <= len(args.parts) <= 16 or any(not 1 <= value <= 300 for value in args.parts):
        parser.error("use 1..16 partitions, each with 1..300 creators")
    if not math.isfinite(args.seconds) or not 0 < args.seconds <= 60:
        parser.error("seconds must be finite and in (0, 60]")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        return execute(args)
    except Exception as exc:
        logging.error("run incomplete: %s; inspect owned IDs in events.jsonl before reuse", type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
