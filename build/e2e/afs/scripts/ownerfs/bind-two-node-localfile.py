#!/usr/bin/env python3
"""Run one bounded OwnerFs workspace bind mount scenario on Linux.

The driver uses target-built afs-meta/afs-node binaries directly. It generates
transient local-file Meta/Node configs and mTLS materials under --work-root; it
intentionally does not reuse the source repository's trial installer.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path
from subprocess import TimeoutExpired
from urllib.parse import urljoin

META_IP = "10.203.0.30"
NODE_A_IP = "10.203.0.40"
NODE_B_IP = "10.203.0.41"
BRIDGE_IP = "10.203.0.1"
META_GRPC = 26400
META_REST = 26401
NODE_GRPC = 26500
NODE_REST = 26501
WORKSPACE = "workspace"
WORKLOAD_UID = 501
WORKLOAD_GID = 501
QUOTA_LIMIT = 8 * 1024**2
ROOT_ID = "root-" + WORKSPACE.encode().hex()


def physical_home(storage: Path, epoch: int) -> Path:
    """Use the live catalog record, not the first directory matching a stale generation."""
    record = json.loads((storage / ".ownerfs-roots" / (ROOT_ID + ".json")).read_text())
    if (record["root_id"], record["name_hex"], record["epoch"]) != (ROOT_ID, WORKSPACE.encode().hex(), epoch):
        raise ValueError("OwnerFs catalog identity differs from Meta")
    if record["data_dir"] not in (WORKSPACE, f"{ROOT_ID}-e{epoch}"):
        raise ValueError("unexpected OwnerFs Home data directory")
    path = storage / record["data_dir"]
    if path.is_symlink() or not path.is_dir():
        raise ValueError(f"expected a native Home directory: {path}")
    return path


class PreflightError(RuntimeError):
    pass


def _executable(name: str) -> str:
    path = shutil.which(name)
    if path is None:
        raise PreflightError(f"required executable not found: {name}")
    return path


def node_id_for_ip(ip: str) -> str:
    return "node-" + ip.replace(".", "-")


def cluster_nodes_toml(ips: list[str]) -> str:
    return "cluster_nodes = [" + ", ".join(json.dumps(ip) for ip in ips) + "]"


def replace_cluster_nodes(text: str, ips: list[str]) -> str:
    replacement = cluster_nodes_toml(ips)
    return "\n".join(
        replacement if line.startswith("cluster_nodes =") else line
        for line in text.splitlines()
    ) + "\n"


class TestNetwork:
    """Put each local test process behind a distinct non-loopback source IP."""

    def __init__(self) -> None:
        suffix = f"{os.getpid()}"
        self.bridge = f"afb{suffix[-8:]}"
        self.interface_prefix = f"avh{suffix[-6:]}"
        self.namespace_prefix = f"afn{suffix}"
        self.nodes: dict[str, tuple[str, str]] = {}

    @staticmethod
    def run(*args: object) -> None:
        subprocess.run([str(arg) for arg in args], check=True, capture_output=True)

    def setup(self) -> None:
        self.run(_executable("ip"), "link", "add", self.bridge, "type", "bridge")
        self.run(_executable("ip"), "addr", "add", f"{BRIDGE_IP}/24", "dev", self.bridge)
        self.run(_executable("ip"), "link", "set", self.bridge, "up")
        self.run(
            _executable("iptables"),
            "-w",
            "5",
            "-I",
            "FORWARD",
            "1",
            "-i",
            self.bridge,
            "-o",
            self.bridge,
            "-j",
            "ACCEPT",
        )
        try:
            self.add("meta", META_IP)
            self.add("node-a", NODE_A_IP)
            self.add("node-b", NODE_B_IP)
        except Exception:
            self.cleanup()
            raise

    def add(self, name: str, address: str) -> str:
        namespace = f"{self.namespace_prefix}{name.replace('-', '')}"
        host_interface = f"{self.interface_prefix}{len(self.nodes)}"
        ip = _executable("ip")
        self.run(ip, "netns", "add", namespace)
        self.run(ip, "link", "add", host_interface, "type", "veth", "peer", "name", "eth0", "netns", namespace)
        self.run(ip, "link", "set", host_interface, "master", self.bridge)
        self.run(ip, "link", "set", host_interface, "up")
        self.run(ip, "netns", "exec", namespace, ip, "link", "set", "lo", "up")
        self.run(ip, "netns", "exec", namespace, ip, "addr", "add", f"{address}/24", "dev", "eth0")
        self.run(ip, "netns", "exec", namespace, ip, "link", "set", "eth0", "up")
        self.nodes[name] = (namespace, address)
        return namespace

    def wrap(self, name: str, argv: list[object]) -> list[str]:
        namespace, _ = self.nodes[name]
        return [_executable("nsenter"), f"--net=/var/run/netns/{namespace}", "--", *(str(item) for item in argv)]

    def http(self, name: str, port: int, path: str, timeout: float = 2) -> tuple[int, str]:
        namespace, _ = self.nodes[name]
        result = subprocess.run(
            [
                _executable("nsenter"),
                f"--net=/var/run/netns/{namespace}",
                "--",
                _executable("curl"),
                "-sS",
                "--max-time",
                str(timeout),
                "-w",
                "\n%{http_code}",
                f"http://127.0.0.1:{port}{path}",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode:
            raise OSError(result.stderr.strip())
        body, _, status = result.stdout.rpartition("\n")
        return int(status), body

    def cleanup(self) -> None:
        for namespace, _ in reversed(self.nodes.values()):
            subprocess.run([_executable("ip"), "netns", "del", namespace], check=False, capture_output=True)
        self.nodes.clear()
        subprocess.run(
            [
                _executable("iptables"),
                "-w",
                "5",
                "-D",
                "FORWARD",
                "-i",
                self.bridge,
                "-o",
                self.bridge,
                "-j",
                "ACCEPT",
            ],
            check=False,
            capture_output=True,
        )
        subprocess.run([_executable("ip"), "link", "del", self.bridge], check=False, capture_output=True)


def require_fresh_linux_root(work_root: Path) -> None:
    if platform.system() != "Linux" or os.geteuid() != 0:
        raise PreflightError("bind two-node local-file scenario requires Linux root")
    if not work_root.is_absolute():
        raise PreflightError(f"work root must be absolute: {work_root}")
    if work_root.exists():
        raise PreflightError(f"work root must not already exist: {work_root}")


def health_ready(status: int, body: str) -> tuple[bool, object]:
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError as exc:
        return False, {"status": status, "body": body[:1000], "error": str(exc)}
    ready = (
        isinstance(parsed, dict)
        and status == 200
        and parsed.get("status") == "ready"
        and parsed.get("ready", True) is not False
    )
    return ready, {"status": status, "body": parsed}


class Scenario:
    def __init__(self, repo: Path, binary_dir: Path, work_root: Path, keep_going: bool) -> None:
        self.repo = repo
        self.binary_dir = binary_dir
        self.root = work_root
        self.keep_going = keep_going
        self.checks: list[dict] = []
        self.receipts: list[dict] = []
        self.processes: dict[str, subprocess.Popen[bytes]] = {}
        self.logs = []
        self.network = TestNetwork()
        self.verify_quota = False
        self.nfs = None

    def check(self, name: str, condition: bool, detail: object | None = None) -> None:
        self.checks.append({"name": name, "passed": bool(condition), "detail": detail})
        self.write_json("checks.json", self.checks)
        if not condition:
            raise AssertionError((name, detail))

    def command(
        self,
        argv: list[object],
        *,
        input_text: str | None = None,
        timeout: int = 30,
        check_name: str | None = None,
    ) -> str:
        printable = [str(item) for item in argv]
        proc = subprocess.run(
            printable,
            input=input_text,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        self.check(
            check_name or f"command {printable[0]}",
            proc.returncode == 0,
            {"argv": printable, "stdout": proc.stdout, "stderr": proc.stderr, "returncode": proc.returncode},
        )
        return proc.stdout

    def write_json(self, name: str, value: object) -> None:
        (self.root / name).write_text(json.dumps(value, indent=2, sort_keys=True), encoding="utf-8")

    def preflight(self) -> None:
        require_fresh_linux_root(self.root)
        self.root.mkdir(mode=0o755)
        self.check("work root initialized", True, str(self.root))
        self.check(
            "repo root",
            (self.repo / "Cargo.toml").is_file() and (self.repo / "afs/Cargo.toml").is_file(),
            str(self.repo),
        )
        free = shutil.disk_usage(self.root.parent).free
        self.check("work root parent has at least 1GiB free", free >= 1024**3, {"free_bytes": free})
        required_tools = [
            "bash",
            "python3",
            "openssl",
            "findmnt",
            "fusermount3",
            "ip",
            "nsenter",
            "iptables",
            "curl",
        ]
        self.check(
            "host tools",
            all(shutil.which(tool) for tool in required_tools),
            {tool: shutil.which(tool) for tool in required_tools},
        )
        for name in ["afs-meta", "afs-node"]:
            exe = self.binary_dir / name
            self.check(f"{name} executable", exe.is_file() and os.access(exe, os.X_OK), str(exe))
        self.network.setup()

    def write_identity(self) -> None:
        source_files = [
            "Cargo.toml",
            "Cargo.lock",
            "afs/Cargo.toml",
            "afs/src/node.rs",
            "afs/src/node/assembly/mod.rs",
            "afs/src/node/assembly/common.rs",
            "afs/src/node/assembly/ownerfs.rs",
            "afs/src/meta.rs",
            "afs/src/node/fuse.rs",
            "afs/src/node/fuse/dispatch.rs",
            "afs/src/node/fuse/front_write.rs",
            "afs/src/node/fuse/metrics.rs",
            "afs/src/node/fuse/mount.rs",
            "afs/src/node/fuse/page_cache.rs",
            "afs/src/node/fuse/policy.rs",
            "afs/src/node/fuse/read_reply.rs",
            "afs/src/node/fuse/reply.rs",
            "afs/src/node/fuse/request.rs",
            "afs/src/node/fuse/state.rs",
            "afs/src/node/fuse/write_admission.rs",
            "afs/src/node/vfs/ownerfs.rs",
            "afs/src/node/vfs/ownerfs/fuse_policy.rs",
            "afs/src/node/vfs/ownerfs/bind_mount.rs",
            "afs/src/node/vfs/types.rs",
        ]
        identity = {
            "uname": platform.uname()._asdict(),
            "repo": str(self.repo),
            "binaries": {
                name: hashlib.sha256((self.binary_dir / name).read_bytes()).hexdigest()
                for name in ["afs-meta", "afs-node"]
            },
            "source_files": {
                rel: hashlib.sha256((self.repo / rel).read_bytes()).hexdigest()
                for rel in source_files
                if (self.repo / rel).is_file()
            },
            "scope": (
                "one Linux VM, local-file Meta, two distinct Node processes over "
                "mTLS TCP, OwnerFs only, functional checks; no performance "
                "or distributed lock claim"
            ),
        }
        self.write_json("identity.json", identity)

    def generate_tls(self) -> None:
        tls = self.root / "tls"
        tls.mkdir(parents=True)
        identities = {
            "meta": ("afs-meta", META_IP),
            "node-a": ("node-a", NODE_A_IP),
            "node-b": ("node-b", NODE_B_IP),
        }
        self.command(["openssl", "genrsa", "-out", tls / "ca-key.pem", "2048"], check_name="generate CA key")
        self.command(
            [
                "openssl",
                "req",
                "-x509",
                "-new",
                "-nodes",
                "-key",
                tls / "ca-key.pem",
                "-sha256",
                "-days",
                "3650",
                "-subj",
                "/CN=adx-dfs-e2e-ca",
                "-out",
                tls / "ca.pem",
            ],
            check_name="generate CA certificate",
        )
        os.chmod(tls / "ca-key.pem", 0o600)
        os.chmod(tls / "ca.pem", 0o644)
        for name, (cn, address) in identities.items():
            self.command(
                ["openssl", "genrsa", "-out", tls / f"{name}-key.pem", "2048"], check_name=f"generate {name} key"
            )
            self.command(
                [
                    "openssl",
                    "req",
                    "-new",
                    "-key",
                    tls / f"{name}-key.pem",
                    "-subj",
                    f"/CN={cn}",
                    "-out",
                    tls / f"{name}.csr",
                ],
                check_name=f"generate {name} csr",
            )
            (tls / f"{name}.ext").write_text(
                f"subjectAltName = IP:{address}\nextendedKeyUsage = serverAuth,clientAuth\n", encoding="utf-8"
            )
            self.command(
                [
                    "openssl",
                    "x509",
                    "-req",
                    "-in",
                    tls / f"{name}.csr",
                    "-CA",
                    tls / "ca.pem",
                    "-CAkey",
                    tls / "ca-key.pem",
                    "-CAcreateserial",
                    "-out",
                    tls / f"{name}.pem",
                    "-days",
                    "3650",
                    "-sha256",
                    "-extfile",
                    tls / f"{name}.ext",
                ],
                check_name=f"sign {name} certificate",
            )
            (tls / f"{name}.csr").unlink()
            (tls / f"{name}.ext").unlink()
            os.chmod(tls / f"{name}-key.pem", 0o600)
            os.chmod(tls / f"{name}.pem", 0o644)
            self.command(
                ["openssl", "verify", "-CAfile", tls / "ca.pem", tls / f"{name}.pem"],
                check_name=f"verify {name} certificate",
            )

    def write_configs(self) -> None:
        etc = self.root / "etc"
        tls = self.root / "tls"
        cluster_nodes = cluster_nodes_toml([META_IP, NODE_A_IP, NODE_B_IP])
        for name in ["meta", "node-a", "node-b"]:
            (self.root / name / "state").mkdir(parents=True)
            (self.root / name / "run").mkdir(parents=True)
            (self.root / name / "mount" / "ownerfs").mkdir(parents=True)
        etc.mkdir()
        (etc / "meta.toml").write_text(
            f'''id = "{node_id_for_ip(META_IP)}"
{cluster_nodes}
fs = "all"
meta_store = "local-file"
data_dir = "{self.root / "meta/state"}"
grpc_listen = "{META_IP}:{META_GRPC}"
rest_listen = "127.0.0.1:{META_REST}"
log_level = "warn"
trace_enabled = false
dfs_desired_copies = 1
dfs_sync_required_copies = 1
dfs_min_distinct_nodes = 1
dfs_min_distinct_failure_domains = 1
dfs_local_copy = "required"

tls_ca_certificate = "{tls / "ca.pem"}"
tls_identity_certificate = "{tls / "meta.pem"}"
tls_identity_private_key = "{tls / "meta-key.pem"}"
auth_mode = "mtls"
tls_encryption_enabled = true
''',
            encoding="utf-8",
        )
        for node, ip in [("node-a", NODE_A_IP), ("node-b", NODE_B_IP)]:
            (etc / f"{node}.toml").write_text(
                f'''id = "{node_id_for_ip(ip)}"
{cluster_nodes}
fs = "ownerfs"
meta_endpoint = "https://{META_IP}:{META_GRPC}"
grpc_listen = "{ip}:{NODE_GRPC}"
rest_listen = "127.0.0.1:{NODE_REST}"
advertise_endpoint = "https://{ip}:{NODE_GRPC}"
data_dir = "{self.root / node / "state"}"
uds_path = "{self.root / node / "run/node.sock"}"
ownerfs_mount = "{self.root / node / "mount/ownerfs"}"
data_mode = "grpc"
log_level = "warn"
trace_enabled = false

tls_ca_certificate = "{tls / "ca.pem"}"
tls_identity_certificate = "{tls / f"{node}.pem"}"
tls_identity_private_key = "{tls / f"{node}-key.pem"}"
auth_mode = "mtls"
tls_encryption_enabled = true
''',
                encoding="utf-8",
            )
        if self.verify_quota:
            with (etc / "node-a.toml").open("a") as config:
                config.write(f"ownerfs_quota_enforced = true\nownerfs_quota_default_limit_bytes = {QUOTA_LIMIT}\n")
        for role, cfg in [("meta", etc / "meta.toml"), ("node", etc / "node-a.toml"), ("node", etc / "node-b.toml")]:
            self.command(
                [self.binary_dir / f"afs-{role}", "--config", cfg, "--print-config"],
                timeout=20,
                check_name=f"print-config {cfg.name}",
            )

    def enable_bind_for_node_a(self) -> None:
        cfg = self.root / "etc/node-a.toml"
        egress = self.root / "node-a/egress"
        egress.mkdir()
        with cfg.open("a", encoding="utf-8") as handle:
            handle.write(
                f'''
experimental_ownerfs_workspace_bind = true
ownerfs_workspace_egress_root = "{egress}"
[ownerfs_workspace_bind]
workspace = "{WORKSPACE}"
'''
            )
        self.command(
            [self.binary_dir / "afs-node", "--config", cfg, "--print-config"],
            timeout=20,
            check_name="print-config node-a bind ON",
        )

    def start(self, name: str) -> None:
        role = "meta" if name == "meta" else "node"
        cfg = self.root / "etc" / ("meta.toml" if name == "meta" else f"{name}.toml")
        log = open(self.root / f"{name}-{len(self.receipts)}.log", "ab")
        self.logs.append(log)
        proc = subprocess.Popen(
            self.network.wrap(name, [self.binary_dir / f"afs-{role}", "--config", cfg]),
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
        self.processes[name] = proc
        port = {"meta": META_REST, "node-a": NODE_REST, "node-b": NODE_REST}[name]
        deadline = time.monotonic() + 30
        last_error = None
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise AssertionError(
                    (
                        name,
                        "early exit",
                        proc.returncode,
                        (self.root / f"{name}-{len(self.receipts)}.log").read_text(errors="replace")[-4000:],
                    )
                )
            try:
                status, body = self.network.http(name, port, "/health", timeout=1)
                ready, detail = health_ready(status, body)
                if ready:
                    self.check(f"{name} healthy", True, {"pid": proc.pid, "health": detail})
                    return
                last_error = detail
            except OSError as exc:
                last_error = repr(exc)
            time.sleep(0.1)
        raise AssertionError((name, "not healthy", last_error))

    def health(self, name: str) -> dict:
        port = {"meta": META_REST, "node-a": NODE_REST, "node-b": NODE_REST}[name]
        status, body = self.network.http(name, port, "/health")
        ready, detail = health_ready(status, body)
        self.check(f"{name} health snapshot ready", ready, detail)
        return detail["body"]

    def stop(self, name: str) -> None:
        proc = self.processes[name]
        proc.terminate()
        try:
            status = proc.wait(timeout=30)
        except TimeoutExpired:
            receipt = {
                "name": name,
                "pid": proc.pid,
                "wait_status": "timeout",
                "gone": not Path(f"/proc/{proc.pid}").exists(),
                "tracked": True,
            }
            self.receipts.append(receipt)
            self.write_json("waits.json", self.receipts)
            self.check(f"{name} actual wait0", False, receipt)
            return
        receipt = {
            "name": name,
            "pid": proc.pid,
            "wait_status": status,
            "gone": not Path(f"/proc/{proc.pid}").exists(),
            "tracked": False,
        }
        self.receipts.append(receipt)
        self.write_json("waits.json", self.receipts)
        if status == 0:
            self.processes.pop(name, None)
        self.check(f"{name} actual wait0", status == 0, receipt)

    def user(
        self,
        script: str,
        *paths: object,
        uid: int = WORKLOAD_UID,
        gid: int = WORKLOAD_GID,
        input_text: str | None = None,
    ) -> None:
        code = f"import os,sys\nos.setgroups([]);os.setgid({gid});os.setuid({uid})\n" + script
        self.command(["python3", "-c", code, *paths], input_text=input_text, check_name="workload user command")

    def write_payload(self, path: Path, payload: bytes) -> None:
        self.user(
            (
                "p=sys.argv[1];data=bytes.fromhex(sys.stdin.read());f=open(p,'wb'"
                ");f.write(data);f.flush();os.fsync(f.fileno());f.close()"
            ),
            path,
            input_text=payload.hex(),
        )

    def read_payload(self, path: Path, payload: bytes) -> None:
        self.user(
            (
                "import hashlib\ndata = open(sys.argv[1], 'rb').read()\nif not "
                "len(data) == int(sys.argv[2]):\n    raise "
                "AssertionError('len(data) == int(sys.argv[2])')\nif not "
                "hashlib.sha256(data).hexdigest() == sys.argv[3]:\n    raise "
                "AssertionError('hashlib.sha256(data).hexdigest() == "
                "sys.argv[3]')\n"
            ),
            path,
            len(payload),
            hashlib.sha256(payload).hexdigest(),
        )

    def home_identity(self) -> tuple[int, int, int]:
        status, raw = self.network.http("meta", META_REST, urljoin("/v1/roots/", ROOT_ID))
        record = json.loads(raw)
        self.check("Meta serves the expected Home", status == 200 and record["status"] == "serving"
                   and record["root_id"] == ROOT_ID and record["home_node_id"] == node_id_for_ip(NODE_A_IP), record)
        epoch = record["root_epoch"]
        source = physical_home(self.root / "node-a/state/ownerfs", epoch)
        info = source.stat()
        return epoch, info.st_dev, info.st_ino

    def verify_paths(self, home: Path, remote: Path, phase: str) -> None:
        command = [_executable("python3"), "-B", Path(__file__).with_name("path_probe.py"),
                   home, remote, str(WORKLOAD_UID), str(WORKLOAD_GID)]
        if self.verify_quota:
            command.extend(["--quota", str(QUOTA_LIMIT)])
        if self.nfs:
            command.extend(["--nfs", *self.nfs])
        proof = self.command(command, timeout=90, check_name="application paths " + phase)
        self.write_json("paths-" + phase + ".json", json.loads(proof))

    def run(self) -> None:
        self.preflight()
        self.write_identity()
        self.generate_tls()
        self.write_configs()
        try:
            self.start("meta")
            self.start("node-a")
            fuse_home = self.root / "node-a/mount/ownerfs" / WORKSPACE
            remote = self.root / "node-b/mount/ownerfs" / WORKSPACE
            fuse_home.mkdir(mode=0o700)
            os.chown(fuse_home, WORKLOAD_UID, WORKLOAD_GID)
            fd = os.open(fuse_home.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            self.stop("node-a")
            self.enable_bind_for_node_a()
            self.start("node-a")
            self.start("node-b")
            home = self.root / "node-a/egress" / WORKSPACE

            physical_identity = self.home_identity()
            found = json.loads(
                self.command(
                    ["findmnt", "-J", "--mountpoint", home, "-o", "TARGET,SOURCE,FSTYPE,ID"],
                    check_name="find bind mount",
                )
            )["filesystems"][0]
            home_stat = home.stat()
            self.check(
                "real ext4 source bind",
                found.get("fstype") == "ext4"
                and (home_stat.st_dev, home_stat.st_ino) == physical_identity[1:],
                found,
            )
            local_mount = json.loads(
                self.command(
                    ["findmnt", "-J", "--target", fuse_home, "-o", "TARGET,SOURCE,FSTYPE,ID"],
                    check_name="find uncovered local fuse workspace",
                )
            )["filesystems"][0]
            self.check(
                "local workspace remains on FUSE, bind target is separate",
                local_mount.get("source") == "afs-ownerfs"
                and (fuse_home.stat().st_dev != home_stat.st_dev),
                local_mount,
            )
            remote_mount = json.loads(
                self.command(
                    ["findmnt", "-J", "--mountpoint", remote.parent, "-o", "TARGET,SOURCE,FSTYPE,ID"],
                    check_name="find remote fuse mount",
                )
            )["filesystems"][0]
            self.check("remote FUSE", remote_mount.get("source") == "afs-ownerfs", remote_mount)

            last_reverse = b""
            for payload in [b"A" * 65536, b"B" * 65536, b"CC" * 32768]:
                local_file = home / "cross.bin"
                remote_file = remote / "cross.bin"
                self.write_payload(local_file, payload)
                self.read_payload(remote_file, payload)
                last_reverse = payload[::-1] + b"REMOTE"
                self.write_payload(remote_file, last_reverse)
                self.read_payload(local_file, last_reverse)

            privileged = home / "privilege.bin"
            remote_privileged = remote / "privilege.bin"
            privileged.write_bytes(b"initial")
            os.chmod(privileged, 0o6777)
            self.user(
                ("f=os.open(sys.argv[1],os.O_WRONLY);os.write(f,b'nonowner direct IO');os.fsync(f);os.close(f)"),
                remote_privileged,
            )
            self.check("remote direct IO clears suid executable sgid", privileged.stat().st_mode & 0o7777 == 0o777)
            os.chmod(privileged, 0o6777)
            with open(remote_privileged, "wb") as handle:
                handle.write(b"root direct IO")
                handle.flush()
                os.fsync(handle.fileno())
            self.check("remote root CAP_FSETID preserves setid", privileged.stat().st_mode & 0o7777 == 0o6777)
            os.chmod(privileged, 0o2666)
            self.write_payload(remote_privileged, b"nonexec sgid")
            self.check("remote non executable sgid preserved", privileged.stat().st_mode & 0o7777 == 0o2666)

            for path in [home / "cross.bin", remote / "cross.bin"]:
                self.user(
                    (
                        "\ntry: os.open(sys.argv[1],os.O_RDONLY)\nexcept PermissionError: "
                        "pass\nelse: raise AssertionError('uid502 unexpectedly read "
                        "workspace')"
                    ),
                    path,
                    uid=502,
                    gid=502,
                )
            self.user(
                (
                    "\ntry: os.open(sys.argv[1],os.O_RDONLY)\nexcept "
                    "FileNotFoundError: pass\nelse: raise AssertionError('missing "
                    "file returned success')"
                ),
                remote / "missing",
            )
            for folder in [home, remote]:
                self.user("f=os.open(sys.argv[1],os.O_RDONLY|os.O_DIRECTORY);os.fsync(f);os.close(f)", folder)

            self.verify_paths(home, remote, "before")
            proof = home / "cross.bin"
            proof_stat = proof.stat()
            proof_identity = (
                proof_stat.st_dev,
                proof_stat.st_ino,
                proof_stat.st_uid,
                proof_stat.st_gid,
                proof_stat.st_mode & 0o7777,
                proof_stat.st_size,
            )
            registration_before = self.health("node-a")["checks"]["node_registration"]
            self.stop("node-b")
            self.stop("node-a")
            self.stop("meta")
            for name in ["meta", "node-a", "node-b"]:
                self.start(name)
            recovered = self.home_identity()
            self.check("restart preserves physical Home and epoch", recovered == physical_identity, recovered)
            self.check("restart restores the bind", (home.stat().st_dev, home.stat().st_ino) == recovered[1:])
            self.verify_paths(home, remote, "after")
            recovered_stat = proof.stat()
            self.check(
                "restart preserves proof inode ownership mode and size",
                (
                    recovered_stat.st_dev,
                    recovered_stat.st_ino,
                    recovered_stat.st_uid,
                    recovered_stat.st_gid,
                    recovered_stat.st_mode & 0o7777,
                    recovered_stat.st_size,
                )
                == proof_identity,
                proof_identity,
            )
            registration_after = self.health("node-a")["checks"]["node_registration"]
            self.check(
                "restart establishes a fresh higher registration epoch",
                registration_after["session_id"] != registration_before["session_id"]
                and registration_after["lease_epoch"] > registration_before["lease_epoch"],
                {"before": registration_before, "after": registration_after},
            )
            self.read_payload(home / "cross.bin", last_reverse)
            self.read_payload(remote / "cross.bin", last_reverse)
            self.user(
                ("os.unlink(sys.argv[1]);d=os.open(sys.argv[2],os.O_RDONLY|os.O_DIRECTORY);os.fsync(d);os.close(d)"),
                remote / "cross.bin",
                remote,
            )
            self.check("delete visible at bind", not (home / "cross.bin").exists())
            self.stop("node-b")
            self.stop("node-a")
            self.stop("meta")
            mountinfo = Path("/proc/self/mountinfo").read_text(encoding="utf-8")
            self.check(
                "normal unmount no owned mounts", not any(str(self.root) in line for line in mountinfo.splitlines())
            )
            self.write_json(
                "result.json",
                {
                    "status": "PASS",
                    "checks": len(self.checks),
                    "waits": self.receipts,
                    "limits": [
                        "one Linux VM with two Node processes over mTLS TCP",
                        "bind and remote functional checks",
                        "local-file Meta normal full-stop recovery only",
                        "no distributed-lock guarantee",
                        "no performance claim",
                    ],
                },
            )
        finally:
            for name in ["node-b", "node-a", "meta"]:
                if name in self.processes:
                    try:
                        self.stop(name)
                    except Exception as exc:  # keep cleanup best-effort evidence without masking the first failure
                        logging.error("cleanup retained %s: %r", name, exc)
            for log in self.logs:
                log.close()
            self.network.cleanup()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path.cwd(), help="target repository root; default: cwd")
    parser.add_argument(
        "--binary-dir", type=Path, required=True, help="directory containing target-built afs-meta and afs-node"
    )
    parser.add_argument(
        "--work-root", type=Path, required=True, help="fresh absolute work/evidence directory on Linux ext4"
    )
    parser.add_argument(
        "--keep-going",
        action="store_true",
        help="reserved for future multi-case drivers; current scenario remains fail-fast",
    )
    parser.add_argument("--verify-quota", action="store_true", help="Use a fresh ext4 prjquota volume for this test")
    parser.add_argument("--nfs", nargs=3, metavar=("WORKSPACE", "SOURCE", "VERSION"),
                        help="Also check this same workspace via a pre-provisioned kernel NFS mount")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    scenario = Scenario(args.repo.resolve(), args.binary_dir.resolve(), args.work_root.resolve(), args.keep_going)
    scenario.verify_quota = args.verify_quota
    scenario.nfs = args.nfs
    try:
        scenario.run()
    finally:
        scenario.network.cleanup()
    output = logging.Logger(__name__, level=logging.INFO)
    output.addHandler(logging.StreamHandler(sys.stdout))
    output.info("%s", scenario.root / "result.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
