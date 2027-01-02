"""Private mount-namespace worker. Only the invoking test session owns its children."""

from __future__ import annotations

import base64
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import re
import select
import signal
import shutil
import socket
import subprocess
import sys
import traceback


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


class LocalNetworks:
    """Test-only netns held by private children. No named namespaces or links in the parent network."""

    def __init__(self):
        self.keepers = {}
        self.roles = {}
        self.nsenter = shutil.which("nsenter")

    def enter(self, role):
        keeper = self.keepers[role]
        if keeper.poll() is not None:
            raise RuntimeError("network namespace exited: " + role)
        return [self.nsenter, "--net=/proc/%d/ns/net" % keeper.pid, "--"]

    def setup(self, roles):
        ip = shutil.which("ip")
        unshare = shutil.which("unshare")
        if not ip or not unshare or not self.nsenter:
            raise RuntimeError("local IP identities require ip, unshare and nsenter")
        addresses = {ipaddress.IPv4Address(spec[0]) for spec in roles.values()}
        if len(addresses) != len(roles) or any(a.is_loopback or a.is_unspecified for a in addresses):
            raise ValueError("expected distinct non-loopback local addresses")
        networks = {os.readlink("/proc/self/ns/net")}
        identities = {}

        def link(role, *args):
            subprocess.run(self.enter(role) + [ip, *args], check=True, timeout=10, stdout=subprocess.DEVNULL)

        for role in roles:
            keeper = subprocess.Popen(
                [unshare, "--net", "--", sys.executable, "-u", "-c",
                 r'import sys;sys.stdout.write("ready\n");sys.stdin.buffer.read()'],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            )
            self.keepers[role] = keeper
            readable, _, _ = select.select([keeper.stdout], [], [], 5)
            if not readable or keeper.stdout.readline() != b"ready\n":
                raise RuntimeError("failed to enter private role network: " + role)
            namespace = Path("/proc") / str(keeper.pid) / "ns"
            net = os.readlink(namespace / "net")
            mount = os.readlink(namespace / "mnt")
            if net in networks or mount != os.readlink("/proc/self/ns/mnt"):
                raise RuntimeError("role must have a private network and share the worker mount namespace")
            identities[role] = {"address": roles[role][0], "network_namespace": net, "mount_namespace": mount}
            networks.add(net)

        # The bridge and its veth ends live inside M, never in the VM or Pod network.
        link("M", "link", "add", "afsbr", "type", "bridge")
        for role, (address, _, _) in roles.items():
            link(role, "link", "set", "lo", "up")
            interface = "afsbr" if role == "M" else "eth0"
            if role != "M":
                port = "port" + role
                link("M", "link", "add", port, "type", "veth", "peer", "name", "eth0", "netns",
                     str(self.keepers[role].pid))
                link("M", "link", "set", port, "master", "afsbr")
                link("M", "link", "set", port, "up")
            link(role, "addr", "add", ipaddress.IPv4Interface(address).with_prefixlen, "dev", interface)
            link(role, "link", "set", interface, "up")
            link(role, "route", "add", "default", "dev", interface)
        self.roles = roles
        self.check_listeners()
        return identities

    def check_listeners(self):
        probe = ("import socket,sys\n"
                 "for ip,port in [(sys.argv[1],sys.argv[2]),('127.0.0.1',sys.argv[3])]:\n"
                 " with socket.socket() as sock:\n"
                 "  sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1);sock.bind((ip,int(port)))")
        for role, (ip, grpc, rest) in self.roles.items():
            subprocess.run(self.enter(role) + [sys.executable, "-c", probe, ip, str(grpc), str(rest)],
                           check=True, timeout=10)

    def close(self, errors):
        try:
            self.check_listeners()
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            errors.append("role listener check failed: " + str(exc))
        for role, process in self.keepers.items():
            process.stdin.close()
            process.stdout.close()
            try:
                if process.wait(timeout=5) != 0 and role in self.roles:
                    errors.append("role network exited abnormally: " + role)
            except subprocess.TimeoutExpired:
                errors.append("role network did not exit: " + role)
                process.kill()
                process.wait()
        self.keepers.clear()
        self.roles = {}


class Worker:
    def __init__(self):
        self.root = None
        self.processes = {}
        self.receipts = []
        self.listeners = []
        self.network = LocalNetworks()
        self.allow_meta = True
        self.mounts_before = {line.split()[0] for line in Path("/proc/self/mountinfo").read_text().splitlines()}

    def owned(self, value):
        path = Path(value)
        if self.root is None or not path.is_absolute() or not (path == self.root or self.root in path.parents):
            raise ValueError("path is outside this worker run")
        resolved, root = path.resolve(), self.root.resolve()
        if not (resolved == root or root in resolved.parents):
            raise ValueError("resolved path escapes this worker run")
        if ".." in path.parts:
            raise ValueError("parent traversal is forbidden")
        return path

    def inspect(self, req):
        parent = Path(req["base"])
        if not parent.is_absolute() or not parent.is_dir():
            raise ValueError("base must be an existing absolute Linux directory")
        tools = {
            name: shutil.which(name) for name in ("python3", "openssl", "findmnt", "fusermount3", "mount", "unshare")
        }
        findmnt = tools["findmnt"]
        if findmnt is None:
            raise ValueError("missing required worker tool: findmnt")
        fs = subprocess.check_output(
            [str(Path(findmnt).resolve()), "-n", "-o", "FSTYPE", "-T", str(parent)], text=True
        ).strip()
        for address, port in req.get("listeners", []):
            with socket.socket() as sock:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind((address, port))
        networks = self.network.setup(req["role_networks"]) if req.get("role_networks") else {}
        machine_path = Path('/etc/machine-id')
        machine = machine_path.read_text().strip() if machine_path.exists() else None
        dmi = Path("/sys/class/dmi/id/product_uuid")
        uuid = dmi.read_text().strip() if dmi.exists() else None
        return dict(
            system=platform.system(),
            kernel=platform.release(),
            machine=platform.machine(),
            uid=os.geteuid(),
            machine_id=machine,
            pod_uid=os.environ.get('AFS_TEST_POD_UID'),
            product_uuid=uuid,
            boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            filesystem=fs,
            free=shutil.disk_usage(parent).free,
            fuse=Path("/dev/fuse").exists(),
            tools=tools,
            mount_namespace=os.readlink("/proc/self/ns/mnt"),
            role_networks=networks,
            network_namespace=os.readlink("/proc/self/ns/net"),
            pid_namespace=os.readlink("/proc/self/ns/pid"),
        )

    def command_argv(self, req):
        argv = req["argv"]
        if req.get("uid") is not None:
            drop = (
                "import os,sys;os.setgroups([]);os.setgid(int(sys.argv[2]));os.setuid"
                "(int(sys.argv[1]));os.execvpe(sys.argv[3],sys.argv[3:],os.environ)"
            )
            argv = ["python3", "-c", drop, str(req["uid"]), str(req["gid"])] + argv
        role = req.get("net_role") or req.get("role")
        if req.get("net_role") or role in self.network.keepers:
            return self.network.enter(role) + argv
        return argv

    def dispatch(self, req):
        action = req["action"]
        if action == "inspect":
            return self.inspect(req)
        if action == "initialize":
            root = Path(req["root"])
            if not root.is_absolute() or ".." in root.parts or len(root.parts) < 4:
                raise ValueError("unsafe run directory")
            root.mkdir(parents=True, exist_ok=False, mode=0o755)
            self.root = root
            (root / ".afs-test-owner").write_text(req["token"])
            return {"root": str(root)}
        if action == "put":
            p = self.owned(req["path"])
            p.parent.mkdir(parents=True, exist_ok=True)
            with p.open("ab" if req.get("append") else "wb") as output:
                output.write(base64.b64decode(req["data"], validate=True))
            os.chmod(p, req.get("mode", 0o600))
            return {"size": p.stat().st_size}
        if action == "hash":
            p = self.owned(req["path"])
            return {"sha256": digest(p), "size": p.stat().st_size}
        if action == "command":
            env = os.environ.copy()
            env.update(req.get("env", {}))
            argv = self.command_argv(req)
            p = subprocess.run(
                argv,
                input=req.get("stdin"),
                text=True,
                capture_output=True,
                env=env,
                timeout=req.get("timeout", 30),
                check=False,
            )
            return {"returncode": p.returncode, "stdout": p.stdout, "stderr": p.stderr}
        if action == "parallel":
            from concurrent.futures import ThreadPoolExecutor

            if not 1 <= len(req["requests"]) <= 8:
                raise ValueError("parallel commands must have 1..8 bounded entries")
            if any(item["action"] != "command" for item in req["requests"]):
                raise ValueError("parallel is restricted to bounded commands")
            with ThreadPoolExecutor(max_workers=len(req["requests"])) as pool:
                return list(pool.map(self.dispatch, req["requests"]))
        if action == "helper_start":
            name = req["name"]
            if not re.fullmatch(r"[a-z][a-z0-9-]{0,31}", name):
                raise ValueError("invalid helper name")
            return self.dispatch(dict(req, action="start", role="H:" + name))
        if action == "stop_helpers":
            waits, errors = [], []
            for role in list(self.processes):
                if role.startswith("H:"):
                    try:
                        waits.append(self.stop(role, req.get("timeout", 30)))
                    except Exception as exc:
                        errors.append(str(exc))
            return {"status": "FAIL" if errors else "PASS", "waits": waits, "errors": errors}
        if action == "start":
            role = req["role"]
            if role in self.processes:
                raise ValueError("role already running")
            log = self.owned(req["log"])
            log.parent.mkdir(parents=True, exist_ok=True)
            with log.open("ab") as stream:
                proc = subprocess.Popen(
                    self.command_argv(req), stdout=stream, stderr=stream,
                    env={**os.environ, **req.get("env", {})}, start_new_session=True,
                )
            self.processes[role] = proc
            if role not in self.network.keepers:
                self.listeners.extend(req.get("listeners", []))
            return {"pid": proc.pid, "role": role}
        if action in ("stop", "wait"):
            return self.stop(req["role"], req.get("timeout", 30), terminate=action == "stop")
        if action == "status":
            return {role: {"pid": proc.pid, "returncode": proc.poll()} for role, proc in self.processes.items()}
        if action == "snapshot":
            mounts = [
                line
                for line in Path("/proc/self/mountinfo").read_text().splitlines()
                if line.split()[0] not in self.mounts_before
            ]
            return {"processes": self.dispatch({"action": "status"}), "mounts": mounts, "waits": self.receipts}
        if action == "collect":
            result = {}
            for path in self.root.glob("*.log"):
                size = path.stat().st_size
                with path.open("rb") as stream:
                    stream.seek(max(0, size - 4 * 1024 * 1024))
                    result[path.name] = {"data": base64.b64encode(stream.read()).decode(), "original_bytes": size}
            return result
        if action == "cleanup":
            self.allow_meta = req.get("allow_meta", self.allow_meta)
            return self.cleanup()
        raise ValueError("unknown worker action: " + str(action))

    def stop(self, role, timeout=30, terminate=True):
        proc = self.processes.get(role)
        if proc is None:
            return {"role": role, "not_started": True}
        if terminate and proc.poll() is None:
            proc.terminate()
        try:
            code = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            record = {"role": role, "pid": proc.pid, "timeout": True}
            self.receipts.append(record)
            raise RuntimeError("normal stop timed out: " + role)
        record = {"role": role, "pid": proc.pid, "wait_status": code}
        cancelled_helper = role.startswith("H:") and terminate and code == -signal.SIGTERM
        if cancelled_helper:
            record["cancelled_helper"] = True
        self.receipts.append(record)
        del self.processes[role]
        if code != 0 and not cancelled_helper:
            raise RuntimeError("product did not exit normally: " + repr(record))
        return record

    def cleanup(self):
        errors = []
        for role in list(self.processes):
            if role.startswith("H:"):
                try:
                    self.stop(role)
                except Exception as exc:
                    errors.append(str(exc))
        for role in list(self.processes):
            if role == "M":
                continue
            try:
                self.stop(role)
            except Exception as exc:
                errors.append(str(exc))
        if self.allow_meta and not any(role != "M" for role in self.processes):
            try:
                self.stop("M")
            except Exception as exc:
                errors.append(str(exc))
        snap = self.dispatch({"action": "snapshot"})
        if snap["processes"] or snap["mounts"]:
            errors.append("owned processes or mounts remain")
        for host, port in set(tuple(pair) for pair in self.listeners):
            try:
                with socket.socket() as sock:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    sock.bind((host, port))
            except OSError as exc:
                errors.append(f"listener remains at {host}:{port}: {exc}")
        self.network.close(errors)
        return dict(snap, errors=errors, status="FAIL" if errors else "PASS")


def reply(record):
    sys.stdout.writelines((json.dumps(record), "\n"))
    sys.stdout.flush()


def main():
    worker = Worker()
    reply({"ready": True, "protocol": 1})
    try:
        for line in sys.stdin:
            request = None
            try:
                request = json.loads(line)
                value = worker.dispatch(request)
                reply({"id": request.get("id"), "ok": True, "value": value})
            except Exception as exc:
                reply({
                    "id": request.get("id") if isinstance(request, dict) else None,
                    "ok": False,
                    "error": f"{type(exc).__name__}: {exc}",
                    "traceback": traceback.format_exc(),
                })
    finally:
        if worker.processes or worker.network.keepers:
            worker.cleanup()


if __name__ == "__main__":
    main()
