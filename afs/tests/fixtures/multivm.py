"""Shared product fixture: role operations are identical on local and SSH guests."""

from __future__ import annotations

import base64
import hashlib
import ipaddress
import json
import os
from pathlib import Path
from posixpath import join as remote_join
import re
import subprocess
import shutil
import time
import uuid

from fixtures import singlevm, ssh, namespaces, kubernetes, docker
from fixtures.common import (
    Blocked, DfsProfile, HERE, is_single_host, needs_reader_c, performance_parameters, sha256, write_json,
)
from tools import benchlib

ROLES = ("M", "A", "B", "C", "D", "E")
NAMES = {"M": "meta", "A": "node-a", "B": "node-b", "C": "node-c", "D": "node-d", "E": "node-e"}
# R16: run the suites with Meta on a shared-service log. The variable holds
# the Meta store TOML lines; "{unique}" becomes a fresh token per generated
# Meta config, so each case starts on an empty key prefix.
META_STORE_ENV = "AFS_E2E_META_STORE_TOML"


def meta_store_config():
    template = os.environ.get(META_STORE_ENV)
    if not template:
        return 'meta_store = "local-file"\n'
    return template.replace("\\n", "\n").replace("{unique}", uuid.uuid4().hex).rstrip("\n") + "\n"


def verify_hybrid(infos):
    """Roles span at least two kernels; roles sharing a kernel keep distinct namespaces.

    Each kernel (boot) must report one machine identity, and different kernels must be
    distinguishable by machine-id or product UUID, as for multivm guests.
    """
    kernels = {}
    for info in infos.values():
        kernels.setdefault(info["boot_id"], []).append(info)
    if len(kernels) < 2:
        raise Blocked("hybrid topology needs roles on at least two Linux kernels; use namespaces for one")
    machines = []
    for members in kernels.values():
        identity = {(v["machine_id"], v["product_uuid"]) for v in members}
        if len(identity) != 1:
            raise Blocked("one kernel reported different machine identities")
        machines.append(identity.pop())
        for field in ("network_namespace", "pid_namespace", "mount_namespace"):
            if len({v[field] for v in members}) != len(members):
                raise Blocked("role namespace isolation is missing on a shared kernel: " + field)
    ids = [m for m, _ in machines]
    uuids = [u for _, u in machines]
    if not ((all(ids) and len(set(ids)) == len(ids)) or (all(uuids) and len(set(uuids)) == len(uuids))):
        raise Blocked("independent kernels are ambiguous; duplicate clone machine-id needs distinct VM UUIDs")


def is_bench(case):
    return any(t.startswith("bench-") for t in case.tags)


def bench_fanout_readers(case, config):
    """Reader roles of a bench fan-out case (bench.readers, default B and C); None for other cases."""
    if is_bench(case) and case.id.endswith(".many_readers"):
        return benchlib.parameters(config).reader_roles
    return None


def case_node_count(case, config):
    """Nodes a case cluster starts (Cluster.roles without Meta)."""
    readers = bench_fanout_readers(case, config)
    if readers is not None:
        return 1 + len(readers)
    three = needs_reader_c(case, config["kind"], config.get("topology")) or (
        case.profile is not None and case.profile.node_count == 3)
    return 3 if three else 2


def require_replica_nodes(case, config):
    """Declared bench replica copies must each find a distinct Node in this case's cluster."""
    settings = benchlib.replication_settings(benchlib.parameters(config).replication)
    nodes = case_node_count(case, config)
    if settings and settings["dfs_desired_copies"] > nodes:
        raise Blocked("%s starts %d Nodes; bench dfs_desired_copies=%d needs as many distinct Nodes" % (
            case.id, nodes, settings["dfs_desired_copies"]))


def validate(config, cases):
    if config.get("kind") not in ("singlevm", "multivm", "namespaces", "hybrid", "kubernetes", "docker"):
        raise ValueError("kind must be singlevm, namespaces, multivm, hybrid, kubernetes or docker")
    for field in ("uid", "gid", "other_uid", "other_gid"):
        if not isinstance(config.get(field), int) or config[field] <= 0:
            raise ValueError("explicit positive numeric identity required: " + field)
    if config["uid"] == config["other_uid"]:
        raise ValueError("owner and other UID must differ")
    roles = config.get("roles", {})
    hosts = config.get("hosts", {})
    needed = set("MAB")
    for case in cases:
        readers = bench_fanout_readers(case, config)
        if readers is not None:
            needed.update(readers)
        elif needs_reader_c(case, config["kind"], config.get("topology")):
            needed.add("C")
    for case in cases:
        if not isinstance(case.observe_cache, bool) or (case.observe_cache and case.mode != "dfs"):
            raise ValueError("cache-open observation is a boolean DFS-only test option")
        if case.profile is not None and (case.mode != "dfs" or not isinstance(case.profile, DfsProfile)):
            raise ValueError("typed DFS profiles belong only to DFS cases")
        if case.purpose not in ("functional", "performance"):
            raise ValueError("unknown case purpose")
        if case.purpose == "performance":
            if is_bench(case):
                require_replica_nodes(case, config)
            else:
                performance_parameters(config)
        if case.profile is not None and case.profile.node_count == 3:
            needed.add("C")
    if not needed <= set(roles):
        raise Blocked("selected cases require roles: " + ",".join(sorted(needed)))
    for role, item in roles.items():
        if role not in ROLES or item.get("host") not in hosts:
            raise ValueError("unknown role or host: " + str(role))
        address = ipaddress.ip_address(item["address"])
        if address.version != 4 or address.is_unspecified:
            raise ValueError("this fixture requires concrete IPv4 role addresses")
        for port in (
            item.get("grpc_port", 26400 if role == "M" else 26500),
            item.get("rest_port", 26401 if role == "M" else 26501),
        ):
            if not isinstance(port, int) or not 1 <= port <= 65535:
                raise ValueError("role ports must be integer 1..65535")
    for name, host in hosts.items():
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", name):
            raise ValueError("unsafe host ID")
        if host.get("transport") not in ("local", "ssh", "exec", "kubernetes", "docker"):
            raise ValueError("unknown transport on " + name)
        if config['kind'] == 'kubernetes' and host.get('transport') != 'kubernetes':
            raise ValueError('Kubernetes topology requires Kubernetes role transport')
        if config['kind'] == 'docker' and host.get('transport') != 'docker':
            raise ValueError('Docker topology requires immutable Docker role transport')
        base = Path(host.get("base", ""))
        if (
            not base.is_absolute()
            or ".." in base.parts
            or str(base) == "/"
            or any(c in str(base) for c in ("\n", "\r", '"', "\\"))
        ):
            raise ValueError("host base must be a dedicated existing absolute directory")
        if "artifact_dir" in host:
            staged = host["artifact_dir"]
            if not isinstance(staged, str):
                raise ValueError("artifact_dir must be an absolute directory on that host")
            staged_path = Path(staged)
            if not staged_path.is_absolute() or ".." in staged_path.parts or any(c in staged for c in ("\n", "\r")):
                raise ValueError("artifact_dir must be an absolute directory on that host")
    if config["kind"] in ("kubernetes", "docker") and config.get("topology", "cluster") not in ("local", "cluster"):
        raise ValueError("container topology must be local or cluster")
    selected_hosts = [roles[r]["host"] for r in needed]
    if is_single_host(config) and config["kind"] in ("kubernetes", "docker"):
        addresses = {ipaddress.ip_address(roles[r]["address"]) for r in needed}
        if len(set(selected_hosts)) != 1 or len(addresses) != len(needed) or any(ip.is_loopback for ip in addresses):
            raise Blocked("local cases need one worker and distinct non-loopback role addresses")
        if any(any(t.startswith("cluster-") for t in c.tags) for c in cases):
            raise Blocked("single-Pod topology cannot establish cross-Pod evidence")
    elif config["kind"] in ("multivm", "namespaces", "hybrid", "kubernetes", "docker"):
        if len(set(selected_hosts)) != len(needed):
            raise Blocked("multivm requires a distinct guest for every selected role")
        if any(any(t.startswith("local-") for t in c.tags) for c in cases):
            raise Blocked("local-basic requires one VM, including the two-mount Rust contract")
    else:
        if len(set(selected_hosts)) != 1 or any(
            any(t.startswith(("multivm-", "cluster-")) for t in c.tags) for c in cases
        ):
            raise Blocked("singlevm cannot establish multivm evidence")
    return sorted(set(selected_hosts))


class Cluster:
    def __init__(self, config, binary_dir, output, case, root_token, *, owner_bind_backing="workspace"):
        self.config = config
        self.binary_dir = Path(binary_dir)
        self.output = Path(output)
        self.case = case
        self.mode = case.mode
        self.token = root_token
        self.channels = {}
        self.roots = {}
        self.evidence = []
        self.started = False
        self.roles = ["M", "A", "B"]
        readers = bench_fanout_readers(case, config)
        if readers is not None:
            self.roles = ["M", "A", *readers]
        elif (needs_reader_c(case, config["kind"], config.get("topology"))
                or (case.profile is not None and case.profile.node_count == 3)):
            self.roles.append("C")
        if self.mode == "ownerfs":
            self.roles = ["M", "A", "B"]
        self.local_network = is_single_host(config) and "local-fault" not in case.tags
        self.uid = config["uid"]
        self.gid = config["gid"]
        self.bind = False
        self.owner_bind_backing = owner_bind_backing
        self.helpers = {}
        self.effective = {}
        self.memory_mounts = {}
        # One Meta store per cluster: regenerated configs and Meta restarts
        # within a case keep the same log (and key prefix).
        self.meta_store_toml = meta_store_config()

    def record(self, name, value):
        self.evidence.append({"check": name, "value": value})
        write_json(self.output / "checks.json", self.evidence)
        return value

    def channel(self, role):
        return self.channels[self.config["roles"][role]["host"]]

    def root(self, role):
        return self.roots[self.config["roles"][role]["host"]]

    def role_dir(self, role):
        return self.root(role) + "/" + NAMES[role]

    def address(self, role):
        address = self.config["roles"][role]["address"]
        # Pre-IP-identity singlevm inventories used one 127.x address per role.
        if self.local_network and ipaddress.ip_address(address).is_loopback:
            return f"198.18.0.{ROLES.index(role) + 1}"
        return address

    def node_id(self, role):
        return "node-" + self.address(role).replace(".", "-")

    def ports(self, role):
        entry = self.config["roles"][role]
        return entry.get("grpc_port", 26400 if role == "M" else 26500), entry.get(
            "rest_port", 26401 if role == "M" else 26501
        )

    def command(self, role, argv, *, uid=None, gid=None, env=None, timeout=30, stdin=None, check=True):
        value = self.channel(role).call(
            "command", argv=[str(a) for a in argv], uid=uid, gid=gid, env=env or {}, timeout=timeout, stdin=stdin,
            net_role=role if self.local_network else None,
        )
        if check and value["returncode"] != 0:
            raise AssertionError(f"{role}: command failed: {value}")
        return value

    def python(self, role, code, *args, owner=True, check=True, stdin=None, timeout=30):
        return self.command(
            role,
            ["python3", "-c", "import os,sys,json,hashlib,errno,stat\n" + code, *args],
            uid=self.uid if owner else None,
            gid=self.gid if owner else None,
            check=check,
            stdin=stdin,
            timeout=timeout,
        )

    def spawn_python(self, role, name, code, *args):
        """Own the probe before it can retain a FUSE FD or wait for fault recovery."""
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,31}", name) or name in self.helpers:
            raise ValueError("invalid or duplicate helper name")
        directory = self.role_dir(role) + "/helper-" + name
        self.python(
            role,
            'os.mkdir(sys.argv[1],0o700);os.chown(sys.argv[1],int(sys.argv[2]),int(sys.argv[3]))',
            directory, self.uid, self.gid, owner=False,
        )
        value = self.channel(role).call(
            "helper_start", name=name, net_role=role if self.local_network else None,
            argv=["python3", "-c", "import os,sys,json,hashlib,errno,stat\n" + code, directory, *map(str, args)],
            log=self.root(role) + "/helper-" + name + ".log", uid=self.uid, gid=self.gid,
        )
        self.helpers[name] = (role, directory)
        return self.record("helper.start." + name, value)

    def helper_signal(self, name, signal_name, value):
        role, directory = self.helpers[name]
        if not re.fullmatch(r"[a-z][a-z0-9-]*", signal_name):
            raise ValueError("invalid helper signal")
        path = directory + "/" + signal_name + ".json"
        value = self.channel(role).call(
            "put", path=path + ".pending",
            data=base64.b64encode(json.dumps(value).encode()).decode(), mode=0o644,
        )
        self.python(role, "os.replace(sys.argv[1],sys.argv[2])", path + ".pending", path, owner=False)
        return value

    def await_helper_signal(self, name, signal_name, timeout=60):
        role, directory = self.helpers[name]
        if not re.fullmatch(r"[a-z][a-z0-9-]*", signal_name):
            raise ValueError("invalid helper signal")
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            result = self.python(
                role, 'from pathlib import Path\np=Path(sys.argv[1]);print(p.read_text() if p.exists() else "null")',
                directory + "/" + signal_name + ".json",
            )
            value = json.loads(result["stdout"])
            if value is not None:
                return self.record("helper.signal." + name + "." + signal_name, value)
            state = self.channel(role).call("status").get("H:" + name)
            if state is None or state["returncode"] is not None:
                raise AssertionError("helper exited before signal: " + repr(state))
            time.sleep(0.1)
        raise TimeoutError("helper did not produce signal: " + signal_name)

    def wait_helper(self, name, timeout=60):
        role, _ = self.helpers[name]
        value = self.channel(role).call("wait", role="H:" + name, timeout=timeout)
        del self.helpers[name]
        return self.record("helper.wait." + name, value)

    def mount(self, role):
        return self.role_dir(role) + "/mount/" + self.mode

    def workspace(self, role):
        if self.mode == "ownerfs" and role == "A" and self.bind:
            return self.role_dir(role) + "/egress/workspace"
        return self.mount(role) + "/workspace"

    def connect(self):
        hosts = {self.config["roles"][r]["host"] for r in self.roles}
        infos = {}
        for host in sorted(hosts):
            cfg = self.config["hosts"][host]
            try:
                connector = {"local": singlevm.connect, "ssh": ssh.connect, "exec": namespaces.connect,
                             "kubernetes": kubernetes.connect, "docker": docker.connect}[
                    cfg["transport"]
                ]
                self.channels[host] = connector(cfg)
                listeners, role_networks = [], {}
                if self.local_network:
                    role_networks = {r: [self.address(r), *self.ports(r)] for r in self.roles}
                elif "local-fault" not in self.case.tags:
                    for role in self.roles:
                        if self.config["roles"][role]["host"] == host:
                            listeners.extend([self.address(role), port] for port in self.ports(role))
                info = self.channels[host].call("inspect", base=cfg["base"], listeners=listeners,
                                                role_networks=role_networks)
                if self.config['kind'] == 'kubernetes':
                    if info.get('pod_uid') != cfg['pod_uid']:
                        raise Blocked('worker Pod identity differs from the frozen Kubernetes role')
                    info['kubernetes'] = self.channels[host].kubernetes_identity
                if self.config['kind'] == 'docker':
                    info['docker'] = self.channels[host].docker_identity
            except (OSError, RuntimeError) as exc:
                raise Blocked("cannot establish selected worker prerequisites: " + str(exc)) from exc
            infos[host] = info
            if info["system"] != "Linux" or info["uid"] != 0 or not info["fuse"] or info["filesystem"] != "ext4":
                raise Blocked("Linux root, FUSE device and native ext4 required: " + repr(info))
            if info["free"] < 1024**3 or not all(info["tools"].values()):
                raise Blocked("insufficient space or missing tools: " + repr(info))
        if self.config["kind"] == "multivm":
            ids = [v["machine_id"] for v in infos.values()]
            uuids = [v["product_uuid"] for v in infos.values()]
            boots = [v["boot_id"] for v in infos.values()]
            distinct_boots = len(set(boots)) == len(boots)
            distinct_ids = all(ids) and len(set(ids)) == len(ids)
            distinct_uuids = all(uuids) and len(set(uuids)) == len(uuids)
            if not distinct_boots or not (distinct_ids or distinct_uuids):
                raise Blocked(
                    "independent guest identities are ambiguous; duplicate clone machine-id needs distinct VM UUIDs"
                )
        if self.config["kind"] == "hybrid":
            verify_hybrid(infos)
        if self.config["kind"] in ("namespaces", "docker"):
            if len({v["boot_id"] for v in infos.values()}) != 1:
                raise Blocked("namespaces topology must remain inside one actual Linux kernel/VM")
            for field in ("network_namespace", "pid_namespace", "mount_namespace"):
                if len({v[field] for v in infos.values()}) != len(infos):
                    raise Blocked("role namespace isolation is missing: " + field)
        if self.config['kind'] == 'kubernetes':
            pod_ids = [v['kubernetes']['pod_uid'] for v in infos.values()]
            if len(set(pod_ids)) != len(infos):
                raise Blocked('distinct Kubernetes role Pod UIDs are required')
            if len({v['kubernetes']['namespace_uid'] for v in infos.values()}) != 1:
                raise Blocked('Kubernetes role namespace identity differs')
            for field in ('network_namespace', 'pid_namespace', 'mount_namespace'):
                if len({(v['boot_id'], v[field]) for v in infos.values()}) != len(infos):
                    raise Blocked('Kubernetes role namespace isolation is missing: ' + field)
        self.infos = infos
        write_json(
            self.output / "environment.json",
            {"kind": self.config["kind"], "topology": self.config.get("topology"),
             "hosts": infos, "roles": self.config["roles"], "mode": self.mode},
        )
        return infos

    def inputs(self, infos):
        binaries = ["afs-meta", "afs-node"] + (["fuse_contract"] if self.case.rust else [])
        for name in binaries:
            p = self.binary_dir / name
            if not p.is_file():
                raise Blocked("missing explicit test/product artifact: " + str(p))
            with p.open("rb") as stream:
                header = stream.read(20)
            if len(header) != 20 or header[:4] != b"\x7fELF" or header[4] != 2 or header[5] not in (1, 2):
                raise Blocked("Linux ELF required: " + str(p))
            machine = int.from_bytes(header[18:20], "little" if header[5] == 1 else "big")
            expected = {"aarch64": 183, "x86_64": 62}
            if any(expected.get(info["machine"]) != machine for info in infos.values()):
                raise Blocked("artifact/guest architecture mismatch: " + name)
        identity = {
            "binaries": {n: sha256(self.binary_dir / n) for n in binaries},
            "case": self.case.id,
            "kind": self.config["kind"],
            "scope": (
                "component measurement workload correctness; performance acceptance NOT_EVALUATED"
                if self.case.purpose == "performance"
                else "component integration, not ADX product or performance"
            ),
        }
        artifact_identity = self.binary_dir / "artifact-identity.json"
        if not artifact_identity.is_file():
            raise Blocked("artifact-identity.json is required with frozen product source and binary SHA identities")
        manifest = json.loads(artifact_identity.read_text())
        source_identity = manifest.get(
            "compiled_source_logical", manifest.get("source_input_sha256", manifest.get("commit", ""))
        )
        if not isinstance(source_identity, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", source_identity):
            raise Blocked("artifact identity needs an actual full commit or source input SHA256")
        for name in ("afs-meta", "afs-node"):
            if manifest.get("binaries", {}).get(name) != identity["binaries"][name]:
                raise Blocked("artifact manifest binary SHA mismatch: " + name)
        if self.case.rust and manifest.get("test_elf", {}).get("sha256") != identity["binaries"]["fuse_contract"]:
            raise Blocked("selected Rust test ELF SHA identity is missing or mismatched")
        identity["artifact_identity"] = manifest
        identity["artifact_manifest_sha256"] = sha256(artifact_identity)
        write_json(self.output / "identity.json", identity)
        return identity

    def place_binary(self, channel, host, name, destination):
        """Put one frozen binary at `destination` and return the SHA-256 of what landed there.

        With `artifact_dir` the host already holds the binaries (slow or distant controllers);
        the worker copies them locally. Otherwise they are streamed from `binary_dir`.
        """
        staged = host.get("artifact_dir")
        if staged is None:
            return channel.upload(self.binary_dir / name, destination, 0o755)
        copied = channel.call("command", argv=["install", "-D", "-m", "0755", remote_join(staged, name),
                                                destination], uid=None, gid=None, env={}, timeout=120, stdin=None)
        if copied["returncode"] != 0:
            raise Blocked("staged artifact could not be placed: " + name + ": " + copied["stderr"][-300:])
        return channel.call("hash", path=destination)["sha256"]

    def prepare(self, *, ownerfs_bind=True, start_peers=True):
        infos = self.connect()
        identity = self.inputs(infos)
        binaries = list(identity["binaries"])
        for host, ch in self.channels.items():
            root = (
                self.config["hosts"][host]["base"].rstrip("/")
                + "/"
                + self.token
                + "/"
                + hashlib.sha256(self.case.id.encode()).hexdigest()[:12]
            )
            if len((root + "/node-a/run/node.sock").encode()) >= 108:
                raise Blocked("host base is too long for Linux UNIX socket paths")
            self.roots[host] = root
            ch.call("initialize", root=root, token=self.token)
            for name in binaries:
                actual = self.place_binary(ch, self.config["hosts"][host], name, remote_join(root, "bin", name))
                if actual != identity["binaries"][name]:
                    raise Blocked("artifact changed during transfer: " + name)
        write_json(
            self.output / "environment.json",
            {
                "kind": self.config["kind"],
                "topology": self.config.get("topology"),
                "hosts": infos,
                "roots": self.roots,
                "roles": self.config["roles"],
                "mode": self.mode,
            },
        )
        # Local fault phases start their own Meta/Nodes in separate network
        # namespaces. A second cluster here would share a single TCP source IP.
        if "local-fault" in self.case.tags:
            return
        self._tls()
        self._configs()
        self.start("M")
        self.start("A")
        if self.mode == "ownerfs":
            self.python(
                "A",
                "os.mkdir(sys.argv[1],0o700);os.chown(sys.argv[1],int(sys.argv[2]),int(sys.argv[3]))",
                self.workspace("A"),
                self.uid,
                self.gid,
                owner=False,
            )
            if ownerfs_bind:
                self.stop("A")
                self.bind = True
                self._configs()
                self.start("A")
            if start_peers:
                self.start("B")
        else:
            self.python(
                "A",
                "os.mkdir(sys.argv[1],0o700);os.chown(sys.argv[1],int(sys.argv[2]),int(sys.argv[3]))",
                self.workspace("A"),
                self.uid,
                self.gid,
                owner=False,
            )
            if start_peers:
                for role in self.roles[2:]:
                    self.start(role)
        if start_peers:
            self.topology()
        else:
            self.topology(roles=("A",))
        self.started = True

    def _tls(self):
        tls = self.output / "private-tls"
        tls.mkdir(mode=0o700)
        openssl = shutil.which("openssl")
        if openssl is None:
            raise Blocked("missing required controller tool: openssl")
        openssl = str(Path(openssl).resolve())

        def run(*args):
            subprocess.run([openssl, *map(str, args)], check=True, capture_output=True, timeout=30)

        run(
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "2",
            "-subj",
            "/CN=afs-test-ca",
            "-keyout",
            tls / "ca.key",
            "-out",
            tls / "ca.pem",
        )
        sans = ",".join(["DNS:afs-meta"] + ["IP:" + self.address(r) for r in self.roles])
        for role in self.roles:
            name = NAMES[role]
            run(
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-subj",
                "/CN=" + ("afs-meta" if role == "M" else name),
                "-keyout",
                tls / (name + ".key"),
                "-out",
                tls / (name + ".csr"),
            )
            (tls / "extensions").write_text("subjectAltName=" + sans + "\nextendedKeyUsage=serverAuth,clientAuth\n")
            run(
                "x509",
                "-req",
                "-in",
                tls / (name + ".csr"),
                "-CA",
                tls / "ca.pem",
                "-CAkey",
                tls / "ca.key",
                "-CAcreateserial",
                "-days",
                "2",
                "-extfile",
                tls / "extensions",
                "-out",
                tls / (name + ".pem"),
            )
        for host, ch in self.channels.items():
            for p in tls.glob("*"):
                if p.suffix == ".pem" or (
                    p.suffix == ".key"
                    and any(p.stem == NAMES[r] and self.config["roles"][r]["host"] == host for r in self.roles)
                ):
                    ch.upload(p, self.roots[host] + "/tls/" + p.name, 0o600 if p.suffix == ".key" else 0o644)

    def _configs(self):
        """Write each role's configuration and record the effective settings."""
        log_level = "info" if self.case.observe_cache else "warn"
        for role in self.roles:
            root = self.root(role)
            data = self.role_dir(role)
            grpc, rest = self.ports(role)
            cert = root + "/tls/" + NAMES[role]
            cluster_nodes = json.dumps([self.address(r) for r in self.roles])
            common = (
                f'grpc_listen = "{self.address(role)}:{grpc}"\nrest_listen = "127.0.0.1:{rest}"\n'
                f'data_dir = "{data}/state"\nlog_level = "{log_level}"\ntrace_enabled = false\n'
                'auth_mode = "mtls"\n'
                f'tls_ca_certificate = "{root}/tls/ca.pem"\ntls_identity_certificate = "{cert}.pem"\n'
                f'tls_identity_private_key = "{cert}.key"\ntls_encryption_enabled = true\n'
                f"cluster_nodes = {cluster_nodes}\n"
            )
            replication = (benchlib.replication_settings(benchlib.parameters(self.config).replication)
                           if is_bench(self.case) else None)
            if role == "M":
                policy = self.case.profile or DfsProfile()
                placement = benchlib.replication_toml(replication) if replication else policy.meta_config()
                config = f'id = "{self.node_id(role)}"\nfs = "all"\n' + self.meta_store_toml + placement + common
            else:
                config = (
                    f'id = "{self.node_id(role)}"\nfs = "{self.mode}"\n'
                    f'meta_endpoint = "https://{self.address("M")}:{self.ports("M")[0]}"\n'
                    f'advertise_endpoint = "https://{self.address(role)}:{grpc}"\ndata_mode = "grpc"\n'
                    f'uds_path = "{data}/run/node.sock"\n{self.mode}_mount = "{self.mount(role)}"\n' + common
                )
                if self.case.profile is not None:
                    config += self.case.profile.node_config()
                if replication:
                    config += benchlib.replication_toml(replication)
                if is_bench(self.case):
                    config += benchlib.node_overrides_toml(
                        benchlib.parameters(self.config).overrides_for(role), remote_join(data, "peer-cache"))
                if role == "A" and self.mode == "ownerfs" and self.bind:
                    config += (
                        "\nexperimental_ownerfs_workspace_bind = true\nownerfs_workspace_egress_root = "
                        + json.dumps(data + "/egress")
                        + '\n[ownerfs_workspace_bind]\nworkspace = "workspace"\n'
                    )
            path = data + "/config.toml"
            (self.output / ("config-" + role + ("-bind" if self.bind else "") + ".toml")).write_text(config)
            self.channel(role).call("put", path=path, data=base64.b64encode(config.encode()).decode(), mode=0o600)
            self.python(
                role,
                "from pathlib import Path\nfor x in sys.argv[1:]:Path(x).mkdir(parents=True,exist_ok=True)",
                data + "/state",
                data + "/run",
                data + "/egress",
                self.mount(role) if role != "M" else data + "/mount",
                owner=False,
            )
            if role != "M" and is_bench(self.case):
                self.prepare_bench_node(role, data)
            effective = self.command(
                role, [root + "/bin/afs-" + ("meta" if role == "M" else "node"), "--config", path, "--print-config"]
            )
            self.effective[role] = self.record("config.effective." + role, json.loads(effective["stdout"]))
            if replication:
                mismatches = benchlib.effective_mismatches(self.effective[role], replication)
                self.record("bench.replication." + role, {"declared": replication, "mismatches": mismatches})
                if mismatches:
                    raise AssertionError("bench replica settings not in effect on %s: %r" % (role, mismatches))
            if role != "M" and is_bench(self.case):
                declared = benchlib.parameters(self.config).overrides_for(role)
                mismatches = benchlib.effective_mismatches(self.effective[role], declared)
                inert = benchlib.parameters(self.config).inert_overrides(role)
                self.record("bench.node_overrides." + role, dict(
                    {"declared": declared, "mismatches": mismatches}, **({"inert": inert} if inert else {})))
                if mismatches:
                    raise AssertionError("bench node overrides not in effect on %s: %r" % (role, mismatches))

    # Configuration-only entry point for runner tests.
    write_configs = _configs

    def prepare_bench_node(self, role, data):
        """Peer-cache directory for declared overrides; memory backend tmpfs on the Node's state dir.

        With a memory backend the peer cache follows it onto its own tmpfs (capacity plus 64 MiB for
        its catalog), so cached peer bodies are not on ext4 while chunks are in memory. The tmpfs mounts
        live in the worker's private mount namespace and are charged to the role's cgroup; they are
        unmounted after the Nodes stop (unmount_memory_backends) and before worker cleanup.
        """
        params = benchlib.parameters(self.config)
        overrides = params.overrides_for(role)
        if any(k.startswith("dfs_peer_cache.") for k in overrides):
            peer_cache = remote_join(data, "peer-cache")
            self.python(role, "os.makedirs(sys.argv[1],0o700,exist_ok=True)", peer_cache, owner=False)
            if params.backend == "memory":
                self.mount_memory(role, peer_cache, overrides["dfs_peer_cache.capacity_bytes"] + 64 * 1024**2,
                                  "afs-bench-peer-cache")
        if params.backend == "memory":
            self.mount_memory(role, remote_join(data, "state"), params.memory_backend_bytes, "afs-bench-memory")

    def mount_memory(self, role, path, size, source):
        if path in self.memory_mounts:
            return
        self.command(role, ["mount", "-t", "tmpfs", "-o", "size=%d,mode=0700" % size, source, path])
        self.memory_mounts[path] = role
        fstype = self.command(role, ["findmnt", "-n", "-o", "FSTYPE", "--mountpoint", path])["stdout"].strip()
        if fstype != "tmpfs":
            raise AssertionError("memory backend is not tmpfs on %s: %r" % (role, fstype))
        leaf = path.rsplit("/", 1)[-1]
        self.record("bench.memory_backend." + role + ("" if leaf == "state" else "." + leaf),
                    {"path": path, "fstype": fstype, "size_bytes": size})

    def unmount_memory_backends(self, errors):
        for path, role in list(self.memory_mounts.items()):
            try:
                value = self.channel(role).call("command", argv=["umount", path], uid=None, gid=None, env={},
                                                timeout=30, stdin=None)
                if value["returncode"] != 0:
                    errors.append("%s: memory backend unmount failed: %s" % (role, value["stderr"][-300:]))
                    continue
                del self.memory_mounts[path]
            except Exception as exc:
                errors.append("%s: memory backend unmount unconfirmed: %s" % (role, exc))

    def health(self, role, path="/health"):
        code = ("import urllib.request\no=urllib.request.build_opener(urllib.request.ProxyHandler({}))\n"
                "with o.open(sys.argv[1],timeout=2) as r:print(r.read().decode())")
        response = self.python(
            role, code, "http://127.0.0.1:" + str(self.ports(role)[1]) + path, owner=False
        )
        return response["stdout"]

    def start(self, role):
        binary = self.root(role) + "/bin/afs-" + ("meta" if role == "M" else "node")
        listeners = [
            [self.address(role), self.ports(role)[0]],
            ["127.0.0.1", self.ports(role)[1]],
        ]
        self.channel(role).call(
            "start",
            role=role,
            argv=[binary, "--config", self.role_dir(role) + "/config.toml"],
            log=self.root(role) + "/" + role + ".log",
            listeners=listeners,
        )
        deadline = time.monotonic() + 45
        error = None
        while time.monotonic() < deadline:
            state = self.channel(role).call("status")[role]
            if state["returncode"] is not None:
                raise RuntimeError("product exited before ready: " + repr(state))
            try:
                health = json.loads(self.health(role))
                if health.get("status") == "ready" and health.get("ready", True) is not False:
                    return self.record("ready." + role, health)
            except (AssertionError, ValueError) as exc:
                error = str(exc)
            time.sleep(0.2)
        raise RuntimeError("readiness timed out: " + str(error))

    def stop(self, role):
        return self.record("stop." + role, self.channel(role).call("stop", role=role, timeout=35))

    def restart(self, roles):
        for role in reversed(roles):
            self.stop(role)
        for role in roles:
            self.start(role)

    def topology(self, *, roles=None):
        for role in self.roles[1:] if roles is None else roles:
            owner_bind = role == "A" and self.mode == "ownerfs" and self.bind
            path = self.workspace(role) if owner_bind else self.mount(role)
            try:
                value = self.command(role, ["findmnt", "-J", "--mountpoint", path, "-o",
                                            "TARGET,SOURCE,FSTYPE,ID,OPTIONS,PROPAGATION"])
            except AssertionError:
                if owner_bind:
                    try:
                        diagnostic = self.python(role, (HERE / 'bind_probe.py').read_text(), self.root(role),
                                                 self.token, owner=False, check=False)
                        self.record('ownerfs.bind_diagnostic', diagnostic)
                    except Exception as error:
                        self.record('ownerfs.bind_diagnostic', {'diagnostic_error': str(error)})
                raise
            mount = json.loads(value["stdout"])["filesystems"][0]
            if owner_bind:
                assert mount["fstype"] == "ext4", mount
                options = set(mount.get('options', '').split(','))
                assert {'nosuid', 'nodev'} <= options and mount.get('propagation') == 'private', (
                    'owner bind policy', mount
                )
                backing = self.python(
                    role,
                    (
                        "from pathlib import Path\np=Path(sys.argv[1]);a=os.stat(sys.argv[2]);"
                        "sources=list(p.glob(sys.argv[3])) if sys.argv[3] else "
                        "[d for d in p.iterdir() if d.is_dir() and not d.is_symlink() and d.samefile(sys.argv[2])];"
                        "assert len(sources)==1,sources;"
                        "b=sources[0].stat();assert "
                        "(a.st_dev,a.st_ino)==(b.st_dev,b.st_ino);print(sources[0])"
                    ),
                    self.role_dir(role) + "/state/ownerfs",
                    path,
                    self.owner_bind_backing or '',
                    owner=False,
                )
                if self.owner_bind_backing is None:
                    self.record('ownerfs.bind_backing.' + role, backing['stdout'].strip())
            else:
                assert mount["source"] == "afs-" + self.mode, mount
            self.record("topology." + role, mount)

    def path_visibility_limit(self, role):
        """Seconds a path-only query on `role` may lag another Node.

        The DFS kernel entry/attribute TTL from its effective config plus one second.
        """
        ttl_ms = self.effective.get(role, {}).get("dfs_kernel_cache_ttl_ms", 0) or 0
        return (ttl_ms + 1000) / 1000

    def poll_python(self, role, condition, *args, label, setup=""):
        """Poll a path-only `condition` on `role` until it holds or the path visibility limit passes.

        `condition` is a Python expression over `a`, the string arguments. On
        timeout it is asserted; the delay is recorded. Use only for path queries
        (exists, stat by path, listdir, permission checks at open); what a reader
        does after OPEN is asserted strictly.
        """
        limit = self.path_visibility_limit(role)
        code = (
            "import time\n" + setup + "\na=sys.argv[2:];t=time.monotonic();d=t+float(sys.argv[1])\n"
            "while not (" + condition + ") and time.monotonic()<d:time.sleep(0.02)\n"
            "assert (" + condition + ")\n"
            'print(json.dumps({"ms":round((time.monotonic()-t)*1000)}))'
        )
        value = self.python(role, code, str(limit), *args)
        result = {"role": role, "limit_s": limit, **json.loads(value["stdout"])}
        self.record("path_visibility." + label, result)
        return result

    def read(self, role, name, data):
        value = self.python(
            role,
            (
                'd=open(sys.argv[1],"rb").read();assert len(d)==int(sys.argv[2]);asse'
                'rt hashlib.sha256(d).hexdigest()==sys.argv[3];print(json.dumps({"byt'
                'es":len(d),"sha256":hashlib.sha256(d).hexdigest()}))'
            ),
            self.workspace(role) + "/" + name,
            len(data),
            hashlib.sha256(data).hexdigest(),
        )
        self.record("read." + role, json.loads(value["stdout"]))

    def write(self, role, name, data):
        self.python(
            role,
            'p=sys.argv[1];d=bytes.fromhex(sys.stdin.read());f=open(p,"wb");f.write(d);'
            'f.flush();os.fsync(f.fileno());f.close()',
            self.workspace(role) + "/" + name,
            stdin=data.hex(),
        )
        self.record("write." + role, {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})

    def cleanup(self):
        results = {}
        errors = []
        # Helper FDs must be retired before normal FUSE unmount, on every host.
        for host, ch in self.channels.items():
            try:
                helper_cleanup = ch.call("stop_helpers", timeout=35)
                if helper_cleanup["status"] != "PASS":
                    errors.extend(host + ": " + error for error in helper_cleanup["errors"])
            except Exception as exc:
                errors.append(host + ": helper cleanup unconfirmed: " + str(exc))
        # Stop all Nodes on all guests before stopping Meta, even after partial setup.
        for role in reversed(self.roles[1:]):
            if self.config["roles"][role]["host"] not in self.channels:
                continue
            try:
                self.channel(role).call("stop", role=role, timeout=35)
            except Exception as exc:
                errors.append(str(exc))
        nodes_confirmed_gone = True
        for ch in self.channels.values():
            try:
                if any(role in ch.call("status") for role in self.roles[1:]):
                    nodes_confirmed_gone = False
            except Exception as exc:
                nodes_confirmed_gone = False
                errors.append("cannot confirm Node exit: " + str(exc))
        if nodes_confirmed_gone:
            self.unmount_memory_backends(errors)
        for host, ch in self.channels.items():
            try:
                result = ch.call("cleanup", timeout=80, allow_meta=nodes_confirmed_gone)
                results[host] = result
                errors.extend(result["errors"])
                if host in self.roots:
                    for name, value in ch.call("collect").items():
                        (self.output / (host + "-" + name)).write_bytes(base64.b64decode(value["data"]))
            except Exception as exc:
                errors.append(host + ": cleanup unconfirmed: " + str(exc))
            try:
                ch.close()
            except Exception as exc:
                errors.append(str(exc))
        private = self.output / "private-tls"
        if not errors and private.is_dir():
            shutil.rmtree(private)
        write_json(self.output / "waits.json", {h: v["waits"] for h, v in results.items()})
        value = {"status": "FAIL" if errors else "PASS", "hosts": results, "errors": errors}
        write_json(self.output / "cleanup.json", value)
        return value
