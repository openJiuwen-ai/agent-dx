"""Single-executor StatefulSet rollout using Coordinator v3 and kubectl only.

StatefulSet templates belong to IaC. This tool never writes them. A dry-run
document is editable until its first apply seals plan_hash; journals are atomic
JSON snapshots. Uncertain DELETEs retain their original UID/RV preconditions;
abort restores only original Pods without an outstanding DELETE.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
from queue import Empty, Queue
from threading import Thread
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener, urlopen
import uuid


STATEFULSET = "adx-node"
CONTAINER = "runtime"
PREFIX = "/v1/node-upgrades"
PLAN_KINDS = {"apply-pod": "pod", "abort-pod": "pod", "apply-adxlet": "adxlet", "abort-adxlet": "adxlet"}
FETCH_BUDGET = 120
HELP = ("Creation parameters only create new plans; --plan/--proceed strictly use "
        "the frozen plan and never reread current kubeconfig or creation parameters.")


class RolloutError(Exception):
    """Safety check or recoverable control-plane failure; no later batch runs."""


class RemoteError(RolloutError):
    def __init__(self, status, code, message):
        super().__init__(f"HTTP {status} {code}: {message}")
        self.status = status
        self.code = code


def http(origin, method, path, body=None, *, timeout=660, use_proxy=True):
    request = Request(origin.rstrip("/") + path, method=method,
                      data=None if body is None else json.dumps(body).encode(),
                      headers={"Content-Type": "application/json"})
    try:
        open_request = urlopen if use_proxy else build_opener(ProxyHandler({})).open
        with open_request(request, timeout=timeout) as response:
            return json.load(response)
    except HTTPError as error:
        try:
            payload = json.load(error).get("error", {})
        except (ValueError, AttributeError):
            payload = {}
        raise RemoteError(error.code, payload.get("code", "Unknown"),
                          payload.get("message", str(error))) from error


def kubectl(args, *, context=None, namespace=None, text=False, timeout=120, allow_failed_json=False):
    command = ["kubectl"]
    if context:
        command += ["--context", context]
    if namespace:
        command += ["--namespace", namespace]
    result = subprocess.run(command + args, text=True,
                            capture_output=True, check=False, timeout=timeout)
    if result.returncode:
        if allow_failed_json:
            try:
                view = json.loads(result.stdout)
                if isinstance(view, dict) and view.get("status") == "failed" and view.get("error"):
                    return view
            except ValueError:
                pass
        raise RolloutError(f"kubectl failed: {result.stderr.strip()}")
    return result.stdout.strip() if text else json.loads(result.stdout)


@contextlib.contextmanager
def plan_lock(path):
    # The OS releases this lock on interruption. Never unlink a locked inode.
    with path.with_name(path.name + ".lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt
            lock.seek(0, os.SEEK_END)
            if lock.tell() == 0:
                lock.write(b"0")
                lock.flush()
            lock.seek(0)
            try:
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as error:
                raise RolloutError("another executor holds the plan lock") from error
        else:
            import fcntl
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                raise RolloutError("another executor holds the plan lock") from error
        try:
            yield
        finally:
            if os.name == "nt":
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def save(path, plan):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=path.name + ".", delete=False) as stream:
            temporary = Path(stream.name)
            json.dump(plan, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        if os.name != "nt":
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def plan_hash(plan):
    frozen = {key: value for key, value in plan.items() if key not in ("journal", "plan_hash")}
    if plan.get("kind") == "adxlet":
        frozen["node_identities"] = plan["journal"]["nodes"]
    return hashlib.sha256(json.dumps(frozen, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate_plan_hash(plan):
    if plan["plan_hash"] is not None and plan["plan_hash"] != plan_hash(plan):
        raise RolloutError("frozen plan_hash mismatch")
    if plan["plan_hash"] is None and plan["journal"]["phase"] != "planned":
        raise RolloutError("an active journal cannot be resealed")


def normalize_sha256(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", value):
        raise RolloutError("SHA-256 must contain exactly 64 hexadecimal digits")
    return value.lower()


def sha256_matches(actual, expected):
    try:
        return normalize_sha256(actual) == normalize_sha256(expected)
    except RolloutError:
        return False


def digest(image):
    match = re.fullmatch(r".+@sha256:(.+)", image)
    if not match:
        raise RolloutError("IaC must pin runtime image to @sha256:<64 hex digits>")
    return "@sha256:" + normalize_sha256(match[1])


def validate_binary_url(value):
    try:
        url = urlsplit(value) if isinstance(value, str) else None
        if url is None or url.scheme not in ("http", "https") or not url.hostname:
            raise ValueError("invalid artifact URL")
        if url.username is not None or url.password is not None or any(c.isspace() for c in value):
            raise ValueError("invalid artifact URL")
        # Accessing port also validates malformed ports without including the URL in errors.
        _ = url.port
    except ValueError as error:
        raise RolloutError("binary URL must be HTTP(S) with a hostname and no username/password") from error
    return value


def binary_source(args):
    local, url = args.binary, args.binary_url
    if bool(local) == bool(url):
        raise RolloutError("exactly one of --binary or --binary-url required for a new plan")
    reference = validate_binary_url(url) if url else local
    return {"binary_source": "url" if url else "local", "binary_ref": reference}


def binary_arguments(plan):
    source = plan.get("binary_source")
    reference = plan.get("binary_ref")
    if source not in ("local", "url") or not isinstance(reference, str) or not reference:
        raise RolloutError("invalid frozen binary source")
    if source == "url":
        validate_binary_url(reference)
    return ["--binary-url" if source == "url" else "--binary", reference]


def fetch_budget(plan):
    return FETCH_BUDGET if plan.get("binary_source") == "url" else 0


def container(items):
    matches = [item for item in items if item.get("name") == CONTAINER]
    if len(matches) != 1:
        raise RolloutError("exactly one runtime container required")
    return matches[0]


def template(sts):
    if sts["spec"]["updateStrategy"].get("type") != "OnDelete":
        raise RolloutError("adx-node StatefulSet must use OnDelete before rollout")
    image = container(sts["spec"]["template"]["spec"]["containers"])["image"]
    digest(image)
    revision = sts["status"].get("updateRevision")
    if not revision or not sts["metadata"].get("uid"):
        raise RolloutError("StatefulSet UID and status.updateRevision required")
    return image, revision


def kget(plan, resource, name=None):
    args = ["get", resource] + ([name] if name else []) + ["-o", "json"]
    return kubectl(args, context=plan["context"], namespace=plan["namespace"])


def kdelete_pod(plan, name, pod_uid, resource_version):
    # kubectl delete --raw drops stdin; proxy preserves kubeconfig auth and sends JSON preconditions.
    command = ["kubectl", "--context", plan["context"], "proxy", "--address=127.0.0.1", "--port=0"]
    proxy = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    startup = Queue()

    def read_startup():
        last_line = ""
        listening = False
        try:
            with proxy.stdout as stdout:
                for line in stdout:
                    if listening:
                        continue
                    match = re.fullmatch(r"Starting to serve on 127\.0\.0\.1:(\d+)", line.strip())
                    if match:
                        startup.put((match[1], ""))
                        listening = True
                    last_line = line.strip()
        except (OSError, UnicodeError) as error:
            last_line = str(error)
        if not listening:
            startup.put((None, last_line))

    try:
        Thread(target=read_startup, daemon=True).start()
        try:
            port, diagnostic = startup.get(timeout=10)
        except Empty:
            raise RolloutError("kubectl proxy startup timed out") from None
        if not port:
            raise RolloutError(f"kubectl proxy failed: {diagnostic or 'no listening address'}")
        origin = f"http://127.0.0.1:{port}"
        url = f"/api/v1/namespaces/{quote(plan['namespace'], safe='')}/pods/{quote(name, safe='')}"
        options = {"apiVersion": "v1", "kind": "DeleteOptions",
                   "preconditions": {"uid": pod_uid, "resourceVersion": resource_version}}
        return http(origin, "DELETE", url, options, use_proxy=False)
    finally:
        proxy.terminate()
        try:
            proxy.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proxy.kill()
            proxy.wait(timeout=5)


def check_template(plan):
    sts = kget(plan, "statefulset", STATEFULSET)
    image, revision = template(sts)
    if (sts["metadata"]["uid"] != plan["statefulset_uid"]
            or revision != plan["update_revision"] or image != plan["target_image"]):
        raise RolloutError("StatefulSet identity/template drift; refusing frozen-plan Pod deletion")


def check_pod(plan, pod, name):
    metadata = pod["metadata"]
    identified = metadata.get("name") == name and metadata.get("uid") and metadata.get("resourceVersion")
    if not identified or metadata.get("deletionTimestamp"):
        raise RolloutError(f"{name}: missing identity or terminating Pod")
    owners = [owner for owner in metadata.get("ownerReferences", []) if owner.get("controller")]
    expected = {"kind": "StatefulSet", "name": STATEFULSET, "uid": plan["statefulset_uid"]}
    if len(owners) != 1 or any(owners[0].get(key) != value for key, value in expected.items()):
        raise RolloutError(f"{name}: controller owner UID mismatch")


def discover_pods(plan, selected=None):
    pods = []
    for pod in kget(plan, "pods")["items"]:
        name = pod["metadata"]["name"]
        if not re.fullmatch(rf"{re.escape(STATEFULSET)}-[0-9]+", name):
            continue
        if selected is not None and name not in selected:
            continue
        check_pod(plan, pod, name)
        pods.append(pod)
    if selected is not None and selected != {pod["metadata"]["name"] for pod in pods}:
        raise RolloutError("--nodes must select existing adx-node Pods")
    return sorted(pods, key=lambda pod: int(pod["metadata"]["name"].rsplit("-", 1)[1]))


def inspect(plan, name, pod, *, previous_session=None):
    view = http(plan["coordinator"], "GET", f"{PREFIX}/nodes/{quote(name, safe='')}/inspect")
    if previous_session is not None and view.get("node_session_id") == previous_session:
        # The catalog can still refer to the known original session during registration.
        # It grants no authority for this new Pod and must not be bound or verified.
        return None
    known_session = view.get("unknown") is False and view.get("node_session_id")
    pod_matches = view.get("observed_pod_uid") == pod["metadata"]["uid"]
    if not known_session or view.get("protocol_version") != 3 or not pod_matches:
        raise RolloutError(f"{name}: unknown inspection, protocol or observed_pod_uid mismatch")
    return view


def capabilities(plan):
    view = http(plan["coordinator"], "GET", f"{PREFIX}/capabilities")
    if (view.get("version") != 2 or view.get("node_protocol_version") != 3
            or view.get("migrate_deferral") is not True):
        raise RolloutError("Coordinator capability v2 / node protocol v3 / migrate_deferral required")


def inspect_replacement(plan, name, pod, *, previous_session=None):
    try:
        return inspect(plan, name, pod, previous_session=previous_session)
    except RemoteError as error:
        if error.status not in (404, 409, 503, 504):
            raise
    except OSError:
        pass
    return None


def check_coordinator_origin(value):
    origin = urlsplit(value)
    if origin.scheme not in ("http", "https") or not origin.netloc:
        raise RolloutError("coordinator must be an HTTP(S) origin URL")
    if origin.query or origin.fragment or origin.path not in ("", "/"):
        raise RolloutError("coordinator must be an HTTP(S) origin URL")



def plan_connection(args):
    if not args.coordinator:
        raise RolloutError("--coordinator or ADX_COORDINATOR required for a new plan")
    check_coordinator_origin(args.coordinator)
    context = args.context or kubectl(["config", "current-context"], text=True)
    namespace = args.namespace
    if not namespace:
        config = kubectl(["config", "view", "--minify", "-o", "json"], context=context)
        namespace = config["contexts"][0]["context"].get("namespace", "default")
    return {"context": context, "namespace": namespace, "coordinator": args.coordinator.rstrip("/")}


def create_plan(args):
    plan = {**plan_connection(args), "statefulset": STATEFULSET, "container": CONTAINER}
    if args.disconnect_streams_after is not None:
        plan["disconnect_streams_after_seconds"] = args.disconnect_streams_after
    sts = kget(plan, "statefulset", STATEFULSET)
    image, revision = template(sts)
    controller_uid = sts["metadata"]["uid"]
    plan.update(statefulset_uid=controller_uid, target_image=image, update_revision=revision)
    pods = discover_pods(plan)
    if not pods:
        raise RolloutError("no adx-node ordinal Pods discovered")
    capabilities(plan)
    nodes = []
    for pod in pods:
        name = pod["metadata"]["name"]
        view = inspect(plan, name, pod)
        if view.get("guarded_resume") is not True:
            raise RolloutError(f"{name}: guarded_resume required for bounded capacity deferral")
        nodes.append({"node_id": name, "pod_uid": pod["metadata"]["uid"],
                      "node_session_id": view["node_session_id"]})
    names = [node["node_id"] for node in nodes]
    batches = batch_layout(names, args.batch_size)
    plan.update(task_id="rollout-" + uuid.uuid4().hex, epoch=1, nodes=nodes, batches=batches,
                confirm_after_batches=[1] if args.confirm else [], plan_hash=None,
                journal={"phase": "planned", "current_batch": 0, "confirmed_batches": [],
                         "nodes": {name: {"phase": "pending"} for name in names},
                         "operations": {}, "in_flight": {}, "waiting": None})
    return plan


def integer_in_range(value, lower, upper):
    return isinstance(value, int) and not isinstance(value, bool) and lower <= value <= upper


def batch_partition_matches(names, batches):
    flattened = [name for batch in batches for name in batch]
    return bool(names) and len(set(names)) == len(names) and sorted(flattened) == sorted(names)


def valid_confirmation_policy(plan):
    batches = plan["batches"]
    return all(batches) and all(integer_in_range(i, 1, len(batches)) for i in plan["confirm_after_batches"])


def canonical_ordinals(names):
    return all(re.fullmatch(r"adx-node-(0|[1-9][0-9]*)", name) for name in names)



def validate_rollout(plan, names):
    if plan.get("statefulset") != STATEFULSET:
        raise RolloutError("invalid frozen StatefulSet")
    fields = ["context", "namespace", "statefulset_uid", "container", "task_id"]
    if plan.get("kind") == "adxlet":
        fields += ["adxctl_bin", "config_path"]
    for field in fields:
        value = plan.get(field)
        if not isinstance(value, str) or not value.strip():
            raise RolloutError(f"invalid frozen {field}")
    check_coordinator_origin(plan["coordinator"])
    invalid_batches = (not batch_partition_matches(names, plan["batches"])
                       or not canonical_ordinals(names))
    if (invalid_batches or set(plan["journal"]["nodes"]) != set(names)
            or not valid_confirmation_policy(plan)):
        raise RolloutError("invalid batch partition or confirmation policy")
    validate_plan_hash(plan)


def validate_plan(plan):
    if plan.get("kind") == "adxlet":
        validate_adxlet_plan(plan)
        return
    if plan.get("kind") not in (None, "pod"):
        raise RolloutError("invalid frozen plan kind")
    valid_epoch = integer_in_range(plan["epoch"], 1, 2**64 - 1)
    if plan["container"] != CONTAINER or not valid_epoch:
        raise RolloutError("invalid frozen rollout identity")
    disconnect_after = plan.get("disconnect_streams_after_seconds")
    if disconnect_after is not None and not integer_in_range(disconnect_after, 0, 3600):
        raise RolloutError("disconnect_streams_after_seconds must be between 0 and 3600")
    digest(plan["target_image"])
    names = [node["node_id"] for node in plan["nodes"]]
    validate_rollout(plan, names)
    if len(plan["journal"]["in_flight"]) > 2:
        raise RolloutError("in_flight exceeds two operations")


def instances(plan, name):
    while True:
        rows, page, snapshot = [], 1, None
        while True:
            query = urlencode({"node_id": name, "page": page, "page_size": 1000})
            result = http(plan["coordinator"], "GET", f"/instance-manager/query-tenant-instances?{query}")
            version = (result["epoch"], result["revision"])
            if snapshot is not None and version != snapshot:
                break
            snapshot = version
            rows.extend(result["instanceInfos"])
            if page * 1000 >= result["count"]:
                return rows
            page += 1


def action(plan, path, key, name, action_name, *, check=True, **extra):
    journal = plan["journal"]
    pending = journal["operations"].get(key)
    if pending is not None and pending["done"]:
        return pending["result"]
    if pending is None:
        body = {"task_id": plan["task_id"], "epoch": plan["epoch"],
                "operation_id": uuid.uuid4().hex}
        if name is not None:
            binding = journal["nodes"][name].get("binding") or next(
                node for node in plan["nodes"] if node["node_id"] == name)
            body.update({k: binding[k] for k in ("node_id", "pod_uid", "node_session_id") if k in binding})
        body.update(extra)
        pending = {"body": body, "action": action_name, "done": False}
        journal["operations"][key] = pending
        save(path, plan)
    if check:
        check_template(plan)
    route = (f"{PREFIX}/tasks" if action_name == "begin" else
             f"{PREFIX}/tasks/{quote(plan['task_id'], safe='')}/{action_name}")
    timeout = (1260 + (plan.get("disconnect_streams_after_seconds") or 0)
               if action_name == "migrate" else 660)
    result = http(plan["coordinator"], "POST", route, pending["body"], timeout=timeout)
    pending.update(done=True, result=result)
    save(path, plan)
    return result


def emit(stream, text):
    stream.write(text + "\n")
    stream.flush()


def wait(plan, path, name, environments):
    plan["journal"]["waiting"] = {"node_id": name, "environments": environments}
    save(path, plan)
    emit(sys.stdout, f"Waiting on node {name}, Environments: {', '.join(environments) or 'replacement'}")
    time.sleep(2)


def migrate(plan, path, name, item):
    journal = plan["journal"]
    environment = item["instanceID"]
    operation = journal["in_flight"].get(environment)
    if operation is None:
        if len(journal["in_flight"]) >= 2:
            raise RolloutError("two unsettled migrations; refusing new operation")
        operation = uuid.uuid4().hex
        key = "migrate:" + operation
        binding = journal["nodes"][name].get("binding") or next(
            node for node in plan["nodes"] if node["node_id"] == name)
        body = {"task_id": plan["task_id"], "epoch": plan["epoch"],
                "operation_id": operation, "environment_id": environment,
                "defer_on_capacity": True,
                "expected_source_generation": item["generation"],
                "expected_source_revision": item["revision"]}
        body.update({k: binding[k] for k in ("node_id", "pod_uid", "node_session_id") if k in binding})
        # Persist in_flight index and full operation body in one atomic snapshot.
        journal["in_flight"][environment] = operation
        journal["operations"][key] = {"body": body, "action": "migrate", "done": False}
        save(path, plan)
    else:
        key = "migrate:" + operation
    try:
        result = action(plan, path, key, name, "migrate")
    except RemoteError as error:
        if error.status in (404, 409, 429):
            task = http(plan["coordinator"], "GET", f"{PREFIX}/tasks/{quote(plan['task_id'], safe='')}")
            if (task["task_id"] != plan["task_id"] or task["epoch"] != plan["epoch"]
                    or not isinstance(task["operations"], dict)):
                raise RolloutError("invalid Coordinator task receipt") from error
            if operation not in task["operations"]:
                # Only this definitively rejected request may be discarded; other outcomes remain unknown.
                body = journal["operations"][key]["body"]
                del journal["in_flight"][environment]
                del journal["operations"][key]
                save(path, plan)
                if error.status == 429:
                    wait(plan, path, name, [environment])
                    return True
                current = next((row for row in instances(plan, name) if row["instanceID"] == environment), None)
                if current is None or (current["generation"], current["revision"]) != (
                        body["expected_source_generation"], body["expected_source_revision"]):
                    return True
        if error.status in (429, 503, 504) or error.code in (
                "ResourceExhausted", "Unavailable", "DeadlineExceeded"):
            # Retain in_flight operation_id so busy idle-wait or capacity exhaustion replays safely.
            wait(plan, path, name, [environment])
            return False
        raise
    settled = ((result.get("outcome") == "deferred" and result.get("completed") is False)
               or (result.get("outcome") == "completed" and result.get("completed") is True))
    if not settled:
        # A 200 with unknown progress is not a settled receipt. Replay the action.
        journal["operations"][key]["done"] = False
        save(path, plan)
        raise RolloutError(f"{name}/{environment}: unresolved migration response")
    del journal["in_flight"][environment]
    save(path, plan)
    if result["outcome"] == "deferred":
        wait(plan, path, name, [environment])
        return False
    return True


def evacuate(plan, path, name):
    journal = plan["journal"]
    while True:
        check_template(plan)
        rows = instances(plan, name)
        by_id = {item["instanceID"]: item for item in rows}
        # Replay unsettled non-running (or vanished) operations first; a busy Running
        # operation keeps its slot while Paused Environments migrate in the second slot.
        replayed = False
        for environment, operation in list(journal["in_flight"].items()):
            body = journal["operations"]["migrate:" + operation]["body"]
            if body["node_id"] != name:
                raise RolloutError("unsettled migration belongs to another node")
            current = by_id.get(environment)
            if current is not None and current["status"].lower() == "running":
                continue
            item = current or {"instanceID": environment,
                               "generation": body["expected_source_generation"],
                               "revision": body["expected_source_revision"]}
            replayed = migrate(plan, path, name, item) or replayed
        if replayed:
            continue  # Re-scan from page 1 so migrated Environments are not re-dispatched.
        if not rows and not journal["in_flight"]:
            journal["waiting"] = None
            save(path, plan)
            return
        paused = [item for item in rows if item["status"].lower() == "paused"]
        moved = False
        for item in paused:
            if len(journal["in_flight"]) >= 2 and item["instanceID"] not in journal["in_flight"]:
                break
            moved = migrate(plan, path, name, item) or moved
        if moved:
            continue  # Rescan page 1 after migration, before touching Running work.
        running_in_flight = [env for env in journal["in_flight"] if env in by_id]
        if running_in_flight:
            migrate(plan, path, name, by_id[running_in_flight[0]])
            continue
        running = next((item for item in rows if item["status"].lower() == "running"), None)
        if running:
            migrate(plan, path, name, running)
        else:
            wait(plan, path, name, [item["instanceID"] for item in rows])


def pod_booting(pod):
    status = pod.get("status") or {}
    for entry in (status.get("initContainerStatuses") or []) + (status.get("containerStatuses") or []):
        waiting = entry.get("state", {}).get("waiting", {})
        reason = waiting.get("reason")
        if reason and reason not in ("ContainerCreating", "PodInitializing"):
            raise RolloutError(f"{pod['metadata']['name']}: {entry['name']} waiting: {reason}")
    if status.get("phase") in ("Failed", "Succeeded"):
        raise RolloutError(f"{pod['metadata']['name']}: Pod is {status['phase']}")
    statuses = status.get("containerStatuses")
    if not status.get("phase") or status["phase"] == "Pending" or not statuses:
        return True
    # A running isolated replacement is inspected before admission readiness can pass.
    return bool(container(statuses).get("state", {}).get("waiting"))


def running_version(plan, name, pod):
    expected = digest(plan["target_image"])
    declared = container(pod["spec"]["containers"])["image"]
    statuses = pod.get("status", {}).get("containerStatuses", [])
    runtime = container(statuses)
    actual = runtime.get("imageID", "unknown")
    revision = pod["metadata"].get("labels", {}).get("controller-revision-hash")
    target_matches = (declared == plan["target_image"] and revision == plan["update_revision"]
                      and expected in actual.lower())
    running = pod.get("status", {}).get("phase") == "Running" and "running" in runtime.get("state", {})
    if not target_matches or not running:
        raise RolloutError(f"{name}: target={plan['target_image']} actual={actual} not ready/mismatched")
    return actual


def quiesce(plan, path, key, name):
    result = action(plan, path, key, name, "quiesce")
    if (result.get("strict_empty") is not True or result.get("unknown") is not False
            or not result.get("permit_id")):
        raise RolloutError(f"{name}: no strict empty permit")
    return result["permit_id"]


def current_pod(plan, name):
    try:
        return kget(plan, "pod", name)
    except RolloutError as error:
        if getattr(error, "status", None) == 404 or "NotFound" in str(error):
            return None
        raise


def resolve_delete(plan, path, name):
    journal = plan["journal"]
    state = journal["nodes"][name]
    intent = state["pending_delete"]
    conflicted = False
    while True:
        pod = current_pod(plan, name)
        if (pod is None or pod["metadata"]["uid"] != intent["pod_uid"]
                or pod["metadata"].get("deletionTimestamp")):
            break  # Keep the server intent: replacement binding requires it.
        check_pod(plan, pod, name)
        rv = pod["metadata"]["resourceVersion"]
        if rv != intent["pod_resource_version"]:
            view = inspect(plan, name, pod)
            attempt = state.get("delete_attempt", 0)
            action(plan, path, f"{name}:revoke:{attempt}", name, "revoke-delete",
                   pod_uid=intent["pod_uid"], node_session_id=view["node_session_id"],
                   expected_delete_resource_version=intent["pod_resource_version"],
                   pod_resource_version=rv)
            # Publish cache invalidation and the new attempt together, even after lost replies.
            state.pop("pending_delete")
            for suffix in (":old-quiesce", ":delete-intent"):
                journal["operations"].pop(name + suffix, None)
            state.update(phase="evacuating", delete_attempt=attempt + 1)
            save(path, plan)
            return
        if conflicted:
            raise RolloutError(f"{name}: DELETE conflict unresolved; retaining original intent")
        check_template(plan)
        try:
            kdelete_pod(plan, name, intent["pod_uid"], intent["pod_resource_version"])
            break
        except RemoteError as error:
            if error.status == 404:
                break
            if error.status != 409:
                raise
            conflicted = True  # Re-GET before classifying a precondition conflict.
    state["phase"] = "replacement"
    save(path, plan)


def upgrade_node(plan, path, name):
    """Single-node adapter: replace one Pod and return actual version/readiness."""
    journal = plan["journal"]
    state = journal["nodes"][name]
    original = next(node for node in plan["nodes"] if node["node_id"] == name)
    if state["phase"] == "pending":
        pod = kget(plan, "pod", name)
        check_pod(plan, pod, name)
        view = inspect(plan, name, pod)
        if (pod["metadata"]["uid"] != original["pod_uid"]
                or view["node_session_id"] != original["node_session_id"]):
            raise RolloutError(f"{name}: frozen source identity changed")
        # prepare-node, not drain-node: the last source may migrate to verified peers.
        action(plan, path, name + ":prepare", name, "prepare-node")
        state["phase"] = "evacuating"
        save(path, plan)
    if state["phase"] == "evacuating":
        evacuate(plan, path, name)
        permit = quiesce(plan, path, name + ":old-quiesce", name)
        pod = kget(plan, "pod", name)
        check_pod(plan, pod, name)
        if pod["metadata"]["uid"] != original["pod_uid"]:
            raise RolloutError(f"{name}: original Pod UID changed before delete intent")
        state["pending_delete"] = {"pod_uid": original["pod_uid"],
                                   "pod_resource_version": pod["metadata"]["resourceVersion"],
                                   "permit_id": permit, "attempted": False}
        state["phase"] = "delete_pending"
        save(path, plan)
    if state["phase"] == "delete_pending":
        intent = state["pending_delete"]
        if not intent["attempted"]:
            action(plan, path, name + ":delete-intent", name, "quiesce", delete_intent=True,
                   permit_id=intent["permit_id"], pod_resource_version=intent["pod_resource_version"])
            intent["attempted"] = True
            save(path, plan)
        resolve_delete(plan, path, name)
        if state["phase"] == "evacuating":
            return upgrade_node(plan, path, name)
    if state["phase"] == "replacement":
        while True:
            check_template(plan)
            pod = current_pod(plan, name)
            if pod is None:
                wait(plan, path, name, [])
                continue
            if pod["metadata"]["uid"] == original["pod_uid"]:
                wait(plan, path, name, [])
                continue
            if pod["metadata"].get("deletionTimestamp"):
                wait(plan, path, name, [])
                continue
            check_pod(plan, pod, name)
            if pod_booting(pod):
                wait(plan, path, name, [])
                continue
            actual = running_version(plan, name, pod)
            view = inspect_replacement(plan, name, pod, previous_session=original["node_session_id"])
            if view is None:
                wait(plan, path, name, [])
                continue
            bound = state.get("binding")
            phase = str(view.get("phase", "")).lower()
            if bound is None:
                # Before replacement quiesce binds the new session, GET /inspect reports
                # strict_empty=false by design; second quiesce enforces strict_empty=true.
                if (phase != "isolated"
                        or view.get("task_id") != plan["task_id"]
                        or view.get("epoch") != plan["epoch"]):
                    raise RolloutError(f"{name}: replacement is not isolated for this rollout task")
                state["binding"] = {"node_id": name, "pod_uid": pod["metadata"]["uid"],
                                    "node_session_id": view["node_session_id"]}
                state["actual_version"] = actual
                save(path, plan)
            else:
                pod_matches = (pod["metadata"]["uid"] == bound["pod_uid"]
                               and view["node_session_id"] == bound["node_session_id"])
                task_matches = view.get("task_id") == plan["task_id"] and view.get("epoch") == plan["epoch"]
                if not pod_matches or not task_matches or phase not in ("isolated", "quiescing", "verified"):
                    raise RolloutError(f"{name}: replacement identity or phase mismatch on resume")
                state["actual_version"] = actual
                save(path, plan)
            # This second quiesce binds the replacement and issues its fresh permit; if
            # verify-node already succeeded server-side before a lost reply, replay verify-node.
            verify_key = name + ":verify"
            if phase == "verified" and verify_key in journal["operations"]:
                permit = journal["operations"][verify_key]["body"]["permit_id"]
            else:
                permit = quiesce(plan, path, name + ":replacement-quiesce", name)
            action(plan, path, verify_key, name, "verify-node", permit_id=permit)
            state["phase"] = "verified"
            state.pop("pending_delete", None)
            journal["waiting"] = None
            save(path, plan)
            break
    while True:
        check_template(plan)
        pod = kget(plan, "pod", name)
        check_pod(plan, pod, name)
        if pod["metadata"]["uid"] != state["binding"]["pod_uid"]:
            raise RolloutError(f"{name}: verified binding changed")
        view = inspect_replacement(plan, name, pod)
        if view is None:
            wait(plan, path, name, [])
            continue
        if view["node_session_id"] != state["binding"]["node_session_id"]:
            raise RolloutError(f"{name}: verified binding changed")
        actual = running_version(plan, name, pod)
        pod_ready = any(condition.get("type") == "Ready" and condition.get("status") == "True"
                        for condition in pod["status"].get("conditions", []))
        if pod_ready and container(pod["status"]["containerStatuses"]).get("ready") is True:
            journal["waiting"] = None
            save(path, plan)
            return actual, True
        wait(plan, path, name, [])


def resume_confirmation(plan, path, proceed):
    journal = plan["journal"]
    if journal["phase"] == "awaiting_confirmation":
        if not proceed:
            return False
        journal["confirmed_batches"].append(journal["current_batch"])
        journal["phase"] = "running"
        save(path, plan)
    elif proceed:
        raise RolloutError("--proceed requires a paused confirmation batch")
    return True


def finish_batch(plan, path, index):
    journal = plan["journal"]
    journal["current_batch"] = index + 1
    pause = (index + 1 in plan["confirm_after_batches"]
             and index + 1 not in journal["confirmed_batches"])
    if pause:
        journal["phase"] = "awaiting_confirmation"
    save(path, plan)
    return pause


def batch_layout(names, size):
    return [names[:1]] + [names[index:index + size] for index in range(1, len(names), size)]


def execute(plan, path, proceed):
    journal = plan["journal"]
    if journal["phase"] in ("aborting", "aborted"):
        raise RolloutError("apply-pod cannot resume an aborting/aborted plan")
    check_template(plan)
    if journal["phase"] == "completed":
        return
    if not resume_confirmation(plan, path, proceed):
        return
    capabilities(plan)
    if journal["phase"] == "planned":
        # The management API calls this daemonset_uid even for a StatefulSet owner.
        begin = {"namespace": plan["namespace"], "daemonset_uid": plan["statefulset_uid"],
                 "target_image": plan["target_image"], "nodes": plan["nodes"]}
        if plan.get("disconnect_streams_after_seconds") is not None:
            begin["disconnect_streams_after_seconds"] = plan["disconnect_streams_after_seconds"]
        action(plan, path, "begin", None, "begin", **begin)
        journal["phase"] = "running"
        save(path, plan)
    else:
        # GET is evidence only. Pending actions are always replayed with their original ID.
        task = http(plan["coordinator"], "GET", f"{PREFIX}/tasks/{quote(plan['task_id'], safe='')}")
        if task["task_id"] != plan["task_id"] or task["epoch"] != plan["epoch"]:
            raise RolloutError("Coordinator task identity changed")
    for index in range(journal["current_batch"], len(plan["batches"])):
        batch = plan["batches"][index]
        for name in batch:
            journal["active_node"] = name
            save(path, plan)
            check_template(plan)
            actual, ready = upgrade_node(plan, path, name)
            if not ready or digest(plan["target_image"]) not in actual.lower():
                raise RolloutError(f"{name}: target={plan['target_image']} actual={actual}")
        # Recheck the entire batch before any next-batch instruction.
        for name in batch:
            upgrade_node(plan, path, name)
        if finish_batch(plan, path, index):
            return
    action(plan, path, "complete", None, "complete")
    journal["phase"] = "completed"
    journal["waiting"] = None
    save(path, plan)


def abort(plan, path):
    journal = plan["journal"]
    if journal["phase"] in ("completed", "aborted"):
        return 0
    route = f"{PREFIX}/tasks/{quote(plan['task_id'], safe='')}"
    if journal["phase"] == "planned":
        task = None
        if "begin" in journal["operations"]:
            try:
                task = http(plan["coordinator"], "GET", route)
            except RemoteError as error:
                if error.status != 404:
                    raise
        if task is None:
            journal["phase"] = "aborted"
            save(path, plan)
            return 0
        if task["task_id"] != plan["task_id"] or task["epoch"] != plan["epoch"]:
            raise RolloutError("Coordinator task identity changed")
    journal["phase"] = "aborting"
    save(path, plan)
    action(plan, path, "abort:freeze", None, "abort", check=False, stage="freeze")
    task = http(plan["coordinator"], "GET", route)
    settled = ("Completed", "Cancelled", "Deferred")
    journal["abort_errors"] = {}
    for operation, entry in task["operations"].items():
        if entry["phase"] in settled:
            continue
        try:
            pending = journal["operations"]["migrate:" + operation]
            # Replay only the original migration, bypassing the forward template guard.
            body = dict(pending["body"], rollback=True)
            while True:
                http(plan["coordinator"], "POST", f"{route}/migrate", body,
                     timeout=1260 + (plan.get("disconnect_streams_after_seconds") or 0))
                observed = http(plan["coordinator"], "GET", route)
                if observed["operations"][operation]["phase"] in settled:
                    break
                wait(plan, path, body["node_id"], [body["environment_id"]])
        except (RolloutError, OSError, RuntimeError, KeyError) as error:
            journal["abort_errors"][operation] = str(error)
        save(path, plan)
    task = http(plan["coordinator"], "GET", route)
    unsettled = {op: entry for op, entry in task["operations"].items() if entry["phase"] not in settled}
    journal["abort_errors"] = {op: message for op, message in journal["abort_errors"].items()
                               if op in unsettled}
    for environment, operation in list(journal["in_flight"].items()):
        # Freeze prevents new admissions, so a locally recorded but absent operation cannot start.
        if operation not in unsettled:
            del journal["in_flight"][environment]
    for original in plan["nodes"]:
        name = original["node_id"]
        state = journal["nodes"][name]
        state.pop("reason", None)
        if state["phase"] == "verified":
            state["outcome"] = "already_upgraded"
            continue
        try:
            pod = current_pod(plan, name)
            state["observed_pod"] = None if pod is None else pod["metadata"]
            if (state["phase"] == "replacement"
                    or state.get("pending_delete", {}).get("attempted")):
                raise RolloutError("delete_pending_or_replacement: allow replacement or inspect manually")
            if pod is None or pod["metadata"]["uid"] != original["pod_uid"]:
                raise RolloutError("original Pod UID absent/changed")
            check_pod(plan, pod, name)
            view = inspect(plan, name, pod)
            if task["nodes"][name].get("delete_resource_version"):
                raise RolloutError("server delete intent exists; original remains isolated")
            restore_key = name + ":restore-original"
            previous = journal["operations"].get(restore_key)
            if previous and previous["body"]["node_session_id"] != view["node_session_id"]:
                del journal["operations"][restore_key]
            action(plan, path, restore_key, name, "abort", check=False,
                   stage="restore-original", pod_uid=original["pod_uid"],
                   node_session_id=view["node_session_id"])
            state["outcome"] = "restored_original"
        except (RolloutError, OSError, RuntimeError, KeyError) as error:
            state.update(outcome="blocked", reason=str(error))
        save(path, plan)
    blocked = any(state.get("outcome") == "blocked" for state in journal["nodes"].values())
    if not blocked and not unsettled:
        # IaC independently owns template rollback; this CLI only closes the rollout task.
        action(plan, path, "abort:finalize", None, "abort", check=False,
               stage="finalize", template_restored=True)
        journal.update(phase="aborted", waiting=None)
        emit(sys.stdout, "如需回退 StatefulSet 模板请通过 IaC 操作")
    save(path, plan)
    return int(journal["phase"] != "aborted")


def default_plan_path(task_id):
    return Path(task_id + ".json")


MAINTENANCE = "/v1/node-process-maintenance"
ADXLET_JOURNAL_FIELDS = {"task_id", "attempt", "pod_uid", "supervisor_instance"}


def adxctl(plan, name, operation, *args):
    try:
        return kubectl(["exec", name, "-c", plan["container"], "--", plan["adxctl_bin"],
                        "--config", plan["config_path"], "upgrade-adxlet", operation, *args],
                       context=plan["context"], namespace=plan["namespace"],
                       timeout=120 + (fetch_budget(plan) if operation == "apply" else 0),
                       allow_failed_json=operation == "apply")
    except subprocess.TimeoutExpired:
        raise RolloutError(f"adxctl command timed out on {name}") from None


def adxlet_ready(view):
    node = view.get("adxlet") or {}
    enabled = ("authority_initialized", "lifecycle_ready", "recovery_complete", "relay_takeover_complete")
    disabled = ("authority_reconciling", "exiting", "bootstrap_isolated")
    return (all(node.get(key) is True for key in enabled)
            and all(node.get(key) is False for key in disabled)
            and node.get("last_recovery_error") == ""
            and node.get("proxy_mode") == "standalone"
            and node.get("upgrade_phase") in ("", "unmanaged", "released")
            and bool(node.get("session_id")))


def adxlet_available(view):
    """A healthy process that may be prepared for replacement without losing live work."""
    status = view.get("status")
    return (status in ("idle", "succeeded", "failed", "rolled_back")
            and (status != "failed" or view.get("begin_exit_started") is False)
            and (status != "rolled_back" or view.get("rollback_alive") is True)
            and adxlet_ready(view))


def check_adxlet_identity(plan, name, view, allow_unknown=False):
    entry = plan["journal"]["nodes"][name]
    pod = kget(plan, "pod", name)
    check_pod(plan, pod, name)
    if (pod["metadata"]["uid"] != entry["pod_uid"]
            or view.get("pod_uid") != entry["pod_uid"]
            or view.get("supervisor_instance") != entry["supervisor_instance"]):
        raise RolloutError(f"{name}: Pod/supervisor replaced; cannot continue")
    if view.get("status") == "unknown" and not allow_unknown:
        raise RolloutError(f"{name}: unknown supervisor task; cannot continue")
    if view.get("deployment_mode") != "standalone" or view.get("relay_running") is not True:
        raise RolloutError(f"{name}: standalone running Relay required")
    node = view.get("adxlet")
    if node and (node.get("observed_pod_uid") != entry["pod_uid"] or node.get("node_id") != name):
        raise RolloutError(f"{name}: adxlet identity mismatch")


def configured_adxlet_target(plan, sts):
    spec = sts["spec"]["template"]["spec"]
    runtime = next((item for item in spec["containers"] if item["name"] == plan["container"]), {})
    mounts = {item["name"] for item in runtime.get("volumeMounts", [])
              if item.get("mountPath", "").rstrip("/") == "/etc/adx-iac"}
    names = [item["configMap"]["name"] for item in spec.get("volumes", [])
             if item["name"] in mounts and "configMap" in item]
    if len(names) != 1:
        raise RolloutError("runtime requires one ConfigMap mounted at /etc/adx-iac")
    data = kget(plan, "configmap", names[0])["data"]
    try:
        import yaml
    except ImportError as error:
        raise RolloutError("PyYAML is required to read artifacts.yaml") from error
    try:
        target = yaml.safe_load(data["artifacts.yaml"])["components"]["adxlet"]
        url, sha = target["url"], target["sha256"]
    except (yaml.YAMLError, KeyError, TypeError) as error:
        raise RolloutError("artifacts.yaml requires components.adxlet url and sha256") from error
    return {"binary_source": "url", "binary_ref": validate_binary_url(url),
            "target_sha256": normalize_sha256(sha)}


def create_adxlet_plan(args):
    target = None
    if any(value is not None for value in (args.binary, args.binary_url, args.sha256)):
        target = {**binary_source(args), "target_sha256": normalize_sha256(args.sha256)}
    plan = {**plan_connection(args), "kind": "adxlet", "statefulset": STATEFULSET,
            "container": args.container, "adxctl_bin": args.adxctl_bin, "config_path": args.config_path,
            "task_id": "adxlet-" + uuid.uuid4().hex, "plan_hash": None}
    sts = kget(plan, "statefulset", STATEFULSET)
    plan["statefulset_uid"] = sts["metadata"]["uid"]
    plan.update(target or configured_adxlet_target(plan, sts))
    selected = set(args.nodes.split(",")) if args.nodes else None
    pods = discover_pods(plan, selected)
    names = [pod["metadata"]["name"] for pod in pods]
    if not names:
        raise RolloutError("no adx-node ordinal Pods discovered")
    entries = {}
    plan.update(nodes=names, batches=batch_layout(names, args.batch_size),
                confirm_after_batches=[1] if args.confirm else [],
                journal={"phase": "planned", "current_batch": 0, "confirmed_batches": [], "nodes": entries})
    for name in names:
        view = adxctl(plan, name, "query")
        entries[name] = {"task_id": plan["task_id"] + "-" + name, "attempt": uuid.uuid4().hex,
                         "pod_uid": view["pod_uid"], "supervisor_instance": view["supervisor_instance"]}
        check_adxlet_identity(plan, name, view)
        if not adxlet_available(view):
            raise RolloutError(f"{name}: busy or not ready for process replacement")
    return plan


def validate_adxlet_plan(plan):
    names = plan["nodes"]
    validate_rollout(plan, names)
    binary_arguments(plan)
    normalize_sha256(plan["target_sha256"])
    for name in names:
        entry = plan["journal"]["nodes"][name]
        if set(entry) != ADXLET_JOURNAL_FIELDS or not all(isinstance(value, str) and value
                                                       for value in entry.values()):
            raise RolloutError("invalid process journal identity")


def maintenance(plan, entry):
    try:
        return http(plan["coordinator"], "GET", MAINTENANCE + "/" + quote(entry["task_id"], safe=""))
    except RemoteError as error:
        if error.status != 404:
            raise
        return None


def check_maintenance(entry, name, record):
    expected = {"owner": entry["task_id"], "node_id": name, "pod_uid": entry["pod_uid"]}
    if any(record.get(key) != value for key, value in expected.items()):
        raise RolloutError(f"{name}: maintenance identity changed")


def abort_adxlet_node(plan, name, record):
    entry = plan["journal"]["nodes"][name]
    check_maintenance(entry, name, record)
    if record.get("state") in ("released", "aborted"):
        return
    view = adxctl(plan, name, "query", "--task-id", entry["task_id"])
    check_adxlet_identity(plan, name, view, allow_unknown=True)
    owned = view.get("task_id") == entry["task_id"] and view.get("attempt") == entry["attempt"]
    rejected = owned and view.get("status") == "failed" and view.get("begin_exit_started") is False
    unstarted = view.get("status") == "unknown" or rejected
    live = adxctl(plan, name, "query")
    check_adxlet_identity(plan, name, live)
    old_session = record.get("old_session_id")
    original_ready = (adxlet_ready(live) and bool(old_session)
                      and live["adxlet"]["session_id"] == old_session)
    can_abort = record.get("state") == "active" and unstarted
    if not can_abort or not original_ready or live.get("status") == "in_progress":
        raise RolloutError(f"{name}: original process not confirmed before exit; maintenance retained")
    receipt = http(plan["coordinator"], "POST", f"{MAINTENANCE}/abort", {
        "owner": entry["task_id"], "node_id": name, "expected_session_id": old_session})
    check_maintenance(entry, name, receipt)
    if receipt.get("state") != "aborted":
        raise RolloutError(f"{name}: maintenance abort not confirmed")


def abort_adxlet(plan, path):
    journal = plan["journal"]
    if journal["phase"] in ("completed", "aborted", "rolled_back"):
        return 0
    journal["phase"] = "aborting"
    save(path, plan)
    for name, entry in journal["nodes"].items():
        record = maintenance(plan, entry)
        if record is not None:
            abort_adxlet_node(plan, name, record)
    journal["phase"] = "aborted"
    save(path, plan)
    return 0


def upgrade_adxlet_node(plan, name):
    entry = plan["journal"]["nodes"][name]
    record = maintenance(plan, entry)
    if record and record.get("state") == "aborted":
        raise RolloutError(f"{name}: maintenance was aborted; create a new plan after recovery")
    view = adxctl(plan, name, "query", *(["--task-id", entry["task_id"]] if record else []))
    allow_unreceived = bool(record and record.get("state") == "active" and view.get("status") == "unknown")
    check_adxlet_identity(plan, name, view, allow_unknown=allow_unreceived)
    if allow_unreceived:
        check_maintenance(entry, name, record)
        live = adxctl(plan, name, "query")
        check_adxlet_identity(plan, name, live)
        if (not adxlet_available(live)
                or live["adxlet"]["session_id"] != record.get("old_session_id")):
            raise RolloutError(f"{name}: unknown supervisor task; cannot continue")
        view = adxctl(plan, name, "apply", "--task-id", entry["task_id"], "--attempt", entry["attempt"],
                      *binary_arguments(plan), "--sha256", plan["target_sha256"])
    elif record is None:
        owned = adxctl(plan, name, "query", "--task-id", entry["task_id"])
        if (owned.get("supervisor_instance") != entry["supervisor_instance"]
                or owned.get("pod_uid") != entry["pod_uid"]):
            raise RolloutError(f"{name}: supervisor replaced during maintenance lookup")
        if owned.get("status") != "unknown":
            raise RolloutError(f"{name}: supervisor knows this task but its maintenance receipt is missing")
        if not adxlet_available(view):
            raise RolloutError(f"{name}: cannot prepare unhealthy or busy process")
        if sha256_matches(view.get("running_sha256"), plan["target_sha256"]):
            return
        record = http(plan["coordinator"], "POST", f"{MAINTENANCE}/prepare", {
            "owner": entry["task_id"], "node_id": name, "pod_uid": entry["pod_uid"],
            "expected_session_id": view["adxlet"]["session_id"]})
        check_maintenance(entry, name, record)
        # This is the sole initial apply. Replays thereafter require task-query evidence.
        view = adxctl(plan, name, "apply", "--task-id", entry["task_id"], "--attempt", entry["attempt"],
                      *binary_arguments(plan), "--sha256", plan["target_sha256"])
    # Allow time for BeginExit, reaping both processes, candidate and rollback readiness, and a safety margin.
    deadline = time.monotonic() + 300 + fetch_budget(plan)
    while True:
        check_maintenance(entry, name, record)
        check_adxlet_identity(plan, name, view)
        if view.get("task_id") != entry["task_id"] or view.get("attempt") != entry["attempt"]:
            raise RolloutError(f"{name}: supervisor task/attempt mismatch")
        if view.get("status") == "failed":
            if view.get("begin_exit_started") is False:
                abort_adxlet_node(plan, name, record)
                raise RolloutError(f"{name}: apply failed before exit; maintenance aborted: {view.get('error')}")
            raise RolloutError(f"{name}: candidate failed: {view.get('error')}")
        node = view.get("adxlet") or {}
        rolled_back = view.get("status") == "rolled_back"
        if rolled_back:
            old_sha = view.get("old_sha256")
            if not (view.get("rollback_alive") is True and view.get("rollback_spawn_count") == 1
                    and sha256_matches(view.get("running_sha256"), old_sha)
                    and not sha256_matches(old_sha, plan["target_sha256"])
                    and sha256_matches(view.get("target_sha256"), plan["target_sha256"])
                    and adxlet_ready(view) and node["session_id"] != record["old_session_id"]
                    and node["session_id"] != view.get("old_session_id")
                    and node["session_id"] != view.get("candidate_session_id")):
                raise RolloutError(f"{name}: unhealthy or unverified rollback; maintenance retained")
        complete = rolled_back or (view.get("status") == "succeeded" and view.get("candidate_alive") is True
                    and sha256_matches(view.get("running_sha256"), plan["target_sha256"])
                    and sha256_matches(view.get("target_sha256"), plan["target_sha256"])
                    and adxlet_ready(view) and node["session_id"] != record["old_session_id"]
                    and node["session_id"] != view.get("old_session_id"))
        if complete:
            coordinator_ready = (record.get("current_session_id") == node["session_id"]
                                 and record.get("current_session_routable") is True
                                 and record.get("current_reconciling") is False)
            if record.get("state") == "released":
                if record.get("released") is not True or record.get("released_session_id") != node["session_id"]:
                    raise RolloutError(f"{name}: release receipt/session mismatch")
                paused = record.get("admin_scheduling_paused")
                if (coordinator_ready and isinstance(paused, bool)
                        and record.get("accepting_allocations") is (not paused)):
                    if rolled_back:
                        plan["journal"]["phase"] = "rolled_back"
                        raise RolloutError(f"{name}: rolled back to {view['old_sha256']}; "
                                           f"target failed: {view.get('target_error')}; maintenance released")
                    return
            elif record.get("state") == "active":
                if coordinator_ready:
                    receipt = http(plan["coordinator"], "POST", f"{MAINTENANCE}/release", {
                        "owner": entry["task_id"], "node_id": name, "expected_session_id": node["session_id"]})
                    check_maintenance(entry, name, receipt)
                    if (receipt.get("state") != "released" or receipt.get("released") is not True
                            or receipt.get("released_session_id") != node["session_id"]):
                        raise RolloutError(f"{name}: invalid release receipt")
                    if rolled_back:
                        paused = record.get("admin_scheduling_paused")
                        if (not isinstance(paused, bool) or receipt.get("admin_scheduling_paused") is not paused
                                or receipt.get("accepting_allocations") is not (not paused)):
                            raise RolloutError(f"{name}: rollback release did not preserve administrator pause")
            else:
                raise RolloutError(f"{name}: invalid maintenance state")
        if time.monotonic() >= deadline:
            raise RolloutError(f"{name}: replacement/release readiness deadline exceeded")
        time.sleep(1)
        record = maintenance(plan, entry)
        if record is None:
            raise RolloutError(f"{name}: maintenance receipt disappeared")
        view = adxctl(plan, name, "query", "--task-id", entry["task_id"])


def execute_adxlet(plan, path, proceed):
    journal = plan["journal"]
    if journal["phase"] == "completed":
        return
    if journal["phase"] == "rolled_back":
        raise RolloutError(journal["last_error"])
    if journal["phase"] in ("aborting", "aborted"):
        raise RolloutError("aborted process plan cannot be resumed")
    if not resume_confirmation(plan, path, proceed):
        return
    journal["phase"] = "running"
    save(path, plan)
    for batch in plan["batches"][:journal["current_batch"]]:
        for name in batch:
            upgrade_adxlet_node(plan, name)
    for index in range(journal["current_batch"], len(plan["batches"])):
        batch = plan["batches"][index]
        for name in batch:
            upgrade_adxlet_node(plan, name)
        for name in batch:
            upgrade_adxlet_node(plan, name)
        if finish_batch(plan, path, index):
            return
    journal["phase"] = "completed"
    save(path, plan)


def main(argv=None):
    parser = argparse.ArgumentParser(description=HELP)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("apply-pod", "apply-adxlet"):
        apply = commands.add_parser(command, description=HELP, help="Create or resume a node rollout")
        apply.add_argument("--coordinator", default=os.environ.get("ADX_COORDINATOR"))
        apply.add_argument("--context")
        apply.add_argument("--namespace")
        apply.add_argument("--batch-size", type=int, default=1)
        apply.add_argument("--confirm", action="store_true")
        apply.add_argument("--plan", type=Path)
        apply.add_argument("--dry-run", action="store_true")
        apply.add_argument("--proceed", action="store_true")
        if command == "apply-pod":
            apply.add_argument("--disconnect-streams-after", type=int)
        if command == "apply-adxlet":
            source = apply.add_mutually_exclusive_group()
            source.add_argument("--binary")
            source.add_argument("--binary-url")
            apply.add_argument("--sha256")
            apply.add_argument("--nodes", help="Comma-separated ordinal Pod names")
            apply.add_argument("--config-path", default="/work/deployment.yaml")
            apply.add_argument("--container", default="runtime")
            apply.add_argument("--adxctl-bin", default="/opt/adx/bin/adxctl")
    status = commands.add_parser("status", description=HELP, help="Read local journal without cluster access")
    status.add_argument("--plan", type=Path, required=True)
    stop = commands.add_parser("abort-pod", help="Restore undeleted original Pods and close the task")
    stop.add_argument("--plan", type=Path, required=True)
    stop = commands.add_parser("abort-adxlet", help="Release maintenance when the original process has not exited")
    stop.add_argument("--plan", type=Path, required=True)
    args = parser.parse_args(argv)
    plan = path = None
    try:
        if (args.command == "apply-pod" and args.disconnect_streams_after is not None
                and not 0 <= args.disconnect_streams_after <= 3600):
            raise RolloutError("--disconnect-streams-after must be between 0 and 3600")
        read_only = args.command == "status" or getattr(args, "dry_run", False)
        if args.plan:
            path = args.plan
        else:
            if args.proceed:
                raise RolloutError("--proceed requires --plan")
            if args.batch_size <= 0:
                raise RolloutError("--batch-size must be positive")
            plan = create_adxlet_plan(args) if args.command == "apply-adxlet" else create_plan(args)
            path = default_plan_path(plan["task_id"])
        with contextlib.nullcontext() if read_only else plan_lock(path):
            if plan is None:
                plan = json.loads(path.read_text(encoding="utf-8"))
            elif not read_only and path.exists():
                raise RolloutError(f"plan already exists: {path}")
            if (args.command == "apply-pod" and args.disconnect_streams_after is not None
                    and plan.get("disconnect_streams_after_seconds") != args.disconnect_streams_after):
                raise RolloutError("--disconnect-streams-after differs from frozen plan")
            validate_plan(plan)
            if args.command == "status":
                emit(sys.stdout, json.dumps(plan["journal"], indent=2, sort_keys=True))
                return 0
            if PLAN_KINDS[args.command] != (plan.get("kind") or "pod"):
                raise RolloutError("command does not match frozen plan kind")
            if read_only:
                emit(sys.stdout, json.dumps(plan, indent=2, sort_keys=True))
                return 0
            if plan["plan_hash"] is None:
                plan["plan_hash"] = plan_hash(plan)
            save(path, plan)
            emit(sys.stdout, f"Plan: {path}")
            result = 0
            try:
                if args.command == "abort-pod":
                    result = abort(plan, path)
                elif args.command == "abort-adxlet":
                    result = abort_adxlet(plan, path)
                elif args.command == "apply-adxlet":
                    execute_adxlet(plan, path, args.proceed)
                else:
                    execute(plan, path, args.proceed)
            except (Exception, KeyboardInterrupt) as error:
                plan["journal"]["last_error"] = str(error) or "interrupted"
                save(path, plan)
                if args.command == "abort-pod":
                    emit(sys.stdout, json.dumps(plan["journal"], indent=2, sort_keys=True))
                raise
            emit(sys.stdout, json.dumps(plan["journal"], indent=2, sort_keys=True))
        return result
    except KeyboardInterrupt:
        emit(sys.stderr, "Interrupted; frozen journal retained")
        return 130
    except (RolloutError, OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
        name = plan.get("journal", {}).get("active_node", "preflight") if plan else "preflight"
        target = plan.get("target_image", "unknown") if plan else "unknown"
        emit(sys.stderr, f"Stopped: node={name} target={target} actual=unknown: {error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
