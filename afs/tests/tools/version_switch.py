"""Test documented offline AFS upgrades and rollback on test-owned stores."""

from functools import partial
import json
from pathlib import Path
from posixpath import join as remote_join
import signal
import traceback
import uuid

from fixtures.common import Blocked, Case, sha256, write_json
from fixtures.multivm import Cluster, validate
from suites.operations import wait_read

SEED = b"old build: confirmed before switch\n" * 8192
AFTER = b"new build: written after switch\n" * 8192
CATALOG_CASE = "ownerfs.version.catalog_compatibility"
DFS_IN_PLACE_CASE = "dfs.version.in_place_rollback"


def quiesce(cluster, *, require_running=False):
    for role in reversed(cluster.roles):
        channel = cluster.channel(role)
        state = channel.call("status").get(role)
        if require_running and (state is None or state["returncode"] is not None):
            cluster.record("exited_before_stop." + role, state)
            raise AssertionError(f"{role} was not running before the offline switch: {state}")
        if state is None:
            continue
        try:
            cluster.stop(role)
        except RuntimeError:
            if state["returncode"] is None or role in channel.call("status"):
                raise
            cluster.record("exited_before_stop." + role, state)
    for role in cluster.roles:
        if cluster.channel(role).call("status") or cluster.channel(role).call("snapshot")["mounts"]:
            raise AssertionError("processes or mounts remain before touching persistent state: " + role)


def recovery_point(cluster, restore=False):
    for role in cluster.roles:
        state = Path(cluster.role_dir(role)) / "state"
        backup = state.with_name("state-before-upgrade")
        if restore:
            cluster.command(role, ["mv", "-T", state, state.with_name("state-after-upgrade")])
            cluster.command(role, ["cp", "-aT", backup, state], timeout=60)
        else:
            cluster.command(role, ["cp", "-aT", state, backup], timeout=60)
        cluster.record(("restore." if restore else "backup.") + role, str(backup))


def install(cluster, inputs, identity, roles=None):
    for role in cluster.roles if roles is None else roles:
        name = "afs-meta" if role == "M" else "afs-node"
        destination = remote_join(cluster.root(role), "bin", name)
        incoming = f"{destination}.next"
        channel = cluster.channel(role)
        received = channel.upload(inputs / name, incoming, 0o755)
        if received != identity["binaries"][name]:
            raise AssertionError("binary changed during transfer: " + role)
        cluster.command(role, ["mv", "-T", incoming, destination])


def running_identity(cluster, role, identity):
    pid = cluster.channel(role).call("status")[role]["pid"]
    binary = "afs-meta" if role == "M" else "afs-node"
    running = cluster.command(role, ["sha256sum", f"/proc/{pid}/exe"])["stdout"].split()[0]
    if running != identity["binaries"][binary]:
        raise AssertionError("wrong running binary: " + role)
    cluster.record("running." + role, {"pid": pid, "sha256": running, "commit": identity["commit"]})


def start_role(cluster, role, identity):
    cluster.start(role)
    running_identity(cluster, role, identity)


def start_all(cluster, identity):
    for role in cluster.roles:
        start_role(cluster, role, identity)
    cluster.topology()


def file_state(cluster):
    value = cluster.python(
        "B",
        "s=os.stat(sys.argv[1]);print(json.dumps([s.st_uid,s.st_gid,stat.S_IMODE(s.st_mode),s.st_size]))",
        remote_join(cluster.workspace("B"), "seed"),
    )["stdout"]
    return json.loads(value)


def root_location(cluster, name):
    root_id = "root-" + name.encode().hex()
    return json.loads(cluster.health("M", remote_join("/v1/roots", root_id)))


def owner_identity(cluster):
    location = root_location(cluster, "workspace")
    if location["status"] != "serving":
        raise AssertionError(location)
    return {key: location[key] for key in ("root_id", "root_epoch", "home_node_id")}


def check_seed(cluster, expected, root_identity):
    wait_read(cluster, "B", "seed", SEED)
    if file_state(cluster) != expected:
        raise AssertionError("pre-upgrade file length, owner or mode changed")
    if root_identity is not None:
        actual = owner_identity(cluster)
        cluster.record("ownerfs.workspace_identity", actual)
        if actual != root_identity:
            raise AssertionError(f"workspace identity changed: {root_identity} -> {actual}")
        cluster.command(
            "B", ["python3", "-c",
                  "import errno,sys\ntry:open(sys.argv[1],'rb').close()\n"
                  "except OSError as exc:assert exc.errno==errno.EACCES,exc\n"
                  "else:raise AssertionError('non-owner unexpectedly opened workspace file')",
                  remote_join(cluster.workspace("B"), "seed")],
            uid=cluster.config["other_uid"], gid=cluster.config["other_gid"],
        )


def run_phase(result, name, operation):
    try:
        operation()
    except (InterruptedError, TimeoutError):
        raise
    except Exception as exc:
        result[name] = {"status": "failed", "error": f"{type(exc).__name__}: {exc}",
                        "traceback": traceback.format_exc()}
    else:
        result[name] = {"status": "passed"}


def exercise_switch(cluster, old_inputs, new_inputs, old, new, phases):
    cluster.write("A", "seed", SEED)
    cluster.python("A", "os.chmod(sys.argv[1],0o640)", remote_join(cluster.workspace("A"), "seed"))
    wait_read(cluster, "B", "seed", SEED)
    expected = file_state(cluster)
    location = owner_identity(cluster) if cluster.mode == "ownerfs" else None
    quiesce(cluster)
    recovery_point(cluster)

    def upgrade():
        install(cluster, new_inputs, new)
        start_all(cluster, new)
        check_seed(cluster, expected, location)
        cluster.write("B", "after-upgrade", AFTER)
        wait_read(cluster, "A", "after-upgrade", AFTER)

    def rollback():
        quiesce(cluster)
        recovery_point(cluster, restore=True)
        install(cluster, old_inputs, old)
        start_all(cluster, old)
        check_seed(cluster, expected, location)
        value = cluster.python(
            "B", "try:open(sys.argv[1],'rb').close()\n"
            "except OSError as exc:assert exc.errno==errno.ENOENT,exc\n"
            "else:raise AssertionError('post-snapshot file is present after rollback')",
            remote_join(cluster.workspace("B"), "after-upgrade"),
        )
        cluster.record("post_snapshot_file_absent", value["returncode"] == 0)
        cluster.write("B", "after-rollback", SEED)
        wait_read(cluster, "A", "after-rollback", SEED)

    run_phase(phases, "upgrade", upgrade)
    run_phase(phases, "rollback", rollback)


def state_identity(cluster):
    return {
        role: cluster.command(role, ["stat", "-c", "%d:%i", remote_join(cluster.role_dir(role), "state")])[
            "stdout"
        ].strip()
        for role in cluster.roles
    }


def config_identity(cluster):
    return {
        role: cluster.channel(role).call("hash", path=remote_join(cluster.role_dir(role), "config.toml"))
        for role in cluster.roles
    }


def dfs_in_place_rollback(cluster, old_inputs, new_inputs, old, new, phases):
    """Switch all binaries offline and reopen the same stores in both directions."""
    before_name = "written-before-upgrade"
    upgraded_name = "written-after-upgrade"
    rollback_name = "written-after-rollback"
    rollback_data = b"old build: confirmed after rollback\n" * 8192
    original_state = cluster.record("in_place.initial_state", state_identity(cluster))
    original_config = cluster.record("in_place.initial_config", config_identity(cluster))

    def read(phase, role, name, data):
        actual = wait_read(cluster, role, name, data)
        cluster.record(f"in_place.{phase}.read.{name}", actual)

    def switch(phase, inputs, identity):
        quiesce(cluster, require_running=True)
        if state_identity(cluster) != original_state or config_identity(cluster) != original_config:
            raise AssertionError("persistent directories or configuration changed while stopping")
        install(cluster, inputs, identity)
        data_dirs = {}
        for role in cluster.roles:
            name = "afs-meta" if role == "M" else "afs-node"
            binary = remote_join(cluster.root(role), "bin", name)
            config_path = remote_join(cluster.role_dir(role), "config.toml")
            output = cluster.command(role, [binary, "--config", config_path, "--print-config"])
            data_dirs[role] = json.loads(output["stdout"])["data_dir"]
            if data_dirs[role] != remote_join(cluster.role_dir(role), "state"):
                raise AssertionError(f"{role} resolved a different persistent directory in {phase}")
        cluster.record(f"in_place.{phase}.effective_data_dirs", data_dirs)
        start_all(cluster, identity)
        state = cluster.record(f"in_place.{phase}.state", state_identity(cluster))
        if state != original_state:
            raise AssertionError(f"a persistent data directory was replaced in {phase}")

    def seed():
        cluster.write("A", before_name, SEED)
        read("baseline", "B", before_name, SEED)

    def upgrade():
        switch("upgraded", new_inputs, new)
        read("upgraded", "B", before_name, SEED)
        cluster.write("B", upgraded_name, AFTER)
        read("upgraded", "A", upgraded_name, AFTER)

    def rollback():
        switch("rolled_back", old_inputs, old)
        read("rolled_back", "B", before_name, SEED)
        read("rolled_back", "A", upgraded_name, AFTER)
        cluster.write("A", rollback_name, rollback_data)
        read("rolled_back", "B", rollback_name, rollback_data)

    for label, operation in (("baseline", seed), ("upgrade", upgrade), ("rollback", rollback)):
        run_phase(phases, label, operation)
        if phases[label]["status"] != "passed":
            break


def prepare_catalog_case(cluster):
    cluster.write("A", "seed", SEED)
    cluster.python("A", "os.chmod(sys.argv[1],0o640)", remote_join(cluster.workspace("A"), "seed"))
    wait_read(cluster, "B", "seed", SEED)
    expected = file_state(cluster)
    location = owner_identity(cluster)
    quiesce(cluster)
    return expected, location


def catalog_record(cluster, root_id):
    return remote_join(cluster.role_dir("A"), "state/ownerfs/.ownerfs-roots", root_id + ".json")


def catalog_fingerprint(cluster, path):
    digest = cluster.channel("A").call("hash", path=path)
    metadata = cluster.command("A", ["stat", "-c", "%d:%i:%f:%u:%g:%s:%y", path])["stdout"].strip()
    return {**digest, "metadata": metadata}


def enable_catalog_adoption(cluster):
    cluster.python(
        "A", "from pathlib import Path\n"
        "with Path(sys.argv[1]).open('a') as config:config.write('ownerfs_adopt_on_startup = true\\n')",
        remote_join(cluster.role_dir("A"), "config.toml"), owner=False,
    )


def catalog_recovery(cluster, old_inputs, new_inputs, old, new, phases):
    expected, location = prepare_catalog_case(cluster)
    recovery_point(cluster)
    original_state = cluster.record("state.initial", state_identity(cluster))
    original_config = cluster.record("config.initial", config_identity(cluster))
    record = catalog_record(cluster, location["root_id"])
    original_record = cluster.channel("A").call("hash", path=record)
    original_wire = json.loads(cluster.command("A", ["cat", record])["stdout"])
    new_root = "after-switch-root"
    new_root_path = remote_join(cluster.mount("A"), new_root)

    def upgrade():
        install(cluster, new_inputs, new)
        start_all(cluster, new)
        check_seed(cluster, expected, location)
        cluster.write("B", "after-upgrade", AFTER)
        wait_read(cluster, "A", "after-upgrade", AFTER)
        if "adopted" in original_wire:
            cluster.python("A", "os.mkdir(sys.argv[1])", new_root_path, owner=False)
            root_id = root_location(cluster, new_root)["root_id"]
            new_record = catalog_record(cluster, root_id)
            written = json.loads(cluster.command("A", ["cat", new_record])["stdout"])
            if written.keys() != original_wire.keys():
                raise AssertionError(written)
            if written["version"] != original_wire["version"] or written["adopted"] is not False:
                raise AssertionError(written)
            cluster.record("catalog.new_record", written)
        quiesce(cluster)
        start_all(cluster, new)
        check_seed(cluster, expected, location)
        wait_read(cluster, "A", "after-upgrade", AFTER)
        wait_read(cluster, "B", "after-upgrade", AFTER)
        if cluster.channel("A").call("hash", path=record) != original_record:
            raise AssertionError()

    def binary_rollback():
        quiesce(cluster)
        install(cluster, old_inputs, old)
        start_all(cluster, old)
        if cluster.record("state.binary_rollback", state_identity(cluster)) != original_state:
            raise AssertionError()
        if cluster.record("config.binary_rollback", config_identity(cluster)) != original_config:
            raise AssertionError()
        if cluster.channel("A").call("hash", path=record) != original_record:
            raise AssertionError()
        check_seed(cluster, expected, location)
        wait_read(cluster, "A", "after-upgrade", AFTER)
        wait_read(cluster, "B", "after-upgrade", AFTER)
        if "adopted" in original_wire:
            cluster.python("B", "assert os.path.isdir(sys.argv[1])", remote_join(cluster.mount("B"), new_root))
        cluster.write("A", "after-binary-rollback", SEED)
        wait_read(cluster, "B", "after-binary-rollback", SEED)

    def snapshot_rollback():
        quiesce(cluster)
        archived = remote_join(cluster.role_dir("A"), "state-after-upgrade", "ownerfs")
        recovery_point(cluster, restore=True)
        if cluster.record("state.snapshot_rollback", state_identity(cluster)) == original_state:
            raise AssertionError()
        install(cluster, old_inputs, old)
        start_all(cluster, old)
        check_seed(cluster, expected, location)
        for name, contents in (("after-upgrade", AFTER), ("after-binary-rollback", SEED)):
            cluster.python(
                "B", "try:open(sys.argv[1],'rb').close()\n"
                "except OSError as exc:assert exc.errno==errno.ENOENT,exc\n"
                "else:raise AssertionError('post-snapshot file was restored')",
                remote_join(cluster.workspace("B"), name),
            )
            cluster.python(
                "A", "assert open(sys.argv[1],'rb').read()==bytes.fromhex(sys.stdin.read())",
                remote_join(archived, original_wire["data_dir"], name), stdin=contents.hex(), owner=False,
            )
        if "adopted" in original_wire:
            cluster.python("A", "assert not os.path.lexists(sys.argv[1])", new_root_path)
        cluster.write("B", "after-snapshot-rollback", AFTER)
        wait_read(cluster, "A", "after-snapshot-rollback", AFTER)

    for name, operation in (("upgrade", upgrade), ("binary_rollback", binary_rollback),
                            ("snapshot_rollback", snapshot_rollback)):
        run_phase(phases, name, operation)
        if phases[name]["status"] != "passed":
            break


def catalog_rejections(cluster, new_inputs, new, phases):
    _, location = prepare_catalog_case(cluster)
    record = catalog_record(cluster, location["root_id"])
    original_raw = cluster.command("A", ["cat", record])["stdout"]
    original = json.loads(original_raw)
    storage = remote_join(cluster.role_dir("A"), "state/ownerfs")
    seed = remote_join(storage, original["data_dir"], "seed")
    unrelated = remote_join(storage, "adoption-canary")
    cluster.python("A", "from pathlib import Path\np=Path(sys.argv[1]);p.mkdir();(p/'file').write_bytes(b'canary')",
                   unrelated, owner=False)
    paths = (seed, remote_join(unrelated, "file"))
    original_data = [catalog_fingerprint(cluster, path) for path in paths]
    install(cluster, new_inputs, new)
    enable_catalog_adoption(cluster)
    start_role(cluster, "M", new)
    initial = json.loads(cluster.health("M", "/v1/store"))["entities"].get("root", 0)

    def write_test_record(raw):
        cluster.python(
            "A", "from pathlib import Path\nPath(sys.argv[1]).write_bytes(sys.stdin.buffer.read())",
            record, owner=False, stdin=raw,
        )

    def refuse(name, wire, diagnostic):
        write_test_record(json.dumps(wire, indent=2))
        before = catalog_fingerprint(cluster, record)
        log = remote_join(cluster.root("A"), "A.log")
        cluster.command("A", ["truncate", "-s", "0", log])
        channel = cluster.channel("A")
        try:
            try:
                start_role(cluster, "A", new)
            except RuntimeError as exc:
                if "product exited before ready" not in str(exc):
                    raise AssertionError(exc) from exc
            else:
                raise AssertionError("Home unexpectedly started with " + name)
            exit_status = channel.call("status")["A"]["returncode"]
            if exit_status != 1:
                raise AssertionError(exit_status)
            if channel.call("snapshot")["mounts"]:
                raise AssertionError("Home mounted a filesystem after rejecting catalog")
            failed_log = cluster.command("A", ["cat", log])["stdout"]
            (cluster.output / (name + ".log")).write_text(failed_log)
            if diagnostic not in failed_log:
                raise AssertionError(failed_log[-4000:])
            if "ownerfs.adopt.adopted" in failed_log:
                raise AssertionError(failed_log[-4000:])
            if catalog_fingerprint(cluster, record) != before:
                raise AssertionError()
            if [catalog_fingerprint(cluster, path) for path in paths] != original_data:
                raise AssertionError()
            root = root_location(cluster, "workspace")
            if not all(root[key] == value for key, value in location.items()):
                raise AssertionError(root)
            if json.loads(cluster.health("M", "/v1/store"))["entities"].get("root", 0) != initial:
                raise AssertionError()
            cluster.record(name, {"diagnostic": diagnostic, "exit": exit_status, "mounts": [], "record": before,
                                  "data": original_data, "identity": location, "meta_roots": initial})
        finally:
            if "A" in channel.call("status"):
                try:
                    cluster.stop("A")
                except RuntimeError:
                    if "A" in channel.call("status"):
                        raise

    unknown = {key: value for key, value in original.items() if key != "adopted"}
    unknown["data_dir"] = "workspace"
    identity_conflict = dict(original, local_prepare_id="unrelated-prepare")
    samples = (
        ("unknown_origin", unknown, "unrecognized legacy OwnerFs catalog origin"),
        ("identity_conflict", identity_conflict, "recover request does not match durable root"),
        ("unsupported_format", dict(original, version=65535), "unsupported local root record version"),
    )
    legacy = "adopted" not in original
    for name, wire, diagnostic in samples:
        if name != "identity_conflict" or not legacy:
            run_phase(phases, name, partial(refuse, name, wire, diagnostic))

    if legacy:
        def quarantine_conflicting_identity():
            write_test_record(json.dumps(identity_conflict, indent=2))
            before = catalog_fingerprint(cluster, record)
            retired_hex = b"retired".hex()
            retired_id = "root-" + retired_hex
            retired_record = catalog_record(cluster, retired_id)
            retired = dict(original, root_id=retired_id, name_hex=retired_hex,
                           data_dir=f"{retired_id}-e{original['epoch']}")
            cluster.python("A", "from pathlib import Path\nPath(sys.argv[1]).write_bytes(sys.stdin.buffer.read())",
                           retired_record, owner=False, stdin=json.dumps(retired, indent=2))
            start_role(cluster, "A", new)
            log = cluster.command("A", ["cat", remote_join(cluster.root("A"), "A.log")])["stdout"]
            (cluster.output / "identity_conflict.log").write_text(log)
            if "ownerfs.legacy_root_quarantined" not in log:
                raise AssertionError(log[-4000:])
            cluster.python(
                "A", "try:open(sys.argv[1],'rb').close()\nexcept OSError:pass\n"
                "else:raise AssertionError('quarantined workspace is readable')",
                remote_join(cluster.workspace("A"), "seed"),
            )
            cluster.python(
                "A", "if os.path.lexists(sys.argv[1]):raise AssertionError('retired catalog is still present')",
                retired_record, owner=False,
            )
            ready = cluster.command("A", ["cat", remote_join(cluster.mount("A"), "adoption-canary/file")])
            if ready["stdout"] != "canary":
                raise AssertionError("unaffected workspace is unreadable")
            if catalog_fingerprint(cluster, record) != before:
                raise AssertionError("quarantine rewrote the legacy record")
            if [catalog_fingerprint(cluster, path) for path in paths] != original_data:
                raise AssertionError("quarantine modified file data")
            cluster.record("identity_conflict", {"diagnostic": "ownerfs.legacy_root_quarantined",
                                                "record": before, "data": original_data,
                                                "healthy_workspace": "adoption-canary"})
            cluster.stop("A")

        run_phase(phases, "identity_conflict", quarantine_conflicting_identity)
        if phases["identity_conflict"]["status"] != "passed":
            return

        def recover_with_adoption_enabled():
            write_test_record(original_raw)
            start_role(cluster, "A", new)
            start_role(cluster, "B", new)
            cluster.topology()
            wait_read(cluster, "B", "seed", SEED)
            if owner_identity(cluster) != location:
                raise AssertionError()
            cluster.python("A", "assert not os.path.lexists(sys.argv[1])",
                           remote_join(cluster.mount("A"), original["data_dir"]), owner=False)
            if root_location(cluster, "adoption-canary")["status"] != "serving":
                raise AssertionError()

        run_phase(phases, "legacy_directory_keeps_its_owner", recover_with_adoption_enabled)


def command_counts(cluster, label):
    store = json.loads(cluster.health("M", "/v1/store"))
    entities = store["entities"]
    counts = {"commands": entities.get("root_command", 0), "acks": entities.get("root_command_ack", 0)}
    cluster.record(label, {**counts, "revision": store["revision"], "watch_floor": store["watch_floor"]})
    return counts


def remove_workspace(cluster, name):
    path = cluster.mount("A") + "/" + name
    cluster.python("A", "os.rmdir(sys.argv[1])", path, owner=False)
    root_id = "root-" + name.encode().hex()
    value = cluster.python(
        "M", "import urllib.error,urllib.request\n"
        "opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))\n"
        "try:opener.open(sys.argv[1],timeout=5).close()\n"
        "except urllib.error.HTTPError as exc:assert exc.code==404,exc\n"
        "else:raise AssertionError('removed root is still registered')",
        f"http://{cluster.address('M')}:{cluster.ports('M')[1]}/v1/roots/{root_id}",
        owner=False,
    )
    cluster.record("removed_workspace", {"name": name, "root_id": root_id, "returncode": value["returncode"]})


def retained_command(cluster, new_inputs, new, phases):
    if command_counts(cluster, "old_before_removal") != {"commands": 0, "acks": 0}:
        raise AssertionError("root command seed must start from an empty test store")
    original = root_location(cluster, "workspace")
    remove_workspace(cluster, "workspace")
    if command_counts(cluster, "old_after_removal") != {"commands": 1, "acks": 0}:
        raise AssertionError("old release did not produce exactly one unacknowledged command")
    quiesce(cluster)

    def verify_after_upgrade():
        install(cluster, new_inputs, new)
        start_role(cluster, "M", new)
        after_upgrade = command_counts(cluster, "new_meta_before_nodes")
        for role in cluster.roles[1:]:
            start_role(cluster, role, new)
        last_epoch = original["root_epoch"]
        for index in range(3):
            cluster.python("A", "os.mkdir(sys.argv[1])", remote_join(cluster.mount("A"), "workspace"), owner=False)
            current = root_location(cluster, "workspace")
            if current["root_epoch"] <= last_epoch:
                raise AssertionError("recreated workspace did not advance its epoch")
            last_epoch = current["root_epoch"]
            cluster.record("recreated_workspace." + str(index), current)
            remove_workspace(cluster, "workspace")
            command_counts(cluster, "new_after_removal." + str(index))
        quiesce(cluster)
        start_role(cluster, "M", new)
        counts = command_counts(cluster, "new_meta_after_restart")
        if counts["commands"]:
            raise AssertionError(f"old unacknowledged RootCommand survived upgrade and restart: "
                                 f"after_upgrade={after_upgrade}, after_restart={counts}")

    run_phase(phases, "root_command_after_upgrade", verify_after_upgrade)


def artifact_pair(old_inputs, new_inputs, *, allow_same=False):
    identities = [json.loads((inputs / "artifact-identity.json").read_text()) for inputs in (old_inputs, new_inputs)]
    old, new = identities
    if old["target"] != new["target"] or (old["commit"] == new["commit"] and not allow_same):
        raise ValueError("expected distinct commits of the same target")
    if old["commit"] == new["commit"] and old["binaries"] != new["binaries"]:
        raise ValueError("same-commit control requires identical executable digests")
    for inputs, identity in zip((old_inputs, new_inputs), identities):
        for binary in ("afs-meta", "afs-node"):
            if sha256(inputs / binary) != identity["binaries"][binary]:
                raise ValueError("binary differs from pinned package manifest: " + binary)
    return old, new


DEFAULT_CASES = (("ownerfs", "upgrade_rollback"), ("dfs", "upgrade_rollback"))
CATALOG_CASES = (("ownerfs", "catalog_recovery"), ("ownerfs", "catalog_rejections"))
CATALOG_CONTROL = CATALOG_CASES[:1]


def selected_cases(requested, *, same_commit=False):
    if requested is None:
        return DEFAULT_CASES
    if requested == "ownerfs.version.old_root_command":
        return (("ownerfs", "old_root_command"),)
    if requested == DFS_IN_PLACE_CASE:
        return (("dfs", "in_place_rollback"),)
    if requested == CATALOG_CASE:
        return CATALOG_CONTROL if same_commit else CATALOG_CASES
    raise ValueError(
        f"expected {CATALOG_CASE}, {DFS_IN_PLACE_CASE}, ownerfs.version.old_root_command or an unset selector"
    )


def check_required_phases(case_id, phases):
    if case_id == DFS_IN_PLACE_CASE:
        missing = [name for name in ("baseline", "upgrade", "rollback") if name not in phases]
        if missing:
            raise ValueError(f"{case_id} missing required phases: {', '.join(missing)}")
        for name in ("baseline", "upgrade", "rollback"):
            if phases[name]["status"] != "passed":
                raise ValueError(f"{case_id} phase {name} did not pass")


def exercise(config, old_inputs, new_inputs, output, *, selection=DEFAULT_CASES):
    """Run selected scenarios with independent results and cleanup."""
    output.mkdir()
    old, new = artifact_pair(old_inputs, new_inputs, allow_same=selection == CATALOG_CONTROL)
    write_json(output / "versions.json", {"old": old, "new": new})
    entries = []
    cleanup_errors = []
    for mode, suffix in selection:
        case = Case(f"{mode}.version.{suffix}", (), mode, (), None, observe_cache=(mode == "dfs"))
        case_output = output / case.id
        case_output.mkdir()
        result = {"id": case.id, "status": "failed", "phases": {}}
        entries.append(result)
        validate(config, [case])
        cluster = Cluster(config, old_inputs, case_output, case, "afs-test-" + uuid.uuid4().hex)
        signal.alarm(480)
        try:
            if cluster.meta_store_toml != 'meta_store = "local-file"\n':
                raise Blocked("version switching requires a private local-file Meta store")
            cluster.prepare(ownerfs_bind=False)
            for role in cluster.roles:
                running_identity(cluster, role, old)
            if suffix == "old_root_command":
                retained_command(cluster, new_inputs, new, result["phases"])
            elif suffix == "catalog_recovery":
                catalog_recovery(cluster, old_inputs, new_inputs, old, new, result["phases"])
            elif suffix == "catalog_rejections":
                catalog_rejections(cluster, new_inputs, new, result["phases"])
            elif (mode, suffix) == ("dfs", "in_place_rollback"):
                dfs_in_place_rollback(cluster, old_inputs, new_inputs, old, new, result["phases"])
            else:
                exercise_switch(cluster, old_inputs, new_inputs, old, new, result["phases"])
            if all(phase["status"] == "passed" for phase in result["phases"].values()):
                check_required_phases(case.id, result["phases"])
                result["status"] = "passed"
        except (InterruptedError, TimeoutError):
            raise
        except Exception as exc:
            result["error"] = f"{type(exc).__name__}: {exc}"
            result["traceback"] = traceback.format_exc()
            if isinstance(exc, Blocked):
                result["status"] = "blocked"
        finally:
            signal.alarm(0)
            cleanup = cluster.cleanup()
            if cleanup["status"] != "PASS":
                result["status"] = "failed"
                cleanup_errors.extend(cleanup["errors"])
            write_json(output / "result.json", {"cases": entries, "cleanup_errors": cleanup_errors})
            write_json(output / "cleanup.json", {"status": "FAIL" if cleanup_errors else "PASS",
                                                  "errors": cleanup_errors})
        if cleanup_errors:
            break
    return entries, cleanup_errors
