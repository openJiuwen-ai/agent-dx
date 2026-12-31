"""Environment API for adx, backed by frontend environment v1 and EXECD.

Environment lifecycle is server-side and reached through the frontend HTTP control
plane. Commands, filesystem operations, shell sessions, direct file transfer,
and reverse tunnel helpers are exposed as Python objects on ``Environment``.
"""

import contextlib
import logging
import os
import random
import re
from collections.abc import Mapping
from typing import Any, Dict, List, Optional, Tuple, Union
from urllib.parse import urlparse

from ._transport import EnvironmentClient, EnvironmentError
from .commands import Commands
from .filesystem import Filesystem
from .inference_trigger import InferenceWaitPolicy
from .inference_wait import InferenceRequestDetector
from .pty import Pty
from .scheduling import encode_affinities, instance_labels
from .shell import Shells
from .types import (
    ADX_GET_DEFAULT_TIMEOUT,
    ConnectionConfig,
    DataPlaneSecurityPolicy,
    Mount,
    ProcessUser,
    VolumeSpec,
    VolumeInfo,
    _volume_id,
    NetworkPolicy,
    Access,
    PauseResult,
    PortForwarding,
    RestartPolicy,
    PausePolicy,
    LifecycleHooks,
    RetentionPolicy,
    IdleAction,
    ResumeResult,
    S3Config,
    LocalRootfs,
    EnvironmentInfo,
    EnvironmentFailure,
    SnapshotInfo,
)

from .probes import ReadinessProbe, HealthcheckProbe
from .tunnel_protocol import DEFAULT_MAX_INFLIGHT, validate_max_inflight

logger = logging.getLogger(__name__)

DEFAULT_SCHEDULE_TIMEOUT = 30
_INIT_CALL_TIMEOUT = 30
CREATE_TIMEOUT_BUFFER = 30
_CREATE_TIMEOUT_RESERVE = _INIT_CALL_TIMEOUT + CREATE_TIMEOUT_BUFFER
_SUPPORTED_XPU_TYPES = frozenset({"gpu", "npu"})
_SNAPSHOT_RESOURCE_FIELDS = frozenset({"cpu", "memory", "cpu_limit", "mem_limit"})
_ENTRYPOINT_POLL_INTERVAL = 10.0


def _get_create_timeout(timeout: Optional[int]) -> int:
    if timeout is not None:
        value = timeout
    else:
        raw = os.environ["ADX_ENVIRONMENT_CREATE_TIMEOUT"].strip()
        try:
            value = int(raw)
        except ValueError as exc:
            raise ValueError("ADX_ENVIRONMENT_CREATE_TIMEOUT must be an integer number of seconds") from exc
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError("create_timeout must be a positive integer")
    return value


def _resolve_create_timeouts(
    create_timeout: Optional[int], schedule_timeout: Optional[int], init_timeout: int = _INIT_CALL_TIMEOUT
) -> tuple[int, int]:
    if isinstance(init_timeout, bool) or not isinstance(init_timeout, int) or not 1 <= init_timeout <= 86400:
        raise ValueError("init_timeout must be an integer between 1 and 86400")
    reserve = init_timeout + CREATE_TIMEOUT_BUFFER
    schedule_timeout_invalid = schedule_timeout is not None and (
        isinstance(schedule_timeout, bool) or not isinstance(schedule_timeout, int) or schedule_timeout <= 0
    )
    if schedule_timeout_invalid:
        raise ValueError("schedule_timeout must be a positive integer")

    resolved_schedule = DEFAULT_SCHEDULE_TIMEOUT if schedule_timeout is None else schedule_timeout
    if create_timeout is None and "ADX_ENVIRONMENT_CREATE_TIMEOUT" not in os.environ:
        resolved_create = resolved_schedule + reserve
    else:
        resolved_create = _get_create_timeout(create_timeout)

    if resolved_schedule > resolved_create:
        raise ValueError("schedule_timeout must be less than or equal to create_timeout")
    remaining_create_budget = resolved_create - resolved_schedule
    if remaining_create_budget < CREATE_TIMEOUT_BUFFER:
        raise ValueError(f"create_timeout - schedule_timeout must be at least {CREATE_TIMEOUT_BUFFER}")
    if remaining_create_budget < reserve:
        resolved_create = resolved_schedule + reserve
    return resolved_create, resolved_schedule


def _get_tunnel_connect_timeout(timeout: Optional[float]) -> float:
    if timeout is not None:
        value = float(timeout)
    else:
        raw = os.environ.get("ADX_TUNNEL_CONNECT_TIMEOUT", "60")
        try:
            value = float(raw)
        except ValueError as e:
            raise ValueError("ADX_TUNNEL_CONNECT_TIMEOUT must be a number of seconds") from e
    if value <= 0:
        raise ValueError("tunnel_connect_timeout must be greater than 0")
    return value


def _compose_gateway_url(*, gateway: str, scheme: str, path: str) -> str:
    """Compose a gateway URL from a frontend-returned path or URL.

    Frontend normally returns a path-only tunnel URL so deployments can choose
    the external gateway address locally. If the frontend returns a full URL,
    keep only its path; the SDK still owns the public gateway host and
    ws/wss scheme selection via ADX_GATEWAY_ADDRESS/ADX_GATEWAY_TLS.
    """
    if not gateway:
        raise ValueError("ADX_GATEWAY_ADDRESS or ADX_SERVER_ADDRESS must be set")
    parsed = urlparse(path)
    route = parsed.path or path
    if parsed.query:
        route = f"{route}?{parsed.query}"
    if not route.startswith("/"):
        route = f"/{route}"
    return f"{scheme}://{gateway}{route}"


def _gateway_address(connection: Optional[ConnectionConfig]) -> str:
    if connection is not None:
        return connection.gateway_address or connection.server_address
    gateway = os.environ.get("ADX_GATEWAY_ADDRESS", "").strip()
    if not gateway:
        gateway = os.environ.get("ADX_SERVER_ADDRESS", "").strip()
    if not gateway:
        raise ValueError("ADX_GATEWAY_ADDRESS or ADX_SERVER_ADDRESS must be set")
    return gateway


def _gateway_uses_tls(connection: Optional[ConnectionConfig]) -> bool:
    if connection is not None:
        return connection.gateway_use_tls if connection.gateway_address is not None else connection.use_tls
    gateway = os.environ.get("ADX_GATEWAY_ADDRESS", "").strip()
    flag = "ADX_GATEWAY_TLS" if gateway else "ADX_TLS"
    default = "0" if gateway else "1"
    return os.environ.get(flag, default).strip().lower() in (
        "1",
        "true",
        "yes",
    )


def _validate_xpu(xpu: Optional[str]) -> None:
    if xpu is None:
        return
    if not isinstance(xpu, str):
        raise TypeError("xpu must be a string or None")

    fields = xpu.split(":")
    if len(fields) != 3 or not fields[0] or not fields[2]:
        raise ValueError("xpu must have exactly three fields: type:model:count")
    if any(field != field.strip() for field in fields):
        raise ValueError("xpu fields must not contain surrounding whitespace")

    xpu_type, _, count_text = fields
    xpu_type = xpu_type.lower()
    if xpu_type not in _SUPPORTED_XPU_TYPES:
        raise ValueError(f"unsupported xpu type: {xpu_type}")
    if re.fullmatch(r"[0-9]+", count_text) is None:
        raise ValueError("xpu count must be a positive integer")
    count = int(count_text)
    if count <= 0:
        raise ValueError("xpu count must be a positive integer")


class Environment:
    """High-level environment API for adx environments.

    Usage::

        with Environment(image="python:3.12-slim", cpu=2000, memory=4096) as sb:
            sb.files.write("/tmp/hello.txt", "hello world")
            result = sb.commands.run("cat /tmp/hello.txt")
            print(result.stdout)

            sh = await sb.shells.create(cwd="/tmp")
            await sh.run("export FOO=bar")
            result = await sh.run("echo $FOO")  # → bar
    """

    @classmethod
    def create(
        cls,
        snapshot_id: Union[str, SnapshotInfo],
        **kwargs: Any,
    ) -> "Environment":
        """Create a new environment by restoring a READY reusable Snapshot.

        Source defaults and explicit resource fields use the server's current
        creation policy, including enabled oversubscription. Explicit runtime
        limits must be compatible with restoring the saved execution.
        """
        value = snapshot_id.snapshot_id if isinstance(snapshot_id, SnapshotInfo) else snapshot_id
        explicit_resource_fields = frozenset(kwargs).intersection(_SNAPSHOT_RESOURCE_FIELDS)
        return cls(
            snapshot_id=value,
            _snapshot_resource_fields=explicit_resource_fields,
            **kwargs,
        )

    @classmethod
    def list(
        cls,
        *,
        page_token: Optional[str] = None,
        page_size: Optional[int] = None,
        timeout: float = 60,
        connection: Optional[ConnectionConfig] = None,
    ) -> Tuple[List[EnvironmentInfo], str]:
        """List one directory page with bounded retries for transient read failures."""
        if page_token is not None and not isinstance(page_token, str):
            raise TypeError("page_token must be a string or None")
        if page_size is not None and (type(page_size) is not int or not 1 <= page_size <= 1000):
            raise ValueError("page_size must be between 1 and 1000")
        client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        try:
            page = client.list_environments(page_token=page_token, page_size=page_size, timeout=timeout)
            try:
                items = [EnvironmentInfo(
                    id=str(info["id"]), state=str(info["status"]), cpu=info.get("required_cpu"),
                    memory=info.get("required_mem"), image=info.get("image"),
                    checkpoint_mode=info.get("checkpointMode", "full") if info.get("status") == "paused" else None,
                    failure=EnvironmentFailure(**info["failure"]) if info.get("failure") else None,
                ) for info in page["items"]]
            except (KeyError, TypeError, ValueError) as exc:
                raise EnvironmentError("environment list returned an invalid record") from exc
            return items, str(page.get("nextPageToken") or "")
        finally:
            client.close()

    @staticmethod
    def _volume_info(payload: Mapping[str, Any]) -> VolumeInfo:
        try:
            return VolumeInfo.from_dict(payload)
        except (KeyError, TypeError, ValueError) as exc:
            raise EnvironmentError("invalid Volume response") from exc

    @classmethod
    def ensure_volume(cls, spec: VolumeSpec, *, connection: Optional[ConnectionConfig] = None) -> VolumeInfo:
        if not isinstance(spec, VolumeSpec):
            raise TypeError("spec must be VolumeSpec")
        client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        try:
            return cls._volume_info(client.ensure_volume(spec.to_dict()))
        finally:
            client.close()

    @classmethod
    def get_volume(cls, volume_id: str, *, connection: Optional[ConnectionConfig] = None) -> VolumeInfo:
        _volume_id(volume_id)
        client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        try:
            return cls._volume_info(client.get_volume(volume_id))
        finally:
            client.close()

    @classmethod
    def list_volumes(
        cls,
        *,
        page_token: Optional[str] = None,
        page_size: Optional[int] = None,
        connection: Optional[ConnectionConfig] = None,
    ) -> Tuple[List[VolumeInfo], str]:
        if page_token is not None and not isinstance(page_token, str):
            raise TypeError("page_token must be a string")
        if page_size is not None and (type(page_size) is not int or not 1 <= page_size <= 1000):
            raise ValueError("page_size must be between 1 and 1000")
        client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        try:
            payload = client.list_volumes(page_token=page_token, page_size=page_size)
            return [cls._volume_info(value) for value in payload["items"]], str(payload.get("nextPageToken") or "")
        finally:
            client.close()

    @classmethod
    def delete_volume(cls, volume_id: str, *, connection: Optional[ConnectionConfig] = None) -> None:
        _volume_id(volume_id)
        client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        try:
            client.delete_volume(volume_id)
        finally:
            client.close()

    @staticmethod
    def _snapshot_info(payload: Mapping[str, Any]) -> SnapshotInfo:
        snapshot_id = str(payload.get("snapshotId") or "")
        names = payload.get("names") or []
        if not snapshot_id or not isinstance(names, list) or not all(isinstance(name, str) for name in names):
            raise EnvironmentError("invalid reusable Snapshot response")
        mode = payload.get("mode", "full")
        if mode not in ("full", "filesystem"):
            raise EnvironmentError("invalid reusable Snapshot mode")
        return SnapshotInfo(snapshot_id=snapshot_id, names=tuple(names), mode=mode)

    @staticmethod
    def _get_snapshot(client: Any, snapshot_id: str) -> SnapshotInfo:
        return Environment._snapshot_info(client.get_snapshot(snapshot_id))

    @staticmethod
    def _list_snapshots(
        client: Any,
        *,
        name: Optional[str] = None,
        environment_id: Optional[str] = None,
        page_token: Optional[str] = None,
        page_size: Optional[int] = None,
    ) -> Tuple[List[SnapshotInfo], str]:
        payload = client.list_snapshots(
            name=name,
            environment_id=environment_id,
            page_token=page_token,
            page_size=page_size,
        )
        snapshots = payload.get("items") or []
        if not isinstance(snapshots, list):
            raise EnvironmentError("invalid reusable Snapshot list response")
        return (
            [Environment._snapshot_info(item) for item in snapshots],
            str(payload.get("nextPageToken") or ""),
        )

    @staticmethod
    def _delete_snapshot(client: Any, snapshot_id: str) -> None:
        client.delete_snapshot(snapshot_id)

    @classmethod
    def get_snapshot(cls, snapshot_id: str, *, connection: Optional[ConnectionConfig] = None) -> SnapshotInfo:
        if not isinstance(snapshot_id, str) or not snapshot_id.strip():
            raise ValueError("snapshot_id must be a non-empty string")
        client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        try:
            return cls._get_snapshot(client, snapshot_id.strip())
        finally:
            client.close()

    @classmethod
    def list_snapshots(
        cls,
        *,
        name: Optional[str] = None,
        environment_id: Optional[str] = None,
        page_token: Optional[str] = None,
        page_size: Optional[int] = None,
        connection: Optional[ConnectionConfig] = None,
    ) -> Tuple[List[SnapshotInfo], str]:
        """List reusable snapshots, optionally filtered by source Environment."""
        if name is not None and (not isinstance(name, str) or not name.strip()):
            raise ValueError("name must be a non-empty string or None")
        if environment_id is not None and (
            not isinstance(environment_id, str) or not environment_id.strip()
        ):
            raise ValueError("environment_id must be a non-empty string or None")
        if page_token is not None and not isinstance(page_token, str):
            raise TypeError("page_token must be a string or None")
        if page_size is not None:
            if isinstance(page_size, bool) or not isinstance(page_size, int):
                raise TypeError("page_size must be an integer or None")
            if page_size <= 0:
                raise ValueError("page_size must be greater than 0")
        client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        try:
            return cls._list_snapshots(
                client,
                name=name.strip() if name is not None else None,
                environment_id=(
                    environment_id.strip() if environment_id is not None else None
                ),
                page_token=page_token,
                page_size=page_size,
            )
        finally:
            client.close()

    @classmethod
    def delete_snapshot(cls, snapshot_id: str, *, connection: Optional[ConnectionConfig] = None) -> None:
        if not isinstance(snapshot_id, str) or not snapshot_id.strip():
            raise ValueError("snapshot_id must be a non-empty string")
        client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        try:
            cls._delete_snapshot(client, snapshot_id.strip())
        finally:
            client.close()

    def __init__(
        self,
        image: Optional[str] = None,
        rootfs: Optional[Union[S3Config, LocalRootfs]] = None,
        runtime: Optional[str] = None,
        cpu: int = 1000,
        memory: int = 4096,
        cpu_limit: int = 0,
        mem_limit: int = 0,
        idle_timeout: int = 300,
        schedule_timeout: int = 30,
        env: Optional[Dict[str, str]] = None,
        name: Optional[str] = None,
        cwd: Optional[str] = None,
        port_forwardings: Optional[List[Union[int, PortForwarding]]] = None,
        mounts: Optional[List[Mount]] = None,
        upstream: Optional[str] = None,
        proxy_port: int = 8766,
        tunnel_connect_timeout: Optional[float] = None,
        detached: bool = False,
        node_id: Optional[str] = None,
        *,
        tunnel_http_timeout_seconds: Optional[int] = None,
        tunnel_max_inflight: Optional[int] = None,
        rootfs_readonly: Optional[bool] = None,
        labels: Optional[Dict[str, str]] = None,
        schedule_affinities: Optional[List[Dict[str, Any]]] = None,
        snapshot_id: Optional[str] = None,
        restart_policy: Optional[RestartPolicy] = None,
        idle_action: IdleAction = IdleAction.DELETE,
        pause_policy: Optional[PausePolicy] = None,
        lifecycle_hooks: Optional[Union[LifecycleHooks, Mapping[str, Any]]] = None,
        termination_grace_period_seconds: int = 0,
        failover: bool = False,
        inherit_entrypoint: bool = False,
        prefer_image_path: Optional[bool] = None,
        process_user: Optional[ProcessUser] = None,
        readiness_probe: Optional[ReadinessProbe] = None,
        healthcheck_probe: Optional[HealthcheckProbe] = None,
        init_timeout: int = 30,
        xpu: Optional[str] = None,
        storage_mb: Optional[int] = None,
        storage_limit_mb: int = 0,
        network: Optional[NetworkPolicy] = None,
        access: Optional[Access] = None,
        data_plane_security: Optional[DataPlaneSecurityPolicy] = None,
        create_timeout: Optional[int] = None,
        connection: Optional[ConnectionConfig] = None,
        extra_config: Optional[Dict[str, Any]] = None,
        user: Optional[str] = None,
        group: Optional[str] = None,
        inference_wait_pause: Optional["InferenceWaitPolicy"] = None,
        inference_detector: Optional["InferenceRequestDetector"] = None,
        _snapshot_resource_fields: Optional[frozenset[str]] = None,
    ):
        """Create a new environment.

        Args:
            image: Container image to use (e.g. ``"python:3.12-slim"``).
            rootfs: S3-compatible EROFS configuration or a caller-prepared LocalRootfs
                path on the execution node. Local entrypoints are supplied by the caller.
            rootfs_readonly: Optional override for the deployment rootfs
                ``readonly`` default. Omitting it inherits the deployment
                setting, including when replacing the source with *image* or
                *rootfs*.
            user: Tool runtime POSIX user name or decimal UID; requires group.
                Sandboxd accepts decimal IDs; Conch also resolves POSIX names.
            group: Tool runtime POSIX group name or decimal GID. Cannot combine
                with process_user, an inherited entrypoint or a snapshot override.
            runtime: Environment isolation runtime identifier. Defaults to
                ``runsc`` and is validated by the runtime layer.
            cpu: CPU scheduling request in milli-cores (default 1000).
            memory: Memory scheduling request in MB (default 4096).
            cpu_limit: CPU cgroup limit in milli-cores (0 = same as *cpu*).
            mem_limit: Memory cgroup limit in MB (0 = same as *memory*).
            idle_timeout: Continuous client-idle window in seconds (default 300).
            idle_action: delete (default) or pause at the end of the idle window.
            pause_policy: Anonymous checkpoint retention and local/shared storage.
            restart_policy: Optional bounded node-local restart after an unexpected exit.
            lifecycle_hooks: Optional pause/resume hook mapping or ``LifecycleHooks``.
                Requires an API Server advertising ``lifecycle-hooks-v1``
                (available from SDK 0.1.0rc26).
            termination_grace_period_seconds: Graceful workload termination window
                from 0 through 3600 seconds (default 0, disabled). Requires
                an API Server advertising ``lifecycle-hooks-v1``.
            create_timeout: Logical create budget in seconds. By default it is
                derived as ``schedule_timeout + 60``. An
                ``ADX_ENVIRONMENT_CREATE_TIMEOUT`` value or a legacy explicit pair
                that leaves the former 30-second response buffer remains
                accepted; the SDK expands its effective create budget to also
                cover runtime initialization.
            schedule_timeout: Scheduling budget in seconds (default 30).
            env: Environment variables to set in the environment.
            name: Logical name for the environment instance.
            cwd: Default command directory inside the environment. Execd creates
                it and missing parents before reporting the environment ready.
            port_forwardings: Ports to forward from the environment. Each entry is
                a port number (defaults to TCP) or a ``PortForwarding`` object.
            mounts: Custom mount specifications for the environment.
            upstream: ``host:port`` or HTTP(S) URL of an SDK-side service to
                expose inside the environment.
            proxy_port: Environment-side HTTP proxy port for ``upstream``. The
                frontend derives the WebSocket tunnel port as
                ``proxy_port - 1``. Defaults to 8766.
            tunnel_connect_timeout: Seconds to wait for the tunnel WebSocket.
            tunnel_max_inflight: Maximum concurrent tunnel requests (1–64, default 32).
                Requires upstream; fixed at creation and inherited on snapshot restore.
            tunnel_http_timeout_seconds: HTTP wait for this new environment's
                Execd and TunnelClient, from 1 through 86400 seconds. Requires
                an upstream and cannot override a captured snapshot setting.
            inference_wait_pause: Pause the environment automatically while a
                streaming inference request waits for its response, and resume
                it when the response arrives; an ``InferenceWaitPolicy`` sets
                when. ``None`` (the default) keeps the tunnel as it is without
                the feature: nothing pauses or resumes on its own. Every
                request is independent — one the caller sends again is a new
                inference and may be charged again, while only a reconnect of
                the same request resumes without a second upstream call. See
                "Pausing while an inference request waits" in the README.
            inference_detector: Rule deciding which requests are streaming
                inference requests for ``inference_wait_pause``, as an
                ``InferenceRequestDetector``. The default covers POST requests
                to the OpenAI- and Anthropic-style inference paths whose JSON
                body sets ``"stream": true``.
            detached: If True, ``kill()`` / context-manager exit skips teardown.
            xpu: Optional whole-device XPU request in ``type:model:count``
                format. Leave ``model`` empty to accept any model. The first
                version supports one ``gpu`` or ``npu`` request.
            storage_mb: Writable root filesystem scheduling request in MiB.
                With an explicit cluster oversubscription policy, API Server
                instead derives the request from the effective limit and ratio.
            storage_limit_mb: Writable root filesystem hard limit in MiB.
                ``0`` uses *storage_mb*, or zero when both are omitted. With an
                explicit cluster policy, a positive limit takes precedence over
                *storage_mb*; otherwise a limit below the request is rejected.
                Snapshot restores retain the saved resource geometry.
            failover: Restore this environment on the same node from its latest
                local anonymous checkpoint after a environment failure.
            inherit_entrypoint: Start the effective ``Entrypoint`` and ``Cmd``
                configured by an image and manage it as the environment workload.
                This option is valid for fresh image or registered-template creates.
            prefer_image_path: Prefer the image PATH over the request fallback
                when True. Omitted keeps request precedence on fresh starts and
                inherits the saved setting when restoring a snapshot.
            process_user: Numeric UID/GID for sandboxd's initial process. Omitted
                preserves the base OCI user on fresh starts and inherits on restore.
                ProcessUser(uid=0, gid=0) explicitly selects root. Restored live
                credentials and compatibility checks belong to the runtime.
            readiness_probe: One-time Execd startup check. Requires
                ``inherit_entrypoint=True``; retries until first success or
                ``init_timeout``. Failure raises ``EnvironmentError`` with
                ``probe_failure`` metadata.
            healthcheck_probe: Periodic Execd check after readiness. Consecutive
                failures reaching its threshold use the existing server
                restart/failover policy. Inspect ``get_info().failure``.
            init_timeout: Execd initialization and readiness budget after backend
                preparation, in seconds,
                from 1 through 86400. Defaults to 30.
            network: Optional creation-time network policy. Omitting it allows
                unrestricted network access.
            access: Optional inline egress access configuration. Omitting it
                keeps the environment unmanaged (unrestricted egress).
                Only selected HTTP endpoints use Egress. Rules and
                their ``set_request_headers`` values follow the environment
                lifecycle and are never returned in responses.
            connection: Explicit frontend and gateway connection settings.
                Omitting it reads the existing ``ADX_*`` environment variables.
            data_plane_security: Optional per-environment ``tls`` or ``tls-token``
                policy for tunnel and port-forwarding. Unset fields inherit
                server defaults.
            extra_config: Extra environment-side configuration forwarded to sandboxd.
        """
        if not isinstance(idle_action, IdleAction):
            raise TypeError("idle_action must be an IdleAction")
        if idle_action == IdleAction.PAUSE:
            if isinstance(idle_timeout, bool) or not isinstance(idle_timeout, int) or idle_timeout <= 0:
                raise ValueError("idle pause requires a positive idle_timeout")
        if pause_policy is not None and not isinstance(pause_policy, PausePolicy):
            raise TypeError("pause_policy must be a PausePolicy")
        if lifecycle_hooks is not None:
            lifecycle_hooks = LifecycleHooks.from_value(lifecycle_hooks)
        if (
            isinstance(termination_grace_period_seconds, bool)
            or not isinstance(termination_grace_period_seconds, int)
            or not 0 <= termination_grace_period_seconds <= 3600
        ):
            raise ValueError(
                "termination_grace_period_seconds must be an integer from 0 through 3600"
            )
        self._termination_grace_period_seconds = termination_grace_period_seconds
        if image is not None and (not isinstance(image, str) or not image.strip()):
            raise ValueError("image must be a non-empty string")
        if rootfs is not None and not isinstance(rootfs, (S3Config, LocalRootfs)):
            raise TypeError("rootfs must be an S3Config or LocalRootfs")
        if image is not None and rootfs is not None:
            raise ValueError("image and rootfs are mutually exclusive")
        if rootfs_readonly is not None and not isinstance(rootfs_readonly, bool):
            raise TypeError("rootfs_readonly must be a boolean or None")
        if snapshot_id is not None and (not isinstance(snapshot_id, str) or not snapshot_id.strip()):
            raise ValueError("snapshot_id must be a non-empty string")
        if isinstance(rootfs, LocalRootfs) and snapshot_id is not None:
            raise ValueError("rootfs cannot be combined with snapshot_id")
        if (user is None) != (group is None):
            raise ValueError("user and group must both be configured")
        if user is not None:
            identity_error = "user/group require a POSIX name or numeric ID below 4294967295"
            for identity in (user, group):
                if not isinstance(identity, str) or not identity or len(identity) > 256:
                    raise ValueError(identity_error)
                if not all(c.isascii() and (c.isalnum() or c in "_-.") for c in identity):
                    raise ValueError(identity_error)
                if identity.isdecimal() and int(identity) >= 4294967295:
                    raise ValueError(identity_error)
            if inherit_entrypoint or snapshot_id is not None:
                raise ValueError("tool identity cannot override an inherited entrypoint or snapshot")
        if not isinstance(failover, bool):
            raise TypeError("failover must be a boolean")
        if not isinstance(inherit_entrypoint, bool):
            raise TypeError("inherit_entrypoint must be a boolean")
        if prefer_image_path is not None and not isinstance(prefer_image_path, bool):
            raise TypeError("prefer_image_path must be a boolean or None")
        if process_user is not None and not isinstance(process_user, ProcessUser):
            raise TypeError("process_user must be a ProcessUser or None")
        if process_user is not None and user is not None:
            raise ValueError("process_user cannot be combined with user/group")
        if inherit_entrypoint and image is None:
            raise ValueError("inherit_entrypoint requires an image rootfs")
        if inherit_entrypoint and snapshot_id is not None:
            raise ValueError("inherit_entrypoint cannot be combined with snapshot_id")
        for value, expected, label in (
            (readiness_probe, ReadinessProbe, "readiness_probe"),
            (healthcheck_probe, HealthcheckProbe, "healthcheck_probe"),
        ):
            if value is not None and type(value) is not expected:
                raise TypeError(f"{label} must be a {expected.__name__} or None")
        if (readiness_probe is not None or healthcheck_probe is not None) and not inherit_entrypoint:
            raise ValueError("workload probes require inherit_entrypoint=True")
        _resolve_create_timeouts(create_timeout, schedule_timeout, init_timeout)
        if snapshot_id is not None and rootfs_readonly is not None:
            raise ValueError("rootfs_readonly cannot be combined with snapshot_id")
        if env is not None and (
            not isinstance(env, Mapping)
            or not all(isinstance(key, str) and isinstance(value, str) for key, value in env.items())
        ):
            raise TypeError("env must map strings to strings")
        if name is not None and (not isinstance(name, str) or not name.strip()):
            raise ValueError("name must be a non-empty string")
        if cwd is not None:
            if not isinstance(cwd, str):
                raise TypeError("cwd must be a string")
            if not cwd.startswith("/"):
                raise ValueError("cwd must be an absolute POSIX path")
        if not isinstance(detached, bool):
            raise TypeError("detached must be a boolean")
        if node_id is not None:
            if not isinstance(node_id, str):
                raise TypeError("node_id must be a string")
            if not node_id:
                raise ValueError("node_id cannot be empty string")
        _validate_xpu(xpu)
        if storage_mb is not None:
            if isinstance(storage_mb, bool) or not isinstance(storage_mb, int):
                raise TypeError("storage_mb must be an integer or None")
            if storage_mb <= 0:
                raise ValueError("storage_mb must be greater than 0")
        if isinstance(storage_limit_mb, bool) or not isinstance(storage_limit_mb, int):
            raise TypeError("storage_limit_mb must be an integer")
        if storage_limit_mb < 0:
            raise ValueError("storage_limit_mb must be 0 or greater")
        if network is not None and not isinstance(network, NetworkPolicy):
            raise TypeError("network must be a NetworkPolicy or None")
        if access is not None and not isinstance(access, Access):
            raise TypeError("access must be an Access or None")
        if connection is not None and not isinstance(connection, ConnectionConfig):
            raise TypeError("connection must be a ConnectionConfig or None")
        if data_plane_security is not None and not isinstance(data_plane_security, DataPlaneSecurityPolicy):
            raise TypeError("data_plane_security must be a DataPlaneSecurityPolicy or None")
        if mounts is None:
            mount_list: List[Mount] = []
        else:
            if isinstance(mounts, (str, bytes)):
                raise TypeError("mounts must be a sequence of Mount objects")
            mount_list = list(mounts)
            if not all(isinstance(mount, Mount) for mount in mount_list):
                raise TypeError("mounts must contain only Mount objects")
        if upstream is not None and (not isinstance(upstream, str) or not upstream.strip()):
            raise ValueError("upstream must be a non-empty address")
        if isinstance(proxy_port, bool) or not isinstance(proxy_port, int):
            raise TypeError("proxy_port must be an integer")
        if not 2 <= proxy_port <= 65535:
            raise ValueError("proxy_port must be between 2 and 65535")

        if tunnel_max_inflight is not None:
            validate_max_inflight(tunnel_max_inflight)
            if upstream is None:
                raise ValueError("tunnel_max_inflight requires upstream")
            if snapshot_id is not None:
                raise ValueError("tunnel_max_inflight cannot be combined with snapshot_id")
        if tunnel_http_timeout_seconds is not None:
            if type(tunnel_http_timeout_seconds) is not int or not 1 <= tunnel_http_timeout_seconds <= 86400:
                raise ValueError("tunnel_http_timeout_seconds must be an integer between 1 and 86400")
            if upstream is None:
                raise ValueError("tunnel_http_timeout_seconds requires upstream")
            if snapshot_id is not None:
                raise ValueError("tunnel_http_timeout_seconds cannot be combined with snapshot_id")

        # ── port_forwardings ──────────────────────────────────────────────
        self._forwarded_ports: set = set()
        pf_ports: List[str] = []
        if port_forwardings:
            if isinstance(port_forwardings, (str, bytes)):
                raise TypeError("port_forwardings must contain integers or PortForwarding objects")
            ports: List[int] = []
            for forwarding in port_forwardings:
                if isinstance(forwarding, PortForwarding):
                    port = forwarding.port
                else:
                    port = forwarding
                if isinstance(port, bool) or not isinstance(port, int):
                    raise TypeError("forwarded port must be an integer or PortForwarding object")
                if not 1 <= port <= 65535:
                    raise ValueError("forwarded port must be between 1 and 65535")
                ports.append(port)
            if len(set(ports)) != len(ports):
                raise ValueError("port_forwardings must not contain duplicate ports")
            self._forwarded_ports.update(ports)
            pf_ports.extend(str(port) for port in ports)
        if upstream is not None:
            conflicts = self._forwarded_ports.intersection({proxy_port - 1, proxy_port})
            if conflicts:
                rendered = ", ".join(str(port) for port in sorted(conflicts))
                raise ValueError(f"reverse tunnel ports conflict with port_forwardings: {rendered}")

        # ── reverse tunnel ────────────────────────────────────────────────
        self._tunnel_client = None
        self._tunnel_url = f"http://127.0.0.1:{proxy_port}"
        self._closed = False
        self._upstream = upstream

        # ── build create body ─────────────────────────────────────────────
        resolved_create_timeout, resolved_schedule_timeout = _resolve_create_timeouts(
            create_timeout, schedule_timeout, init_timeout
        )
        body: Dict[str, Any] = {
            "namespace": "default",
            "snapshotId": snapshot_id.strip() if snapshot_id is not None else None,
            "failover": failover,
            "idleTimeoutSeconds": idle_timeout,
            "idleAction": idle_action.value,
            "createTimeoutSeconds": resolved_create_timeout,
            "scheduleTimeoutSeconds": resolved_schedule_timeout,
            "initCallTimeoutSeconds": init_timeout,
            "rootfs": ({"runtime": runtime} if runtime is not None else {}),
        }
        if body["snapshotId"] is None:
            del body["snapshotId"]
        if pause_policy is not None:
            body["pauseOptions"] = pause_policy.to_dict()
        if lifecycle_hooks is not None and not lifecycle_hooks.is_empty():
            body["lifecycleHooks"] = lifecycle_hooks.to_wire()
        if termination_grace_period_seconds > 0:
            body["terminationGracePeriodSeconds"] = termination_grace_period_seconds
        if restart_policy is not None:
            if not isinstance(restart_policy, RestartPolicy):
                raise TypeError("restart_policy must be a RestartPolicy")
            body["restartPolicy"] = restart_policy.to_dict()
        if user is not None:
            body["user"] = user
            body["group"] = group
        if cwd is not None:
            body["cwd"] = cwd
        if inherit_entrypoint:
            body["inheritEntrypoint"] = True
        if prefer_image_path is not None:
            body["preferImagePath"] = prefer_image_path
        if process_user is not None:
            body["processUser"] = process_user.to_dict()
        if readiness_probe is not None:
            body["readinessProbe"] = readiness_probe.to_dict()
        if healthcheck_probe is not None:
            body["healthcheckProbe"] = healthcheck_probe.to_dict()
        if image:
            body["rootfs"].update(
                {
                    "type": "image",
                    "imageurl": image,
                }
            )
        elif isinstance(rootfs, LocalRootfs):
            body["rootfs"].update({"type": "local", "path": rootfs.path})
        elif rootfs:
            body["rootfs"].update(
                {
                    "type": "s3",
                    "storageInfo": rootfs.to_dict(),
                }
            )
        if rootfs_readonly is not None:
            body["rootfs"]["readonly"] = rootfs_readonly
        if name:
            body["name"] = name
        resource_values = {
            "cpu": cpu,
            "memory": memory,
            "cpu_limit": cpu_limit,
            "mem_limit": mem_limit,
        }
        serialized_resource_fields = (
            _SNAPSHOT_RESOURCE_FIELDS
            if snapshot_id is None or _snapshot_resource_fields is None
            else _snapshot_resource_fields
        )
        for field in ("cpu", "memory", "cpu_limit", "mem_limit"):
            if field in serialized_resource_fields:
                body[field] = resource_values[field]
        if xpu is not None:
            body["xpu"] = xpu
        if storage_mb is not None:
            body["storageMb"] = storage_mb
        body["storage_limit_mb"] = storage_limit_mb
        if env:
            body["env"] = dict(env)
        placement = encode_affinities(schedule_affinities, node_id)
        if placement:
            body["scheduleAffinities"] = placement
        if labels is not None:
            body["labels"] = instance_labels(labels)
        if mount_list:
            body["mounts"] = [mount.to_dict() for mount in mount_list]
        if network is not None and not network.is_empty:
            body["network"] = network.to_dict()
        if access is not None:
            body["access"] = access.to_dict()
        if data_plane_security is not None and data_plane_security.to_dict():
            body["dataPlane"] = data_plane_security.to_dict()
        if extra_config:
            body["extra_config"] = dict(extra_config)
        if detached:
            body["lifecycle"] = "detached"
        if upstream is not None:
            # Frontend derives the WebSocket port as proxyPort - 1, owns both
            # forwarded ports and EXECD_TUNNEL_* env injection, then returns a
            # stable /tunnel/{safeID} URL path.
            body["tunnel"] = {"enabled": True, "proxyPort": proxy_port}
            if tunnel_http_timeout_seconds is not None:
                body["tunnel"]["httpTimeoutSeconds"] = tunnel_http_timeout_seconds
            if tunnel_max_inflight is not None:
                body["tunnel"]["maxInflight"] = tunnel_max_inflight

        self._detached = detached
        self._image = image
        self._cpu = cpu
        self._memory = memory
        self._cwd = cwd
        # A snapshot inherits this setting on the server; the create argument
        # does not describe its captured process. Discover it via Execd polling.
        self._inherit_entrypoint: Optional[bool] = None if snapshot_id is not None else inherit_entrypoint
        self._entrypoint_exit_info: Optional[Dict[str, Any]] = None

        # ── ports: user port_forwardings only ─────────────────────────────
        # Frontend owns EXECD_HTTP_PORT=50090 and its environment network mapping for
        # /direct. SDK callers should not expose that internal control port.
        if connection is None:
            self._client = EnvironmentClient(connection=connection) if connection is not None else EnvironmentClient()
        else:
            self._client = EnvironmentClient(connection=connection)
        self._connection = connection
        if pf_ports:
            body["ports"] = pf_ports

        self._sid = ""
        self._newly_created = False
        try:
            if readiness_probe is not None or healthcheck_probe is not None:
                self._client.require_workload_probes()
            if tunnel_http_timeout_seconds is not None:
                self._client.require_tunnel_http_timeout()
            if tunnel_max_inflight is not None:
                self._client.require_tunnel_concurrency()
            if access is not None:
                self._client.require_inline_access()
            if (lifecycle_hooks is not None and not lifecycle_hooks.is_empty()) or (
                termination_grace_period_seconds > 0
            ):
                self._client.require_lifecycle_hooks()
            create_info = self._create(body)
            environment_id = create_info.get("environmentId")
            if not isinstance(environment_id, str) or not environment_id:
                raise RuntimeError(f"create response missing environment id: {create_info}")
            self._sid = environment_id
            self._newly_created = create_info.get("newlyCreated") is True

            # ── reverse tunnel: connect after environment is running ──────────
            if upstream is not None:
                # Build the tunnel WebSocket URL via the environment gateway.
                # The route owns the internal tunnel control-port mapping.
                gateway = _gateway_address(self._connection)

                tunnel_info = create_info.get("tunnel") or {}
                if not isinstance(tunnel_info, dict):
                    tunnel_info = {}
                confirmed_inflight = tunnel_info.get("maxInflight")
                if tunnel_max_inflight is not None and confirmed_inflight != tunnel_max_inflight:
                    raise RuntimeError("Environment API did not confirm the requested tunnel concurrency")
                max_inflight = DEFAULT_MAX_INFLIGHT if confirmed_inflight is None else confirmed_inflight
                validate_max_inflight(max_inflight)
                confirmed_timeout = tunnel_info.get("httpTimeoutSeconds")
                if tunnel_http_timeout_seconds is not None and confirmed_timeout != tunnel_http_timeout_seconds:
                    raise RuntimeError("Environment API did not confirm the requested tunnel HTTP timeout")
                self._tunnel_url = tunnel_info.get("proxyUrl") or f"http://127.0.0.1:{proxy_port}"
                tunnel_url = tunnel_info.get("url") or tunnel_info.get("path")
                safe_id = self._client._safe_id(self._sid)
                tls = _gateway_uses_tls(self._connection)
                ws_scheme = "wss" if tls else "ws"
                tunnel_ws_url = _compose_gateway_url(
                    gateway=gateway,
                    scheme=ws_scheme,
                    path=tunnel_url or f"/tunnel/{safe_id}",
                )
                connect_timeout = _get_tunnel_connect_timeout(tunnel_connect_timeout)

                from .tunnel_client import TunnelClient

                # Only carry the JWT over a TLS tunnel. Plaintext mode is for
                # auth-disabled local/dev frontends.
                tunnel_token = self._client.token if tls else None
                timeout_options = {} if confirmed_timeout is None else {"http_timeout_seconds": confirmed_timeout}
                iwp_kwargs: Dict[str, Any] = {}
                if inference_wait_pause is not None:
                    # Inference-wait pause wiring: the
                    # SDK owns detection/trigger/parking; the callables are
                    # late-bound so the client is fully constructed first.
                    iwp_kwargs = {
                        "inference_wait_policy": inference_wait_pause,
                        "inference_pause": self.pause,
                        "inference_resume": self.resume,
                        "inference_status": self._probe_environment_state,
                        "inference_detector": inference_detector,
                    }
                self._tunnel_client = TunnelClient(
                    upstream,
                    token=tunnel_token,
                    environment_id=self._sid,
                    max_inflight=max_inflight,
                    **timeout_options,
                    **iwp_kwargs,
                )
                logger.info(
                    "Starting TunnelClient: environment_id=%s name=%s url=%s timeout=%.1fs",
                    safe_id,
                    name or "",
                    tunnel_ws_url,
                    connect_timeout,
                )
                if self._tunnel_client.start(tunnel_ws_url, timeout=connect_timeout):
                    logger.info(
                        "TunnelClient connected: environment_id=%s name=%s",
                        safe_id,
                        name or "",
                    )
                else:
                    self._tunnel_client.stop()
                    self._tunnel_client = None
                    raise RuntimeError(
                        "TunnelClient connection timeout after "
                        f"{connect_timeout:.1f}s: environment_id={safe_id} "
                        f"name={name or ''} url={tunnel_ws_url}. "
                        "The tunnel route may be missing or not ready."
                    )

            self._files = Filesystem(self._client, self._sid)
            self._commands = Commands(self._client, self._sid, default_cwd=self._cwd)
            self._shells = Shells(self._client, self._sid, default_cwd=self._cwd)
            self._pty = Pty(self._sid, connection=self._connection)
        except Exception:
            if self._tunnel_client is not None:
                try:
                    self._tunnel_client.stop()
                except Exception as cleanup_error:
                    logger.warning(
                        "tunnel rollback failed: environment_id=%s error=%s",
                        self._sid,
                        cleanup_error,
                    )
                self._tunnel_client = None
            try:
                if self._sid and self._newly_created:
                    self._delete_remote()
            except Exception as cleanup_error:
                logger.warning(
                    "environment rollback failed: environment_id=%s error=%s",
                    self._sid,
                    cleanup_error,
                )
            try:
                self._client.close()
            except Exception as cleanup_error:
                logger.warning(
                    "client rollback failed: environment_id=%s error=%s",
                    self._sid,
                    cleanup_error,
                )
            self._closed = True
            raise

    @classmethod
    def from_id(
        cls,
        environment_id: str,
        *,
        connection: Optional[ConnectionConfig] = None,
        require_running: bool = True,
    ) -> "Environment":
        """Reconstruct a local handle for an existing environment by ID.

        The returned object owns only its local clients. ``close()`` never
        deletes the remote environment; use :meth:`delete` for explicit teardown.
        ``require_running=False`` additionally attaches to a paused environment
        so the caller can resume it explicitly. Every other non-running state
        is still rejected.
        """
        if not isinstance(environment_id, str) or not environment_id.strip():
            raise ValueError("environment_id must be a non-empty string")
        if connection is not None and not isinstance(connection, ConnectionConfig):
            raise TypeError("connection must be a ConnectionConfig or None")

        client = EnvironmentClient() if connection is None else EnvironmentClient(connection=connection)
        try:
            info = client.environment_info(environment_id)
            status = str(info.get("status", "")).lower()
            if status != "running" and (require_running or status != "paused"):
                raise RuntimeError(f"environment {environment_id} is not running: {info.get('status', 'unknown')}")
            environment = cls.__new__(cls)
            environment._sid = environment_id
            environment._newly_created = False
            environment._client = client
            environment._connection = connection
            environment._detached = True
            environment._closed = False
            environment._image = info.get("image")
            environment._cpu = info.get("required_cpu")
            environment._memory = info.get("required_mem")
            environment._cwd = None
            environment._inherit_entrypoint = None
            environment._entrypoint_exit_info = None
            environment._forwarded_ports = set()
            environment._tunnel_client = None
            environment._tunnel_url = ""
            environment._upstream = None
            environment._files = Filesystem(client, environment_id)
            environment._commands = Commands(client, environment_id)
            environment._shells = Shells(client, environment_id)
            environment._pty = Pty(environment_id, connection=connection)
            return environment
        except Exception:
            client.close()
            raise

    # ── sub-resources ──────────────────────────────────────────────────

    @property
    def files(self):
        return self._files

    @property
    def commands(self):
        return self._commands

    @property
    def shells(self):
        return self._shells

    @property
    def pty(self):
        return self._pty

    @property
    def newly_created(self) -> bool:
        """Whether this logical create owns a confirmed new remote instance.

        Reuse, attachment and responses without an explicit ownership bit are
        false. Only a true value permits automatic initialization rollback.
        Explicit ``delete`` and ``kill`` keep their documented semantics.
        """
        return self._newly_created

    @property
    def id(self) -> str:
        """Environment ID assigned by the frontend."""
        return self._sid

    @property
    def environment_id(self) -> str:
        return self._sid

    # ── port forwarding ─────────────────────────────────────────────────

    def get_port_url(self, port: int) -> str:
        """Return the external URL to reach a forwarded port.

        URL format: ``http(s)://{gateway}/{environment_id}/{port}``. TLS is
        selected from the environment's resolved gateway connection settings.
        """
        if port not in self._forwarded_ports:
            raise ValueError(f"Port {port} is not in forwarded ports: {self._forwarded_ports}")
        connection = getattr(self, "_connection", None)
        gateway = _gateway_address(connection)
        safe_id = self._client._safe_id(self._sid)
        if connection is not None:
            tls = _gateway_uses_tls(connection)
        elif os.environ.get("ADX_GATEWAY_ADDRESS", "").strip():
            tls = os.environ.get("ADX_GATEWAY_TLS", "0").strip().lower() in (
                "1",
                "true",
                "yes",
            )
        else:
            tls = os.environ.get("ADX_TLS", "1").strip().lower() in (
                "1",
                "true",
                "yes",
            )
        scheme = "https" if tls else "http"
        return f"{scheme}://{gateway}/{safe_id}/{port}"

    def get_port_auth_headers(self) -> Dict[str, str]:
        """Return gateway authentication headers compatible with Frontend and Ingress.

        Deployments with anonymous port-forwarding can omit this header. When
        the gateway policy requires authentication, or when callers want tenant
        binding in optional mode, pass the returned mapping to the HTTP client.
        """
        token = self._client.token
        return {"Authorization": f"Bearer {token}", "X-Auth": token}

    # ── reverse tunnel ──────────────────────────────────────────────────

    def get_tunnel_url(self) -> str:
        """Return the internal HTTP proxy URL for environment code.

        Returns:
            str: e.g. "http://127.0.0.1:8766"
        Raises:
            RuntimeError: if no reverse tunnel was configured.
        """
        if self._upstream is None:
            raise RuntimeError("No upstream configured. Pass upstream= to Environment().")
        return self._tunnel_url

    def _create(self, body: Dict[str, Any]) -> Dict[str, Any]:
        create_info = getattr(self._client, "create_info", None)
        if callable(create_info):
            return create_info(body)
        sid = self._client.create(body)
        return getattr(self._client, "last_create", None) or {"environmentId": sid}

    def wait_entrypoint(self) -> int:
        """Wait for the inherited image startup process to exit.

        Each request is a bounded long poll so frontend and gateway request
        deadlines are never used as an unbounded wait. Signal exits use the
        conventional ``128 + signal`` code. Full terminal details remain
        available through :attr:`entrypoint_exit_info`. Snapshot and attached
        handles query the captured Execd state; an environment without a managed
        entrypoint returns an EnvironmentError from that query.
        """
        if self._inherit_entrypoint is False:
            raise RuntimeError("inherit_entrypoint was not enabled for this environment")
        if self._closed:
            raise RuntimeError("environment is closed")

        while True:
            poll_wait = _ENTRYPOINT_POLL_INTERVAL * (0.7 + random.random() * 0.6)
            result = self._client.invoke(
                self._sid,
                "entrypoint.poll",
                {"wait_timeout": poll_wait},
                timeout=max(1, int(poll_wait + 1)),
            )
            status = result.get("status")
            if status == "running":
                self._inherit_entrypoint = True
                continue
            if status == "exited":
                self._inherit_entrypoint = True
                self._entrypoint_exit_info = dict(result)
                exit_code = result.get("shell_exit_code", result.get("exit_code"))
                if isinstance(exit_code, bool) or not isinstance(exit_code, int):
                    raise EnvironmentError(f"entrypoint exit response missing exit code: {result}")
                return exit_code
            if status == "error":
                raise EnvironmentError(str(result.get("message") or "entrypoint polling failed"))
            raise EnvironmentError(f"invalid entrypoint poll response: {result}")

    @property
    def entrypoint_exit_info(self) -> Optional[Dict[str, Any]]:
        """Structured terminal status cached by :meth:`wait_entrypoint`."""
        if self._entrypoint_exit_info is None:
            return None
        return dict(self._entrypoint_exit_info)

    # ── lifecycle ──────────────────────────────────────────────────────

    def is_running(self) -> bool:
        if self._closed:
            return False
        try:
            info = self._client.environment_info(self._sid)
            return info.get("status") == "running"
        except Exception:
            return False

    def get_info(self) -> EnvironmentInfo:
        info = self._client.environment_info(self._sid)
        return EnvironmentInfo(
            id=str(info.get("id") or self._sid),
            state=str(info.get("status") or "stopped"),
            cpu=info.get("required_cpu", self._cpu),
            memory=info.get("required_mem", self._memory),
            image=info.get("image", self._image),
            checkpoint_mode=info.get("checkpointMode", "full") if info.get("status") == "paused" else None,
            failure=EnvironmentFailure(**info["failure"]) if info.get("failure") else None,
        )

    def create_snapshot(
        self,
        *,
        name: Optional[str] = None,
        timeout_seconds: int = ADX_GET_DEFAULT_TIMEOUT,
        mode: str = "full",
    ) -> SnapshotInfo:
        """Create a non-expiring reusable Snapshot and keep this environment running."""
        if mode not in ("full", "filesystem"):
            raise ValueError("mode must be full or filesystem")
        if self._closed:
            raise RuntimeError("environment is closed")
        if name is not None and (not isinstance(name, str) or not name.strip()):
            raise ValueError("name must be a non-empty string or None")
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int):
            raise ValueError("timeout_seconds must be a positive integer")
        if timeout_seconds <= 0 or timeout_seconds > 3600:
            raise ValueError("timeout_seconds must be between 1 and 3600")
        mode_args = {} if mode == "full" else {"mode": mode}
        tunnel = getattr(self, "_tunnel_client", None)
        with tunnel.checkpoint_inflight() if tunnel is not None else contextlib.nullcontext():
            snapshot = self._snapshot_info(
                self._client.create_snapshot(
                    self._sid,
                    name=name.strip() if name is not None else None,
                    timeout_seconds=timeout_seconds,
                    **mode_args,
                )
            )
        if snapshot.mode != mode:
            raise EnvironmentError("snapshot response mode differs from the request")
        return snapshot

    def _probe_environment_state(self) -> str:
        """Control-plane state probe for the inference-wait wiring.

        Used by the TunnelClient's reconnect-suppression poll:
        must be a cheap, blocking control-plane query returning the lowercase
        lifecycle state; errors yield "" (unknown — never treated as Running).
        """
        try:
            info = self._client.environment_info(self._sid)
        except Exception:
            return ""
        if isinstance(info, Mapping):
            # The /api/instances view serializes the lifecycle as "status"
            # (the same key attach/is_running/get_info read); anything else
            # leaves the probe unknown so the suppression poll holds.
            return str(info.get("status", "")).lower()
        return ""

    def pause(
        self,
        retention: Optional[RetentionPolicy] = None,
        *,
        timeout_seconds: int = ADX_GET_DEFAULT_TIMEOUT,
        mode: str = "full",
    ) -> PauseResult:
        """Pause and return a validated checkpoint with committed metadata.

        Local-only files are immediately readable on the owning node, without
        forced filesystem writeback. Remote storage completes its upload.
        """
        if retention is not None and not isinstance(retention, RetentionPolicy):
            raise TypeError("retention must be a RetentionPolicy")
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int):
            raise ValueError("timeout_seconds must be a positive integer")
        if timeout_seconds <= 0 or timeout_seconds > 3600:
            raise ValueError("timeout_seconds must be between 1 and 3600")
        if mode not in ("full", "filesystem"):
            raise ValueError("mode must be full or filesystem")
        if self._closed:
            raise RuntimeError("environment is closed")
        mode_args = {} if mode == "full" else {"mode": mode}
        result = self._client.pause(
            self._sid,
            retention.to_dict() if retention is not None else None,
            timeout_seconds=timeout_seconds,
            **mode_args,
        )
        pause = PauseResult(
            environment_id=str(result.get("environmentId") or ""),
            snapshot_id=str(result.get("snapshotId") or ""),
            size=int(result.get("size") or 0),
            state=str(result.get("state") or ""),
            mode=result.get("mode", "full"),
            expires_at=int(result["expiresAt"]) if result.get("expiresAt") is not None else None,
        )
        pause_result_invalid = (
            pause.environment_id != self._sid
            or pause.state != "paused"
            or pause.mode != mode
            or not pause.snapshot_id
            or pause.size <= 0
            or "expiresAt" not in result
            or (pause.expires_at is not None and pause.expires_at <= 0)
        )
        if pause_result_invalid:
            raise EnvironmentError("pause response is not an authoritative PAUSED result")
        return pause

    def resume(self) -> ResumeResult:
        """Synchronously resume this environment and return the RUNNING route."""
        if self._closed:
            raise RuntimeError("environment is closed")
        result = self._client.resume(self._sid)
        mappings = result.get("portMappings") or {}
        if not isinstance(mappings, Mapping):
            raise RuntimeError("resume response portMappings must be an object")
        resume = ResumeResult(
            environment_id=str(result.get("environmentId") or ""),
            state=str(result.get("state") or ""),
            route_address=str(result.get("routeAddress") or ""),
            function_proxy_id=str(result.get("functionProxyId") or ""),
            node_id=str(result.get("nodeId") or ""),
            port_mappings={str(key): int(value) for key, value in mappings.items()},
        )
        resume_result_invalid = (
            resume.environment_id != self._sid
            or resume.state != "running"
            or not resume.route_address
            or not resume.function_proxy_id
        )
        if resume_result_invalid:
            raise EnvironmentError("resume response is not an authoritative RUNNING result")
        return resume

    def reload(self) -> bool:
        """Restore this environment from its latest local anonymous checkpoint."""
        if self._closed:
            return False
        try:
            return bool(self._client.reload(self._sid).get("success", False))
        except EnvironmentError:
            return False

    def update_network_policy(self, policy: Optional[NetworkPolicy]) -> None:
        """Atomically replace this environment's complete network policy.

        Passing None or an empty NetworkPolicy clears the policy and restores
        unrestricted networking. After acknowledgement, this client's active
        tunnel reconnects asynchronously to refresh connection tracking.
        """
        if policy is not None and not isinstance(policy, NetworkPolicy):
            raise TypeError("policy must be a NetworkPolicy or None")
        if self._closed:
            raise RuntimeError("environment is closed")
        body = {} if policy is None or policy.is_empty else policy.to_dict()
        tunnel = getattr(self, "_tunnel_client", None)
        with tunnel.policy_update() if tunnel is not None else contextlib.nullcontext():
            result = self._client.update_network_policy(self._sid, body)
            if not bool(result.get("success", False)):
                raise EnvironmentError("network policy update was not acknowledged")
            if tunnel is not None:
                tunnel.reconnect()

    def _close(self, *, delete_remote: bool) -> None:
        if self._closed:
            return
        self._closed = True
        if self._tunnel_client is not None:
            try:
                self._tunnel_client.stop()
            except Exception as e:
                logger.debug("tunnel cleanup during close failed: %s", e)
            self._tunnel_client = None
        try:
            self._shells.close()
        except Exception as e:
            logger.debug("shell cleanup during close failed: %s", e)
        try:
            self._pty._close()
        except Exception as e:
            logger.debug("PTY cleanup during close failed: %s", e)
        try:
            if delete_remote and not self._detached:
                self._delete_remote()
        finally:
            self._client.close()

    def _delete_remote(self) -> None:
        grace = getattr(self, "_termination_grace_period_seconds", 0)
        if grace:
            self._client.delete(self._sid, grace_period_seconds=grace)
        else:
            self._client.delete(self._sid)

    def close(self) -> None:
        """Release local clients without deleting the remote environment.

        This operation is idempotent. Use :meth:`kill` when the same handle
        should also delete a non-detached remote environment.
        """

        self._close(delete_remote=False)

    def kill(self) -> None:
        """Release local clients and delete a non-detached remote environment."""

        self._close(delete_remote=True)

    @classmethod
    def delete(
        cls,
        environment_id: str,
        *,
        connection: Optional[ConnectionConfig] = None,
        grace_period_seconds: int = 0,
    ) -> None:
        if connection is not None and not isinstance(connection, ConnectionConfig):
            raise TypeError("connection must be a ConnectionConfig or None")
        if (
            isinstance(grace_period_seconds, bool)
            or not isinstance(grace_period_seconds, int)
            or not 0 <= grace_period_seconds <= 3600
        ):
            raise ValueError("grace_period_seconds must be an integer from 0 through 3600")
        if connection is None:
            client = EnvironmentClient()
        else:
            client = EnvironmentClient(connection=connection)
        try:
            if grace_period_seconds:
                client.delete(environment_id, grace_period_seconds=grace_period_seconds)
            else:
                client.delete(environment_id)
        finally:
            client.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        if exc_type is None:
            self.kill()
        else:
            try:
                self.kill()
            except Exception as cleanup_error:
                logger.warning("environment context cleanup failed: %s", cleanup_error)
