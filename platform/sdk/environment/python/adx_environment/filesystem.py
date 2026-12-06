"""Filesystem helpers for environment v1.

Small file operations use Frontend invoke actions. Binary file and directory
copy paths prefer the ``/direct`` route so large payloads avoid JSON
envelopes. The EXECD direct route is a published environment target and remains
available under a block-network policy; invoke chunks remain the bounded
fallback for transport failures.
"""

import logging
import os
import shlex
import tarfile
import tempfile
import threading
import uuid
from typing import Iterator, List, Literal, Union, overload

from ._file_stream import FileStream
from ._transport import EnvironmentClient, EnvironmentError as SDKEnvironmentError, EnvironmentHTTPError
from .types import EntryInfo

_RPC_FILE_CHUNK_SIZE = 1024 * 1024


def _safe_extract_tar(tar: tarfile.TarFile, dest: str) -> None:
    """Extract a tar archive under ``dest``, rejecting members whose resolved
    path escapes ``dest`` (path-traversal guard; avoids unsafe extractall)."""
    dest_real = os.path.realpath(dest)
    for member in tar.getmembers():
        target = os.path.realpath(os.path.join(dest, member.name))
        if target != dest_real and not target.startswith(dest_real + os.sep):
            raise RuntimeError(f"unsafe tar member escapes destination: {member.name!r}")
        if member.issym() or member.islnk():
            # ``member.name`` 的光标校验挡不住链接目标：符号链接按链接所在目录解析，
            # 硬链接按归档根解析，二者都可以指向 dest 之外（如 /etc 或宿主机文件）。
            link_base = dest if member.islnk() else os.path.dirname(os.path.join(dest, member.name))
            link_target = os.path.realpath(os.path.join(link_base, member.linkname))
            if link_target != dest_real and not link_target.startswith(dest_real + os.sep):
                raise RuntimeError(
                    f"unsafe tar link target escapes destination: {member.name!r} -> {member.linkname!r}")
        tar.extract(member, dest)


def _tar_directory_chunks(local_path: str, chunk_size: int = 1024 * 1024) -> Iterator[bytes]:
    """Stream a directory as tar bytes without materializing a temporary archive."""
    read_fd, write_fd = os.pipe()
    errors = []

    def produce_tar() -> None:
        try:
            with os.fdopen(write_fd, "wb") as writer:
                with tarfile.open(fileobj=writer, mode="w|") as tar:
                    for name in sorted(os.listdir(local_path)):
                        tar.add(os.path.join(local_path, name), arcname=name)
        except BaseException as exc:  # propagate producer failures to consumer
            errors.append(exc)

    producer = threading.Thread(target=produce_tar, name="adx-copy-from-local-tar", daemon=True)
    producer.start()

    try:
        with os.fdopen(read_fd, "rb") as reader:
            while True:
                chunk = reader.read(chunk_size)
                if not chunk:
                    break
                yield chunk
    finally:
        producer.join()

    if errors:
        raise errors[0]


def _check(result: dict, msg: str) -> dict:
    if result.get("error"):
        raise RuntimeError(f"{msg}: {result['error']}")
    return result


def _validate_file_path(path: str) -> None:
    if not isinstance(path, str) or not path or "\0" in path:
        raise ValueError("path must be a nonempty string without NUL")


class Filesystem:
    """Client-side wrapper for filesystem operations on the remote environment."""

    def __init__(self, client: EnvironmentClient, environment_id: str):
        self._client = client
        self._sid = environment_id

    def _invoke(self, action: str, **args) -> dict:
        return self._client.invoke(self._sid, action, args)

    def _invoke_file_read(self, action: str, args: dict, timeout: float, deadline: float | None) -> dict:
        if deadline is not None:
            EnvironmentClient.download_remaining(deadline)
        try:
            result = self._client.invoke(self._sid, action, args, timeout=timeout, _deadline=deadline)
        except SDKEnvironmentError as error:
            if deadline is not None:
                EnvironmentClient.download_remaining(deadline)
            raise error
        if deadline is not None:
            EnvironmentClient.download_remaining(deadline)
        return result

    def _write_rpc_chunks(self, path: str, chunks: Iterator[bytes]) -> EntryInfo:
        offset = 0
        wrote_chunk = False
        for source_chunk in chunks:
            if not isinstance(source_chunk, bytes):
                raise TypeError("file chunks must be bytes")
            for start in range(0, len(source_chunk), _RPC_FILE_CHUNK_SIZE):
                end = start + _RPC_FILE_CHUNK_SIZE
                chunk = source_chunk[start:end]
                result = _check(
                    self._invoke(
                        "file.write_chunk",
                        path=path,
                        offset=offset,
                        data=chunk.hex(),
                    ),
                    f"Failed to write {path}",
                )
                if int(result.get("bytes_written", -1)) != len(chunk):
                    raise RuntimeError(f"Short RuntimeRPC write for {path}")
                offset += len(chunk)
                wrote_chunk = True
        if not wrote_chunk:
            _check(
                self._invoke("file.write_chunk", path=path, offset=0, data=""),
                f"Failed to write {path}",
            )
        return self.get_info(path)

    def _read_rpc_chunks(
        self, path: str, *, chunk_size: int = _RPC_FILE_CHUNK_SIZE,
        timeout: float | None = None, deadline: float | None = None,
    ) -> Iterator[bytes]:
        offset = 0
        while True:
            args = {"path": path, "offset": offset, "limit": min(chunk_size, _RPC_FILE_CHUNK_SIZE)}
            if timeout is None:
                response = self._invoke("file.read_chunk", **args)
            else:
                response = self._invoke_file_read("file.read_chunk", args, timeout, deadline)
            result = _check(
                response,
                f"Failed to read {path}",
            )
            try:
                chunk = bytes.fromhex(str(result.get("data", "")))
            except ValueError as exc:
                raise RuntimeError(f"Invalid RuntimeRPC file data for {path}") from exc
            if int(result.get("bytes_read", -1)) != len(chunk):
                raise RuntimeError(f"Invalid RuntimeRPC byte count for {path}")
            if len(chunk) > args["limit"]:
                raise RuntimeError(f"RuntimeRPC read exceeded requested size for {path}")
            if chunk:
                yield chunk
                offset += len(chunk)
            if result.get("eof"):
                return
            if not chunk:
                raise RuntimeError(f"RuntimeRPC read made no progress for {path}")

    def _run_control_command(self, command: str, operation: str) -> None:
        result = self._invoke(
            "process.exec",
            cmd=command,
            envs=None,
            cwd=None,
            timeout=300,
        )
        if int(result.get("exit_code", -1)) != 0:
            detail = result.get("stderr") or result.get("error") or "unknown error"
            raise RuntimeError(f"{operation}: {detail}")

    def _remove_control_temp(self, path: str) -> None:
        try:
            self._invoke("file.remove", path=path)
        except Exception:
            logging.getLogger(__name__).debug("Best-effort operation failed", exc_info=True)

    @overload
    def read(self, path: str, format: Literal["text"] = "text") -> str:
        """Read decoded text."""
        ...

    @overload
    def read(self, path: str, format: Literal["bytes"]) -> bytes:
        """Read the original bytes."""
        ...

    def read(self, path: str, format: str = "text") -> Union[str, bytes]:
        if format not in ("text", "bytes"):
            raise ValueError("format must be 'text' or 'bytes'")
        if self._client.direct_enabled:
            data = self._client.download_bytes_direct(self._sid, path, timeout_or_default())
        else:
            data = b"".join(self._read_rpc_chunks(path))
        if format == "bytes":
            return data
        return data.decode("utf-8", errors="replace")

    def stream_file(self, path: str, *, chunk_size: int = 262144, timeout: float | None = None) -> FileStream:
        """Stream a completed file without writing local disk or reading ahead.

        Chunks are nonempty bytes of at most ``chunk_size``. Use ``with`` or
        explicitly close on early exit. The source must remain unchanged until
        iteration completes. Check ``completed`` before publishing the result;
        closing an unfinished stream leaves it false. Direct downloads resume interrupted responses from
        the delivered offset; an ignored Range fails instead of replaying bytes.
        ``timeout`` uses the download budget (300 seconds by default); a negative
        value disables the total deadline. Metadata, retries and consumer waits
        share that budget, which starts on first iteration. Network inactivity
        uses ``ADX_DIRECT_DOWNLOAD_IDLE_TIMEOUT`` (30 seconds by default).
        """
        _validate_file_path(path)
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise ValueError("chunk_size must be a positive integer")

        def read_chunks(stream: FileStream):
            settings = EnvironmentClient.download_settings(timeout)
            total_timeout, _, deadline = settings
            metadata = self._invoke_file_read("file.stat", {"path": path}, total_timeout, deadline)
            entry = self._entry(_check(metadata, f"Failed to get info for {path}"))
            if stream.closed:
                return
            if entry.type == "dir":
                raise IsADirectoryError(path)
            # file.stat describes the symlink itself; /download follows it.
            expected_size = entry.size if entry.type == "file" else None
            if self._client.direct_enabled:
                yield from self._client.stream_file_direct(
                    self._sid, path, stream, chunk_size=chunk_size, expected_size=expected_size, settings=settings,
                )
                return
            offset = 0
            chunks = self._read_rpc_chunks(path, chunk_size=chunk_size, timeout=total_timeout, deadline=deadline)
            try:
                for chunk in EnvironmentClient.download_chunks(chunks, deadline):
                    if stream.closed:
                        return
                    offset += len(chunk)
                    if expected_size is not None and offset > expected_size:
                        raise SDKEnvironmentError(
                            "file stream exceeded expected size", code="INVALID_DOWNLOAD_RESPONSE",
                        )
                    yield chunk
                if expected_size is not None and offset != expected_size:
                    raise SDKEnvironmentError(
                        f"file stream ended at {offset} bytes, expected {expected_size}",
                        code="INVALID_DOWNLOAD_RESPONSE",
                    )
            finally:
                chunks.close()

        return FileStream(read_chunks)

    def write(self, path: str, data: Union[str, bytes]) -> EntryInfo:
        payload = data if isinstance(data, bytes) else data.encode("utf-8")
        if not self._client.direct_enabled:
            return self._write_rpc_chunks(path, iter((payload,)))
        result = self._client.upload_bytes_direct(self._sid, payload, path, timeout_or_default())
        return self._entry_from_upload(_check(result, f"Failed to write {path}"))

    def list(self, path: str, depth: int = 1) -> List[EntryInfo]:
        _validate_file_path(path)
        if (
            isinstance(depth, bool)
            or not isinstance(depth, int)
            or not 1 <= depth <= 64
        ):
            raise ValueError("depth must be an integer in 1..=64")
        try:
            result = _check(
                self._invoke("file.list", path=path, depth=depth),
                f"Failed to list {path}",
            )
        except EnvironmentHTTPError as error:
            exception = {
                "FILE_NOT_FOUND": FileNotFoundError,
                "NOT_A_DIRECTORY": NotADirectoryError,
                "PERMISSION_DENIED": PermissionError,
            }.get(error.payload.get("error_code"))
            if exception is None:
                raise
            raise exception(f"Failed to list {path}: {error}") from error
        return [
            EntryInfo(
                name=e["name"],
                path=e["path"],
                type=e["type"],
                size=e["size"],
                permissions=e["permissions"],
                modified_time=e["modified_time"],
            )
            for e in result["entries"]
        ]

    def search(
        self,
        path: str,
        pattern: str = "*",
        exclude_patterns: List[str] | None = None,
        *,
        depth: int = 64,
        max_results: int = 1000,
        max_entries: int = 100000,
        timeout_ms: int = 10000,
    ) -> List[EntryInfo]:
        """Search filenames/paths in the Environment; no client-side tree listing.

        Globs are case-sensitive and support *, ?, and character classes; * also
        matches path separators. Missing roots and file roots return no matches.
        Symbolic link directories are not followed. Exclusions filter entries,
        rather than pruning descendants. Limits fail explicitly without partial
        results. Runtime failures remain EnvironmentHTTPError exceptions.
        """
        if not isinstance(path, str) or not path or len(path.encode("utf-8")) > 4096:
            raise ValueError("path must be a nonempty string of at most 4096 UTF-8 bytes")
        if not isinstance(pattern, str) or len(pattern.encode("utf-8")) > 1024:
            raise ValueError("pattern must be a string of at most 1024 UTF-8 bytes")
        if exclude_patterns is None:
            exclude_patterns = []
        if not isinstance(exclude_patterns, list) or len(exclude_patterns) > 64:
            raise ValueError("exclude_patterns must be a list of at most 64 strings")
        if any(not isinstance(p, str) or len(p.encode("utf-8")) > 1024 for p in exclude_patterns):
            raise ValueError("exclude_patterns must contain strings of at most 1024 UTF-8 bytes")
        for name, value, maximum in (
            ("depth", depth, 64),
            ("max_results", max_results, 10000),
            ("max_entries", max_entries, 1000000),
            ("timeout_ms", timeout_ms, 30000),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
                raise ValueError(f"{name} must be an integer in 1..{maximum}")
        result = _check(
            self._invoke(
                "file.search", path=path, pattern=pattern, exclude_patterns=exclude_patterns,
                depth=depth, max_results=max_results, max_entries=max_entries, timeout_ms=timeout_ms,
            ),
            f"Failed to search {path}",
        )
        return [self._entry(entry) for entry in result["entries"]]

    def exists(self, path: str) -> bool:
        return self._invoke("file.exists", path=path)["exists"]

    def remove(self, path: str) -> None:
        _check(self._invoke("file.remove", path=path), f"Failed to remove {path}")

    def rename(self, old_path: str, new_path: str) -> EntryInfo:
        result = _check(
            self._invoke("file.rename", old_path=old_path, new_path=new_path),
            f"Failed to rename {old_path} -> {new_path}",
        )
        return self._entry(result)

    def make_dir(self, path: str, *, recursive: bool = True) -> bool:
        """Create a directory, retaining recursive creation by default.

        Explicit ``recursive=False`` is forwarded to the Runtime, which must
        support non-recursive creation. Returns False for an existing directory.
        """
        _validate_file_path(path)
        if not isinstance(recursive, bool):
            raise ValueError("recursive must be a boolean")
        if recursive:
            # Preserve the original request for existing SDK/server combinations.
            result = self._invoke("file.make_dir", path=path)
        else:
            result = self._invoke("file.make_dir", path=path, recursive=False)
        result = _check(result, f"Failed to make dir {path}")
        return result["created"]

    def get_info(self, path: str) -> EntryInfo:
        # EXECD's normalize_environment_action accepts file.stat / file.info /
        # fs.get_info — NOT file.get_info. Use file.stat. (Verified via E2E.)
        result = _check(
            self._invoke("file.stat", path=path),
            f"Failed to get info for {path}",
        )
        return self._entry(result)

    # ── bulk copy via direct HTTP or invoke chunks ────────────────

    def copy_from_local(self, local_path: str, remote_path: str) -> None:
        """Copy a local file or directory **into** the environment.

        Files use the ``/direct`` binary upload path. Directories are
        packed as a tar archive and uploaded over the same HTTP binary path.
        """
        if not os.path.exists(local_path):
            raise FileNotFoundError(f"Local source path not found: {local_path}")
        if not self._client.direct_enabled:
            if os.path.isdir(local_path):
                temp_path = f"/tmp/.adx-upload-{uuid.uuid4().hex}.tar"
                try:
                    self._write_rpc_chunks(temp_path, _tar_directory_chunks(local_path))
                    command = (
                        f"mkdir -p -- {shlex.quote(remote_path)} && "
                        f"tar -xf {shlex.quote(temp_path)} "
                        f"-C {shlex.quote(remote_path)}"
                    )
                    self._run_control_command(
                        command,
                        f"Failed to copy {local_path} to {remote_path}",
                    )
                finally:
                    self._remove_control_temp(temp_path)
                return

            def local_chunks() -> Iterator[bytes]:
                with open(local_path, "rb") as source:
                    while True:
                        chunk = source.read(_RPC_FILE_CHUNK_SIZE)
                        if not chunk:
                            return
                        yield chunk

            self._write_rpc_chunks(remote_path, local_chunks())
            return
        if os.path.isdir(local_path):
            result = self._client.upload_stream_direct(
                self._sid,
                _tar_directory_chunks(local_path),
                remote_path,
                timeout_or_default(),
                upload_type="tar",
            )
            _check(result, f"Failed to copy {local_path} to {remote_path}")
            return
        result = self._client.upload_file_direct(self._sid, local_path, remote_path, timeout_or_default())
        _check(result, f"Failed to copy {local_path} to {remote_path}")

    def copy_to_local(self, remote_path: str, local_path: str) -> None:
        """Copy a file or directory **from** the environment to the local machine.

        A direct regular-file copy checks the received size against the remote
        file metadata before replacing the destination.
        A remote directory arrives as a single tar archive that is extracted
        under ``local_path``.
        """
        entry = self.get_info(remote_path)
        if entry.type == "dir":
            os.makedirs(local_path, exist_ok=True)
            fd, tar_path = tempfile.mkstemp(suffix=".tar")
            os.close(fd)
            try:
                if self._client.direct_enabled:
                    self._client.download_file_direct(
                        self._sid,
                        remote_path,
                        tar_path,
                        timeout_or_default(),
                        download_type="tar",
                    )
                else:
                    remote_temp = f"/tmp/.adx-download-{uuid.uuid4().hex}.tar"
                    try:
                        command = f"tar -cf {shlex.quote(remote_temp)} -C {shlex.quote(remote_path)} ."
                        self._run_control_command(
                            command,
                            f"Failed to archive {remote_path}",
                        )
                        with open(tar_path, "wb") as target:
                            for chunk in self._read_rpc_chunks(remote_temp):
                                target.write(chunk)
                    finally:
                        self._remove_control_temp(remote_temp)
                with tarfile.open(tar_path, "r") as tar:
                    _safe_extract_tar(tar, local_path)
            finally:
                os.unlink(tar_path)
            return
        if not self._client.direct_enabled:
            parent = os.path.dirname(os.path.abspath(local_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            part_path = f"{local_path}.part"
            try:
                with open(part_path, "wb") as target:
                    for chunk in self._read_rpc_chunks(remote_path):
                        target.write(chunk)
                os.replace(part_path, local_path)
            finally:
                if os.path.exists(part_path):
                    os.unlink(part_path)
            return

        # file.stat reports the link itself for symlinks, while /download
        # follows the link to its target.
        expected_size = entry.size if entry.type == "file" else None
        self._client.download_file_direct(self._sid, remote_path, local_path, expected_size=expected_size)

    @staticmethod
    def _entry(result: dict) -> EntryInfo:
        return EntryInfo(
            name=result["name"],
            path=result["path"],
            type=result["type"],
            size=result["size"],
            permissions=result["permissions"],
            modified_time=result["modified_time"],
        )

    @staticmethod
    def _entry_from_upload(result: dict) -> EntryInfo:
        return EntryInfo(
            name=result.get("name", os.path.basename(result.get("path", ""))),
            path=result["path"],
            type=result.get("type", "file"),
            size=result["size"],
            permissions=result.get("permissions", ""),
            modified_time=result.get("modified_time", 0.0),
        )


def timeout_or_default() -> float:
    return float(os.environ.get("ADX_DIRECT_UPLOAD_TIMEOUT", "300"))
