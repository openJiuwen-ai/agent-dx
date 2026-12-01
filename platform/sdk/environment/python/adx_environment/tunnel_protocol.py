"""Versioned wire primitives for the environment reverse tunnel.

Control messages remain JSON. HTTP body chunks and WebSocket binary payloads
use the compact binary envelope defined by the streaming tunnel RFC.
"""

from __future__ import annotations

import struct
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from enum import IntEnum

# Tunnel protocol versions:
#   1 = legacy JSON frames with base64 bodies;
#   2 = binary streaming envelopes, window credits, resumable sessions;
#   3 = transparent continuation: pending_calls announcement and call_ack
#       receipts, cross-generation call matching (announced ids are trusted).
# Negotiation: V2 features engage when both sides speak at least
# MIN_STREAM_PROTOCOL_VERSION; the negotiated version is min(own, peer) and
# V3 frames are exchanged only when it is >= 3. ADX_TUNNEL_PROTOCOL_VERSION
# pins this side down (max-clamped) for rollback and compat testing.
PROTOCOL_VERSION = 3
MIN_STREAM_PROTOCOL_VERSION = 2
BINARY_ENVELOPE_VERSION = 1
BINARY_MAGIC = b"YD"
DEFAULT_STREAM_CHUNK_BYTES = 64 * 1024
MIN_STREAM_CHUNK_BYTES = 1024
DEFAULT_FAST_PATH_BODY_BYTES = 64 * 1024
DEFAULT_MAX_INFLIGHT = 32
MAX_INFLIGHT = 64
DEFAULT_STREAM_WINDOW_FRAMES = 16
DEFAULT_MAX_BODY_BYTES = 512 * 1024 * 1024
DEFAULT_MAX_WS_MESSAGE_BYTES = 8 * 1024 * 1024
MAX_V1_BODY_BYTES = 5 * 1024 * 1024
_END_OF_BODY = 0x01
_HAS_OFFSET = 0x02
_UUID_BYTES = 16
_HEADER = struct.Struct("!2sBBB16sBI")


def validate_max_inflight(value: int) -> int:
    """Validate the creation-time reverse-tunnel concurrency limit."""
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= MAX_INFLIGHT:
        raise ValueError(f"tunnel max_inflight must be an integer between 1 and {MAX_INFLIGHT}")
    return value


class ProtocolError(ValueError):
    """Raised when a tunnel frame violates the negotiated protocol."""


class BinaryKind(IntEnum):
    HTTP_REQUEST_DATA = 0x01
    HTTP_RESPONSE_DATA = 0x02
    WS_BINARY_DATA = 0x03


@dataclass(frozen=True)
class BinaryEnvelope:
    request_id: str
    kind: BinaryKind
    payload: bytes
    end_of_body: bool = False
    offset: int | None = None

    def encode(self, max_payload: int = DEFAULT_STREAM_CHUNK_BYTES) -> bytes:
        if len(self.payload) > max_payload:
            raise ProtocolError(f"binary payload exceeds negotiated chunk limit: {len(self.payload)} > {max_payload}")
        try:
            request_uuid = uuid.UUID(self.request_id)
        except (ValueError, AttributeError) as exc:
            raise ProtocolError("binary envelope id must be a UUID") from exc
        if self.offset is not None and self.offset < 0:
            raise ProtocolError("binary envelope offset must not be negative")
        flags = _END_OF_BODY if self.end_of_body else 0
        wire_payload = self.payload
        if self.offset is not None:
            flags |= _HAS_OFFSET
            wire_payload = struct.pack("!Q", self.offset) + wire_payload
        return (
            _HEADER.pack(
                BINARY_MAGIC,
                BINARY_ENVELOPE_VERSION,
                int(self.kind),
                _UUID_BYTES,
                request_uuid.bytes,
                flags,
                len(wire_payload),
            )
            + wire_payload
        )

    @classmethod
    def decode(
        cls,
        raw: bytes,
        max_payload: int = DEFAULT_STREAM_CHUNK_BYTES,
    ) -> "BinaryEnvelope":
        if len(raw) < _HEADER.size:
            raise ProtocolError("binary envelope is shorter than its header")
        magic, version, kind, id_length, raw_id, flags, payload_length = _HEADER.unpack_from(raw)
        if magic != BINARY_MAGIC:
            raise ProtocolError("invalid binary envelope magic")
        if version != BINARY_ENVELOPE_VERSION:
            raise ProtocolError(f"unsupported binary envelope version: {version}")
        if id_length != _UUID_BYTES:
            raise ProtocolError(f"invalid binary envelope UUID length: {id_length}")
        try:
            binary_kind = BinaryKind(kind)
        except ValueError as exc:
            raise ProtocolError(f"unknown binary envelope kind: {kind}") from exc
        if flags & ~(_END_OF_BODY | _HAS_OFFSET):
            raise ProtocolError(f"unknown binary envelope flags: {flags:#x}")
        wire_limit = max_payload + (8 if flags & _HAS_OFFSET else 0)
        if payload_length > wire_limit:
            raise ProtocolError(f"binary payload exceeds negotiated chunk limit: {payload_length} > {wire_limit}")
        header_size = _HEADER.size
        wire_payload = raw[header_size:]
        if len(wire_payload) != payload_length:
            raise ProtocolError(f"binary payload length mismatch: {len(wire_payload)} != {payload_length}")
        offset = None
        payload = wire_payload
        if flags & _HAS_OFFSET:
            if len(wire_payload) < 8:
                raise ProtocolError("offset binary envelope payload is too short")
            offset = struct.unpack("!Q", wire_payload[:8])[0]
            payload = wire_payload[8:]
        if len(payload) > max_payload:
            raise ProtocolError(f"binary payload exceeds negotiated chunk limit: {len(payload)} > {max_payload}")
        return cls(
            request_id=str(uuid.UUID(bytes=raw_id)),
            kind=binary_kind,
            payload=payload,
            end_of_body=bool(flags & _END_OF_BODY),
            offset=offset,
        )


def hello_frame(
    *,
    protocol_version: int = PROTOCOL_VERSION,
    max_stream_chunk: int = DEFAULT_STREAM_CHUNK_BYTES,
    max_inflight: int = DEFAULT_MAX_INFLIGHT,
    stream_window_frames: int = DEFAULT_STREAM_WINDOW_FRAMES,
    max_body_size: int = DEFAULT_MAX_BODY_BYTES,
    max_ws_message_size: int = DEFAULT_MAX_WS_MESSAGE_BYTES,
    resumable: bool = True,
    session_id: str | None = None,
    call_registry: bool = False,
) -> dict:
    if protocol_version <= 0:
        raise ValueError("protocol_version must be greater than zero")
    if max_stream_chunk < MIN_STREAM_CHUNK_BYTES:
        raise ValueError("max_stream_chunk must be at least 1024 bytes")
    if max_inflight <= 0:
        raise ValueError("max_inflight must be greater than zero")
    if stream_window_frames <= 0:
        raise ValueError("stream_window_frames must be greater than zero")
    if max_body_size <= 0:
        raise ValueError("max_body_size must be greater than zero")
    if max_ws_message_size <= 0:
        raise ValueError("max_ws_message_size must be greater than zero")
    if resumable and session_id is not None:
        try:
            session_id = str(uuid.UUID(session_id))
        except (ValueError, AttributeError) as exc:
            raise ValueError("resumable hello requires a UUID session_id") from exc
    frame = {
        "type": "hello",
        "protocol_version": protocol_version,
        "max_stream_chunk": max_stream_chunk,
        "max_inflight": max_inflight,
        "stream_window_frames": stream_window_frames,
        "max_body_size": max_body_size,
        "max_ws_message_size": max_ws_message_size,
    }
    if resumable:
        frame["resume"] = True
        if session_id is not None:
            frame["session_id"] = session_id
    # V3 capability bit: whether this SDK keeps a per-call registry that
    # survives session edges (the inference-wait pause wiring).  Diagnostic
    # and a future per-call replay negotiation anchor only — the execd
    # request replay after a reconnect is UNCONDITIONAL (the registry only
    # covers inference calls, so ordinary traffic must not depend on it).
    frame["call_registry"] = bool(call_registry)
    return frame


CALL_ACK_DELIVERED = "delivered"
CALL_ACK_FAILED = "failed"


def pending_calls_frame(ids: Iterable[str]) -> dict:
    """V3: execd -> SDK, the call ids still waiting after a tunnel hello.

    Sent once per established connection (including reconnects) when the
    negotiated protocol is >= 3; an empty list means nothing is waiting.
    The SDK delivers responses by these ids.
    """
    frame_ids = [str(call_id) for call_id in ids]
    if any(not call_id for call_id in frame_ids):
        raise ValueError("pending_calls ids must be non-empty strings")
    return {"type": "pending_calls", "ids": frame_ids}


def call_ack_frame(call_id: str, result: str) -> dict:
    """V3: execd -> SDK receipt for one call after its response was written
    back to the original harness connection ("delivered") or that write
    failed ("failed"). Idempotent; unacknowledged receipts are re-sent after
    a reconnect.
    """
    if not call_id:
        raise ValueError("call_ack requires a call_id")
    if result not in (CALL_ACK_DELIVERED, CALL_ACK_FAILED):
        raise ValueError(
            f"call_ack result must be {CALL_ACK_DELIVERED!r} or "
            f"{CALL_ACK_FAILED!r}: {result!r}"
        )
    return {"type": "call_ack", "id": call_id, "result": result}
