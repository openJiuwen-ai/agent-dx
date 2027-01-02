"""Read commit kinds from stopped local-file Meta WALs. Product replay verifies the full records."""

import io
import json
from pathlib import Path
import sys


def take(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise ValueError("truncated Meta WAL")
    return data


def integer(stream):
    """postcard unsigned varint in the outer envelope and record prefix."""
    value = 0
    for shift in range(0, 64, 7):
        byte = take(stream, 1)[0]
        value |= (byte & 127) << shift
        if byte < 128:
            return value
    raise ValueError("invalid Meta WAL varint")


def commit_prefix(stream):
    # meta/store/journal.rs Envelope and meta/store/log.rs Record/RecordDecision.
    if integer(stream) != 3:
        raise ValueError("unsupported WAL envelope")
    take(stream, 48)  # StoreIdentity
    sequence = integer(stream)
    if integer(stream) != sequence - 1 or not integer(stream):
        raise ValueError("invalid WAL predecessor or term")
    take(stream, 32)  # previous record hash
    kind = integer(stream)
    if kind == 1:  # History
        return sequence, None
    if kind not in (0, 2) or integer(stream) != 5:
        raise ValueError("unsupported Meta decision schema")
    for _ in range(2):  # RequestKey: caller and request strings
        take(stream, integer(stream))
    if integer(stream) != 25:  # StoreOperation::DfsCommitFileVersion (txn.rs)
        return sequence, None
    return sequence, "append" if kind == 2 else "full"


def file_commits(directory):
    commits = []
    for path in sorted(directory.glob("wal-*.log")):
        with path.open("rb") as stream:
            header = take(stream, 4096)
            if not header.startswith(b"AFSW\x00\x01"):
                raise ValueError("unsupported Meta segment")
            # Read only through the newest declared tail; ignore a preallocated or torn suffix.
            _, _, end = max(tuple(int.from_bytes(header[i:i + 8], "big") for i in range(offset, offset + 24, 8))
                            for offset in (256, 320))
            if not 4096 <= end <= path.stat().st_size:
                raise ValueError("invalid WAL tail")
            while stream.tell() < end:
                length = int.from_bytes(take(stream, 4), "big")
                take(stream, 4)  # CRC
                if length < 32 or length > end - stream.tell():
                    raise ValueError("invalid WAL frame length")
                sequence, kind = commit_prefix(io.BytesIO(take(stream, length - 32)))
                take(stream, 32)  # record hash
                if kind:
                    commits.append((sequence, kind))
    return commits


if __name__ == "__main__":
    json.dump(file_commits(Path(sys.argv[1])), sys.stdout)
