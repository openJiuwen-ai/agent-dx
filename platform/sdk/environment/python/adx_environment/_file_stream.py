"""A closeable pull stream with no producer thread or prefetched file data."""

from __future__ import annotations

import threading
from contextlib import closing, contextmanager
from typing import Any, Callable, Generator, Iterator, Optional

import httpx


class FileStream(Iterator[bytes]):
    """Single-reader byte stream supporting ``close()`` and ``with``.

    Closing from another thread closes an active response and stops subsequent
    reads. An in-progress network operation can take until its transport timeout
    to return. The reader owns generator cleanup while a read is in progress.
    """

    def __init__(self, source: Callable[[FileStream], Generator[bytes, None, None]]) -> None:
        self._lock = threading.Lock()
        self._stopped = threading.Event()
        self._reading = False
        self._completed = False
        self._response: Optional[httpx.Response] = None
        self._source: Optional[Generator[bytes, None, None]] = self._read_chunks(source)

    @property
    def closed(self) -> bool:
        """Whether the stream was closed, exhausted, or failed."""
        return self._stopped.is_set()

    @property
    def completed(self) -> bool:
        """Whether iteration finished successfully, including length checks."""
        with self._lock:
            return self._completed

    def __iter__(self) -> FileStream:
        return self

    def __next__(self) -> bytes:
        with self._lock:
            if self._reading:
                raise RuntimeError("file stream supports only one reader")
            self._reading = True
            source = self._source if self._source is not None else iter(())
        try:
            return next(source)
        finally:
            with self._lock:
                self._reading = False
            if self.closed:
                self._release()

    def _read_chunks(
        self, source: Callable[[FileStream], Generator[bytes, None, None]],
    ) -> Generator[bytes, None, None]:
        try:
            if self.closed:
                return
            with closing(source(self)) as chunks:
                for chunk in chunks:
                    if self.closed:
                        return
                    yield chunk
                    if self.closed:
                        return
            with self._lock:
                if not self.closed:
                    self._completed = True
        except Exception as error:
            if not self.closed:
                raise error
        finally:
            self._stopped.set()

    def close(self) -> None:
        """Close this stream without closing the shared HTTP client."""
        with self._lock:
            self._stopped.set()
        self._release()

    def _release(self) -> None:
        with self._lock:
            response, self._response = self._response, None
            source = None
            if not self._reading:
                source, self._source = self._source, None
        try:
            if response is not None:
                response.close()
        finally:
            if source is not None:
                source.close()

    @contextmanager
    def track_response(self, response: httpx.Response) -> Iterator[None]:
        """Register only the current request for cancellation."""
        with self._lock:
            if not self.closed:
                self._response = response
        try:
            if self.closed:
                response.close()
            yield
        finally:
            with self._lock:
                if self._response is response:
                    self._response = None

    def wait(self, seconds: float) -> None:
        """Wait for retry backoff, waking when the caller closes the stream."""
        self._stopped.wait(seconds)

    def __enter__(self) -> FileStream:
        return self

    def __exit__(self, _exc_type: Any, _exc: Any, _traceback: Any) -> None:
        self.close()
