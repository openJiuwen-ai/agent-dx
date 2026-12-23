"""Bridge the installed CLI's stdin and stdout to an Environment PTY."""

import logging
import os
import shutil
import signal
import sys
import threading
from contextlib import contextmanager

from .pty import Pty, PtyError


@contextmanager
def _terminal(fd, resized):
    import termios
    import tty

    original = termios.tcgetattr(fd) if os.isatty(fd) else None
    previous = signal.signal(signal.SIGWINCH, lambda *_: resized.set())
    try:
        if original is not None:
            tty.setraw(fd, termios.TCSANOW)
        yield original is not None
    finally:
        signal.signal(signal.SIGWINCH, previous)
        if original is not None:
            termios.tcsetattr(fd, termios.TCSADRAIN, original)


def _write(data):
    sys.stdout.buffer.write(data)
    sys.stdout.buffer.flush()


def interactive(config, env_id, command):
    """Attach even when stdin is a pipe. EOF still permits a final remote exit frame."""
    if os.name != "posix":
        raise RuntimeError("exec -it requires a POSIX terminal (use WSL on Windows)")
    import select

    fd = sys.stdin.fileno()
    resized = threading.Event()
    cols, rows = shutil.get_terminal_size()
    # Keep terminal diagnostics separate from the raw stdout byte stream.
    diagnostics = logging.Logger(__name__, logging.INFO)
    handler = logging.StreamHandler(sys.stderr)
    diagnostics.addHandler(handler)
    with _terminal(fd, resized) as is_terminal:
        # Raw mode disables output postprocessing only on the input terminal.
        if is_terminal and sys.stderr.isatty() and os.path.sameopenfile(fd, sys.stderr.fileno()):
            handler.terminator = "\r\n"
        diagnostics.info("Connecting to %s...", env_id)
        diagnostics.info("Press Ctrl+] to disconnect")
        with Pty(env_id, connection=config).create(command, rows=rows, cols=cols, on_data=_write) as session:
            try:
                while not session.done:
                    if resized.is_set():
                        resized.clear()
                        cols, rows = shutil.get_terminal_size()
                        session.resize(rows=rows, cols=cols)
                    if not select.select([fd], [], [], 0.1)[0]:
                        continue
                    data = os.read(fd, 4096)
                    if not data:
                        session.close_stdin()
                        break
                    escape = data.find(b"\x1d") if is_terminal else -1
                    if escape < 0:
                        session.send_stdin(data)
                        continue
                    if escape:
                        session.send_stdin(data[:escape])
                    diagnostics.info("%s[Escape sequence detected, disconnecting...]", handler.terminator)
                    return 0
            except PtyError as error:
                # A fast command may have queued an exit frame before a local
                # write fails. Only a confirmed terminal frame can override it.
                try:
                    return session.wait(timeout=1)
                except TimeoutError as timeout:
                    raise error from timeout
            return session.wait()
