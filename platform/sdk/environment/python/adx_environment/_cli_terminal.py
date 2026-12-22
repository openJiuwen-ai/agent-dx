"""Bridge the installed CLI's stdin and stdout to an Environment PTY."""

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
        yield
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
    with _terminal(fd, resized):
        sys.stderr.write(f"Connecting to {env_id}...\nPress Ctrl+] to disconnect\n")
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
                    if b"\x1d" in data:
                        sys.stderr.write("\n[Escape sequence detected, disconnecting...]\n")
                        return 0
                    session.send_stdin(data)
            except PtyError as error:
                # A fast command may have queued an exit frame before a local
                # write fails. Only a confirmed terminal frame can override it.
                try:
                    return session.wait(timeout=1)
                except TimeoutError:
                    raise error
            return session.wait()
