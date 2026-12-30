"""Exercise a real local terminal and simultaneous commands against a disposable environment."""

import fcntl
import os
import pty
import select
import signal
import struct
import subprocess
import termios
import time
import uuid
from contextlib import contextmanager
from pathlib import PurePosixPath


class Console:
    def __init__(self, master, proc):
        self.master = master
        self.proc = proc
        self.output = bytearray()

    def send(self, data):
        os.write(self.master, data)

    def until(self, expected):
        deadline = time.monotonic() + 20
        offset = len(self.output)
        while expected not in self.output[offset:]:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.master], [], [], remaining)[0]:
                raise TimeoutError((expected, bytes(self.output[-180:]), self.proc.poll()))
            self.output.extend(os.read(self.master, 4096))

    def finish(self, code):
        actual = self.proc.wait(timeout=15)
        if actual != code:
            raise AssertionError(('unexpected terminal exit', actual, code, bytes(self.output[-180:])))


@contextmanager
def console(cli, env_id, *cmd):
    master, slave = pty.openpty()
    try:
        original = termios.tcgetattr(slave)
        with subprocess.Popen([cli.executable, 'exec', '-it', env_id, *cmd], env=cli.env,
                              stdin=slave, stdout=slave, stderr=slave) as proc:
            try:
                yield Console(master, proc)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=10)
            if termios.tcgetattr(slave) != original:
                raise AssertionError('CLI did not restore terminal attributes')
    finally:
        os.close(slave)
        os.close(master)


def terminal_cases(cli, env_id):
    """X01 and X03. Split markers so an echoed command cannot satisfy an assertion."""
    with console(cli, env_id) as shell:
        shell.until(b'...\r\nPress Ctrl+] to disconnect\r\n')
        shell.send(b"test -t 0 && test -n \"$BASH_VERSION\" && printf 'BASH%s\\n' READY\n")
        shell.until(b'BASHREADY')
        fcntl.ioctl(shell.master, termios.TIOCSWINSZ, struct.pack('HHHH', 37, 107, 0, 0))
        shell.proc.send_signal(signal.SIGWINCH)
        # Wait for observed kernel state, not a guessed WebSocket delivery delay.
        shell.send(b"until [ \"$(stty size)\" = '37 107' ]; do read -t 0.1 -r _; done; printf 'SIZE%s\\n' OK\n")
        shell.until(b'SIZEOK')
        shell.send(b'exit 7\n')
        shell.finish(7)
    read_byte = 'stty raw -echo && printf READY && dd bs=1 count=1 2>/dev/null'
    with console(cli, env_id, '--', 'sh', '-c', read_byte) as shell:
        shell.until(b'READY')
        shell.send(b'\x03')
        shell.until(b'\x03')
        shell.finish(0)
    with console(cli, env_id, '--', 'sh', '-c', 'echo READY; read x') as shell:
        shell.until(b'READY')
        shell.proc.send_signal(signal.SIGINT)
        shell.finish(130)


def concurrency(cli, env_id):
    """F02. Ensure the ordinary command is running before detaching one PTY."""
    unique = uuid.uuid4().hex
    path = PurePosixPath('/tmp') / f'cli-{unique}'
    command = f'mkfifo {path} && echo ready > {path}.ready && read -r x < {path} && printf "plain:%s" "$x"; exit 9'
    first_id, second_id = 'first-' + unique, 'second-' + unique
    second_cmd = f'echo {second_id}; read x; echo "PTY:$x"; exit 7'
    with console(cli, env_id, '--', 'sh', '-c', f'echo {first_id}; read x') as first, \
            console(cli, env_id, '--', 'sh', '-c', second_cmd) as second:
        first.until(first_id.encode())
        second.until(second_id.encode())
        with subprocess.Popen([cli.executable, 'exec', env_id, command], env=cli.env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as plain:
            try:
                ready = None
                deadline = time.monotonic() + 20
                while not ready:
                    ready = cli.text('exec', env_id, f'if test -s {path}.ready; then cat {path}.ready; fi')
                    if time.monotonic() > deadline or plain.poll() is not None:
                        raise AssertionError('plain exec did not reach the synchronization point')
                first.send(b'\x1d')
                first.finish(0)
                second.send(b'only-second\n')
                second.until(b'PTY:only-second')
                second.finish(7)
                cli.call('exec', env_id, f'echo isolated > {path}')
                output, error = plain.communicate(timeout=15)
                if (plain.returncode, output, error) != (9, b'plain:isolated', b''):
                    raise AssertionError('ordinary exec output or exit mismatch')
                if first_id.encode() in second.output or second_id.encode() in first.output:
                    raise AssertionError('mixed PTY output')
            finally:
                if plain.poll() is None:
                    plain.kill()
                    plain.wait(timeout=10)
    if cli.text('exec', env_id, 'printf alive') != 'alive':
        raise AssertionError('environment unavailable after concurrent exec')


def disconnect(cli, env_id):
    """F01. Relay encrypted bytes, cutting only the already established session."""
    import copy
    import socket
    from concurrent.futures import ThreadPoolExecutor
    from urllib.parse import urlsplit, urlunsplit

    endpoint = urlsplit(urlunsplit(('wss', cli.env['ADX_SERVER_ADDRESS'], '', '', '')))
    marker = uuid.uuid4().hex
    broken = copy.copy(cli)
    broken.env = cli.env.copy()

    def relay(listener, trigger):
        downstream, _ = listener.accept()
        with downstream, socket.create_connection((endpoint.hostname, endpoint.port), timeout=15) as upstream:
            while True:
                readable = select.select([downstream, upstream, trigger], [], [], 30)[0]
                if not readable:
                    raise TimeoutError('terminal did not reach disconnect barrier')
                if trigger in readable:
                    return
                for source in readable:
                    data = source.recv(65536)
                    if not data:
                        raise AssertionError('session closed before test disconnect')
                    (upstream if source is downstream else downstream).sendall(data)

    with socket.create_server(('127.0.0.1', 0)) as listener, ThreadPoolExecutor(1) as executor:
        listener.settimeout(20)
        broken.env['ADX_SERVER_ADDRESS'] = f'{endpoint.hostname}:{listener.getsockname()[1]}'
        trigger, sender = socket.socketpair()
        with trigger, sender:
            task = executor.submit(relay, listener, trigger)
            with console(broken, env_id, '--', 'sh', '-c', f'echo {marker}; read x') as shell:
                shell.until(marker.encode())
                sender.sendall(b'drop')
                task.result(timeout=10)
                shell.finish(1)
            if select.select([listener], [], [], 0)[0]:
                raise AssertionError('CLI replayed the disconnected PTY')
    # Wait for an independent ready event on the new connection before
    # releasing the command. A piped EOF can echo extra terminal newlines.
    fresh = uuid.uuid4().hex
    with console(cli, env_id, '--', 'sh', '-c', f'echo {fresh}; read x; printf "reply:%s" "$x"; exit 13') as new:
        new.until(fresh.encode())
        new.send(b'reconnected\n')
        new.until(b'reply:reconnected')
        new.finish(13)
        if marker.encode() in new.output:
            raise AssertionError('output from the disconnected session leaked into the new PTY')
