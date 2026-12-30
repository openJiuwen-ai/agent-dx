"""A fast remote command can close the websocket while stdin sends EOF."""

import io
import os
import unittest
from contextlib import redirect_stderr
from unittest.mock import patch

from adx_environment import _cli_terminal
from adx_environment.pty import PtyError


@unittest.skipUnless(os.name == "posix", "requires POSIX terminal operations")
class TerminalTests(unittest.TestCase):
    def test_pipe_preserves_group_separator_and_remote_exit(self):
        with patch.object(_cli_terminal, "Pty") as factory, patch("select.select", return_value=([0], [], [])), \
                patch("os.read", side_effect=[b"a\x1db", b"tail", b""]), patch("os.isatty", return_value=False), \
                patch("sys.stdin") as stdin, redirect_stderr(io.StringIO()) as err:
            stdin.fileno.return_value = 0
            session = factory.return_value.create.return_value.__enter__.return_value
            session.done = False
            session.wait.return_value = 17
            self.assertEqual(_cli_terminal.interactive(None, "id", ["cat"]), 17)
            self.assertEqual([c.args[0] for c in session.send_stdin.call_args_list], [b"a\x1db", b"tail"])
            session.close_stdin.assert_called_once_with()
            session.wait.assert_called_once_with()
            self.assertEqual(err.getvalue(), "Connecting to id...\nPress Ctrl+] to disconnect\n")

    def test_exit_arrives_during_eof(self):
        with patch.object(_cli_terminal, "Pty") as factory, patch("select.select", return_value=([0], [], [])), \
                patch("os.read", return_value=b""), patch("sys.stdin") as stdin:
            stdin.fileno.return_value = 0
            session = factory.return_value.create.return_value.__enter__.return_value
            session.done = False
            session.close_stdin.side_effect = PtyError("connection closing")
            session.exit_code = None
            session.wait.return_value = 17
            self.assertEqual(_cli_terminal.interactive(None, "id", ["true"]), 17)
            session.wait.assert_called_once()
            session.wait.side_effect = PtyError("missing status")
            with self.assertRaisesRegex(PtyError, "missing status"):
                _cli_terminal.interactive(None, "id", ["true"])
            timeout = TimeoutError("status timed out")
            session.wait.side_effect = timeout
            with self.assertRaisesRegex(PtyError, "connection closing") as caught:
                _cli_terminal.interactive(None, "id", ["true"])
            self.assertIs(caught.exception.__cause__, timeout)

    def test_terminal_escape_preserves_prefix_and_raw_diagnostics(self):
        import pty
        import select
        import termios

        master, slave = pty.openpty()
        self.addCleanup(os.close, master)
        self.addCleanup(os.close, slave)
        original = termios.tcgetattr(slave)
        with os.fdopen(os.dup(slave), "r") as stdin, os.fdopen(os.dup(slave), "w") as stderr, \
                patch("sys.stdin", stdin), redirect_stderr(stderr), patch.object(_cli_terminal, "Pty") as factory, \
                patch("select.select", return_value=([slave], [], [])), patch("os.read", return_value=b"ab\x03\x1dcd"):
            session = factory.return_value.create.return_value.__enter__.return_value
            session.done = False
            self.assertEqual(_cli_terminal.interactive(None, "id", ["cat"]), 0)
            session.send_stdin.assert_called_once_with(b"ab\x03")
            session.wait.assert_not_called()
        self.assertEqual(termios.tcgetattr(slave), original)
        output = bytearray()
        while not output.endswith(b"disconnecting...]\r\n"):
            self.assertTrue(select.select([master], [], [], 2)[0], output)
            output.extend(os.read(master, 4096))
        self.assertIn(b"Connecting to id...\r\nPress Ctrl+] to disconnect\r\n", output)
        self.assertIn(b"disconnecting...]\r\n", output)
