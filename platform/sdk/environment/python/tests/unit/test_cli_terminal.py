"""A fast remote command can close the websocket while stdin sends EOF."""

import os
import unittest
from unittest.mock import patch

from adx_environment import _cli_terminal
from adx_environment.pty import PtyError


@unittest.skipUnless(os.name == "posix", "requires POSIX terminal operations")
class TerminalTests(unittest.TestCase):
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
