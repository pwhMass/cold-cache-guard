#!/usr/bin/env python3
"""Cross-platform compatibility unit tests for cold-cache-guard."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import common  # noqa: E402
import stop_hook  # noqa: E402


class CrossPlatformTests(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(self._td.name)

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_resolve_t3_bin_uses_env_and_fallback_candidates(self) -> None:
        fake_bin = self.tmp / ("t3.exe" if os.name == "nt" else "t3")
        fake_bin.write_text("echo ok\n", encoding="utf-8")
        if os.name != "nt":
            fake_bin.chmod(0o755)

        cfg = dict(common.DEFAULT_CONFIG)
        cfg["t3_bin"] = ""

        # 1. T3_BIN env var takes priority over PATH and fallback list.
        with mock.patch.dict(os.environ, {"T3_BIN": str(fake_bin)}, clear=False):
            with mock.patch.object(common.shutil, "which", return_value=None):
                self.assertEqual(common.resolve_t3_bin(cfg), str(fake_bin))

        # 2. Fallback candidate list is used when PATH omits Homebrew / ~/.local/bin (e.g. macOS GUI apps).
        with mock.patch.dict(os.environ, {"T3_BIN": ""}, clear=False):
            with mock.patch.object(common.shutil, "which", return_value=None):
                with mock.patch.object(common, "_common_t3_bin_candidates", return_value=[fake_bin]):
                    self.assertEqual(common.resolve_t3_bin(cfg), str(fake_bin))

    def test_build_cli_command_wraps_windows_cmd_shims(self) -> None:
        with mock.patch.object(common.os, "name", "nt"):
            with mock.patch.dict(os.environ, {"COMSPEC": "C:\\Windows\\System32\\cmd.exe"}, clear=False):
                cmd = common.build_cli_command("C:\\Users\\alice\\AppData\\Roaming\\npm\\t3.cmd", ["auth", "status"])
                self.assertEqual(
                    cmd,
                    [
                        "C:\\Windows\\System32\\cmd.exe",
                        "/d",
                        "/c",
                        "C:\\Users\\alice\\AppData\\Roaming\\npm\\t3.cmd",
                        "auth",
                        "status",
                    ],
                )
                exe_cmd = common.build_cli_command("C:\\Program Files\\T3\\t3.exe", ["auth", "status"])
                self.assertEqual(exe_cmd, ["C:\\Program Files\\T3\\t3.exe", "auth", "status"])

        with mock.patch.object(common.os, "name", "posix"):
            posix_cmd = common.build_cli_command("/opt/homebrew/bin/t3", ["auth", "status"])
            self.assertEqual(posix_cmd, ["/opt/homebrew/bin/t3", "auth", "status"])

    def test_connect_readonly_sqlite_supports_spaces_in_path(self) -> None:
        spaced_dir = self.tmp / "Application Support" / "T3 Code"
        spaced_dir.mkdir(parents=True, exist_ok=True)
        db_path = spaced_dir / "statev2.sqlite"
        con = sqlite3.connect(str(db_path))
        con.execute("CREATE TABLE demo (id INTEGER PRIMARY KEY, val TEXT)")
        con.execute("INSERT INTO demo (id, val) VALUES (1, 'ok')")
        con.commit()
        con.close()

        ro_con = common._connect_readonly_sqlite(db_path)
        try:
            row = ro_con.execute("SELECT val FROM demo WHERE id = 1").fetchone()
            self.assertEqual(row, ("ok",))
            with self.assertRaises(sqlite3.OperationalError):
                ro_con.execute("INSERT INTO demo (id, val) VALUES (2, 'blocked')")
        finally:
            ro_con.close()

    def test_spawn_detached_worker_platform_branches(self) -> None:
        env = {"PLUGIN_DATA": str(self.tmp)}
        worker_cmd = [sys.executable, "worker.py"]

        # macOS / POSIX without systemd-run -> Popen(start_new_session=True)
        with mock.patch.object(stop_hook.os, "name", "posix"):
            with mock.patch.object(stop_hook.shutil, "which", return_value=None):
                with mock.patch.object(stop_hook.subprocess, "Popen") as mock_popen:
                    launcher = stop_hook._spawn_detached_worker(
                        worker_cmd,
                        conv_id="conv-mac",
                        arm_token="tok12345678",
                        env=env,
                    )
                    self.assertEqual(launcher, "popen")
                    _, kwargs = mock_popen.call_args
                    self.assertTrue(kwargs.get("start_new_session"))
                    self.assertNotIn("creationflags", kwargs)

        # Windows -> Popen(creationflags=DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW)
        with mock.patch.object(stop_hook.os, "name", "nt"):
            with mock.patch.object(stop_hook.shutil, "which", return_value=None):
                with mock.patch.object(stop_hook.subprocess, "Popen") as mock_popen:
                    launcher = stop_hook._spawn_detached_worker(
                        worker_cmd,
                        conv_id="conv-win",
                        arm_token="tok12345678",
                        env=env,
                    )
                    self.assertEqual(launcher, "win_detached")
                    _, kwargs = mock_popen.call_args
                    self.assertNotIn("start_new_session", kwargs)
                    self.assertIn("creationflags", kwargs)

    def test_exclusive_file_lock_and_atomic_write(self) -> None:
        target = self.tmp / "nested" / "state.json"
        lock_file = target.with_suffix(".lock")
        with common._exclusive_file_lock(lock_file):
            common.atomic_write_json(target, {"ok": True, "platform": sys.platform})
        self.assertTrue(target.is_file())
        self.assertIn('"ok": true', target.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
