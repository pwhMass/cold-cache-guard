#!/usr/bin/env python3
"""Cross-platform compatibility unit tests for cold-cache-guard."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
for _p in (str(SCRIPTS_DIR), str(REPO_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import common  # noqa: E402
import install as installer  # noqa: E402
import stop_hook  # noqa: E402


class CrossPlatformTests(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.tmp = Path(self._td.name).resolve()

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

    def test_build_cli_command_handles_windows_cmd_shims_and_rejects_metachars(self) -> None:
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
                with self.assertRaises(ValueError):
                    common.build_cli_command(
                        "C:\\Users\\alice\\npm\\t3.cmd",
                        ["thread", "send", "--base-dir", "C:\\foo&calc.exe"],
                    )
                exe_cmd = common.build_cli_command("C:\\Program Files\\T3\\t3.exe", ["auth", "status"])
                self.assertEqual(exe_cmd, ["C:\\Program Files\\T3\\t3.exe", "auth", "status"])

        with mock.patch.object(common.os, "name", "posix"):
            posix_cmd = common.build_cli_command("/opt/homebrew/bin/t3", ["auth", "status"])
            self.assertEqual(posix_cmd, ["/opt/homebrew/bin/t3", "auth", "status"])

    def test_resolve_npm_cmd_node_argv_bypasses_cmd_exe(self) -> None:
        npm_dir = self.tmp / "npm"
        entry = npm_dir / "node_modules" / "t3" / "bin" / "t3.js"
        entry.parent.mkdir(parents=True, exist_ok=True)
        entry.write_text("console.log('ok');\n", encoding="utf-8")
        shim = npm_dir / "t3.cmd"
        shim.write_text('"%_prog%"  "%dp0%\\node_modules\\t3\\bin\\t3.js" %*\r\n', encoding="utf-8")
        node_exe = npm_dir / "node.exe"
        node_exe.write_text("", encoding="utf-8")

        resolved = common._resolve_npm_cmd_node_argv(str(shim))
        self.assertEqual(resolved, [str(node_exe), str(entry.resolve())])

    def test_connect_readonly_sqlite_supports_spaces_and_unc_uri(self) -> None:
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

        # UNC path URI transformation check
        fake_path = mock.Mock()
        fake_path.expanduser.return_value.resolve.return_value.as_uri.return_value = (
            "file://fileserver/share/statev2.sqlite"
        )
        self.assertEqual(
            common._sqlite_readonly_uri(fake_path),
            "file:////fileserver/share/statev2.sqlite?mode=ro",
        )

    def test_windows_lock_aborts_on_timeout_never_enters_critical_section(self) -> None:
        lock_file = self.tmp / "test.lock"
        fake_msvcrt = types.SimpleNamespace(
            LK_NBLCK=2,
            LK_UNLCK=0,
            locking=mock.Mock(side_effect=OSError("locked")),
        )
        entered = False
        with mock.patch.object(common.os, "name", "nt"):
            with mock.patch.object(common, "msvcrt", fake_msvcrt, create=True):
                with self.assertRaises(TimeoutError):
                    with common._exclusive_file_lock(lock_file, timeout_s=0.06):
                        entered = True
        self.assertFalse(entered)

    def test_spawn_detached_worker_platform_branches_and_systemd_t3_bin_forwarding(self) -> None:
        env = {"PLUGIN_DATA": str(self.tmp), "PATH": "/usr/bin", "T3_BIN": "/opt/custom/t3"}
        worker_cmd = [sys.executable, "worker.py"]

        # Linux systemd-run forwards T3_BIN
        with mock.patch.object(stop_hook.shutil, "which", return_value="/usr/bin/systemd-run"):
            with mock.patch.object(
                stop_hook.subprocess, "run", return_value=mock.Mock(returncode=0)
            ) as mock_run:
                launcher = stop_hook._spawn_detached_worker(
                    worker_cmd,
                    conv_id="conv-linux",
                    arm_token="tok12345678",
                    env=env,
                )
                self.assertEqual(launcher, "systemd")
                sd_argv = mock_run.call_args[0][0]
                self.assertIn("--setenv=T3_BIN=/opt/custom/t3", sd_argv)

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

    def test_installer_preflight_copy_config_preservation_and_safe_uninstall(self) -> None:
        dir_a = self.tmp / "plugins_a"
        dir_b = self.tmp / "plugins_b"
        dir_a.mkdir()
        dir_b.mkdir()
        existing_real = dir_b / installer.PLUGIN_NAME
        existing_real.mkdir()
        (existing_real / "guard_config.json").write_text('{"min_context_tokens": 123456}\n', encoding="utf-8")
        (existing_real / ".state").mkdir()
        (existing_real / ".state" / "pre_compact.log").write_text("keep-me\n", encoding="utf-8")

        # 1. Preflight blocks symlink install if any target has a real directory (without --backup)
        conflicts = installer._preflight_targets([dir_a, dir_b], mode="symlink", backup=False)
        self.assertEqual(len(conflicts), 1)
        self.assertFalse((dir_a / installer.PLUGIN_NAME).exists())

        # 2. Copy install preserves existing guard_config.json and .state, and writes runnable hooks
        installer._install_one(
            dir_b,
            mode="copy",
            python_exe=sys.executable,
            overwrite_config=False,
            backup=False,
        )
        preserved = json.loads((existing_real / "guard_config.json").read_text(encoding="utf-8"))
        self.assertEqual(preserved["min_context_tokens"], 123456)
        ok_hooks, _ = installer._check_hooks_runnable(existing_real)
        self.assertTrue(ok_hooks)

        # 3. Safe uninstall removes plugin code but preserves guard_config.json and .state
        installer._uninstall_one(dir_b, purge=False)
        self.assertFalse((existing_real / "hooks.json").exists())
        self.assertTrue((existing_real / "guard_config.json").is_file())
        self.assertTrue((existing_real / ".state" / "pre_compact.log").is_file())

        # 4. POSIX shell quoting protects `$` in python path
        if os.name != "nt":
            quoted = installer._format_python_command("/tmp/my$dir/python3", "./scripts/stop_hook.py")
            self.assertIn("'/tmp/my$dir/python3'", quoted)


if __name__ == "__main__":
    unittest.main()
