#!/usr/bin/env python3
"""Unit tests for Codex support in cold-cache-guard."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest import mock

try:
    import tomllib
except ImportError:  # Python 3.10 compatibility
    tomllib = None  # type: ignore[assignment]

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import codex_stop_hook
import codex_user_prompt_submit_hook
import common
import install
import pre_compact_worker


def _iso(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


def _write_codex_rollout(
    path: Path,
    *,
    last_ts: float,
    input_tokens: int,
    cached_tokens: int = 0,
    output_tokens: int = 300,
    total_input: int = 500000,
    total_output: int = 5000,
    compacted_after: bool = False,
    user_after: str | None = None,
) -> None:
    lines = [
        json.dumps({"timestamp": _iso(last_ts - 600), "type": "session_meta", "payload": {"originator": "T3 Code"}}),
        json.dumps(
            {
                "timestamp": _iso(last_ts),
                "type": "event_msg",
                "payload": {
                    "type": "token_count",
                    "info": {
                        "last_token_usage": {
                            "input_tokens": input_tokens,
                            "cached_input_tokens": cached_tokens,
                            "output_tokens": output_tokens,
                            "total_tokens": input_tokens + output_tokens,
                        },
                        "total_token_usage": {
                            "input_tokens": total_input,
                            "output_tokens": total_output,
                        },
                    },
                },
            }
        ),
        json.dumps({"timestamp": _iso(last_ts + 1), "type": "event_msg", "payload": {"type": "task_complete"}}),
    ]
    if compacted_after:
        lines.append(json.dumps({"timestamp": _iso(last_ts + 2), "type": "compacted", "payload": {"message": "ok"}}))
    if user_after is not None:
        lines.append(
            json.dumps(
                {
                    "timestamp": _iso(last_ts + 3),
                    "type": "event_msg",
                    "payload": {"type": "user_message", "message": user_after},
                }
            )
        )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _create_t3_codex_db(
    db_path: Path,
    *,
    session_id: str,
    thread_id: str = "t3-codex-thread-1",
    pt_id: str = "provider-thread:codex:1",
    run_status: str = "completed",
    run_ordinal: int = 3,
    is_subagent: bool = False,
    automated_msg: bool = False,
    archived: bool = False,
    user_text: str = "implement feature",
) -> None:
    con = sqlite3.connect(str(db_path))
    con.executescript(
        """
        CREATE TABLE orchestration_v2_projection_provider_threads (
            provider_thread_id TEXT,
            thread_id TEXT,
            driver TEXT,
            owner_node_id TEXT,
            first_run_ordinal INTEGER,
            last_run_ordinal INTEGER,
            updated_at TEXT,
            payload_json TEXT
        );
        CREATE TABLE orchestration_v2_projection_threads (
            thread_id TEXT,
            default_provider TEXT,
            active_provider_thread_id TEXT,
            archived_at TEXT,
            deleted_at TEXT,
            payload_json TEXT
        );
        CREATE TABLE orchestration_v2_projection_runs (
            run_id TEXT,
            thread_id TEXT,
            ordinal INTEGER,
            status TEXT,
            provider_thread_id TEXT,
            requested_at TEXT,
            completed_at TEXT,
            payload_json TEXT
        );
        CREATE TABLE orchestration_v2_projection_messages (
            message_id TEXT,
            thread_id TEXT,
            run_id TEXT,
            role TEXT,
            created_at TEXT,
            search_text TEXT,
            payload_json TEXT
        );
        CREATE TABLE orchestration_v2_projection_runtime_requests (
            thread_id TEXT,
            status TEXT
        );
        CREATE TABLE orchestration_v2_projection_subagents (
            thread_id TEXT,
            status TEXT,
            origin TEXT,
            completion_delivery_state TEXT,
            run_id TEXT
        );
        CREATE TABLE scheduled_tasks (
            thread_id TEXT,
            enabled INTEGER,
            thread_mode TEXT,
            next_run_at TEXT
        );
        """
    )
    pt_payload = {
        "driver": "codex",
        "nativeThreadRef": {"driver": "codex", "nativeId": session_id, "strength": "strong"},
    }
    con.execute(
        "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?, ?, 'codex', NULL, 1, ?, '2026-12-23T05:00:00Z', ?)",
        (pt_id, thread_id, run_ordinal, json.dumps(pt_payload)),
    )
    t_payload = {"lineage": {"relationshipToParent": "subagent"}} if is_subagent else {}
    con.execute(
        "INSERT INTO orchestration_v2_projection_threads VALUES (?, 'codex', ?, ?, NULL, ?)",
        (thread_id, pt_id, "2026-12-23T05:00:00Z" if archived else None, json.dumps(t_payload)),
    )
    con.execute(
        "INSERT INTO orchestration_v2_projection_runs VALUES ('run-1', ?, ?, ?, ?, '2026-12-23T05:00:00Z', '2026-12-23T05:01:00Z', '{}')",
        (thread_id, run_ordinal, run_status, pt_id),
    )
    msg_payload: dict[str, object] = {"text": user_text}
    if automated_msg:
        msg_payload["scheduledTaskId"] = "sched-1"
    con.execute(
        "INSERT INTO orchestration_v2_projection_messages VALUES ('msg-1', ?, 'run-1', 'user', '2026-12-23T05:00:00Z', ?, ?)",
        (thread_id, user_text, json.dumps(msg_payload)),
    )
    con.commit()
    con.close()


class CodexSupportTests(unittest.TestCase):
    def test_load_provider_config_codex_defaults_and_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "guard_config.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "enabled": True,
                        "min_context_tokens": 150000,
                        "pre_compact_idle_minutes": 12,
                        "bypass_window_seconds": 300,
                        "codex": {
                            "min_context_tokens": 130000,
                            "pre_compact_idle_minutes": 42,
                        },
                    }
                ),
                encoding="utf-8",
            )
            agy_cfg = common.load_provider_config(cfg_path, provider="antigravity")
            codex_cfg = common.load_provider_config(cfg_path, provider="codex")
            self.assertEqual(agy_cfg["min_context_tokens"], 150000)
            self.assertEqual(agy_cfg["pre_compact_idle_minutes"], 12)
            self.assertEqual(codex_cfg["min_context_tokens"], 130000)
            self.assertEqual(codex_cfg["pre_compact_idle_minutes"], 42)
            self.assertEqual(codex_cfg["idle_minutes_threshold"], 60)
            self.assertEqual(codex_cfg["bypass_window_seconds"], 300)

    def test_inspect_codex_transcript_does_not_double_count_cached(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tx = Path(td) / "rollout.jsonl"
            t0 = 1_800_000_000.0
            _write_codex_rollout(
                tx,
                last_ts=t0,
                input_tokens=200000,
                cached_tokens=198000,
                output_tokens=500,
            )
            info = common.inspect_codex_transcript(str(tx))
            self.assertIsNotNone(info)
            assert info is not None
            self.assertEqual(info["context_tokens"], 200500)
            self.assertFalse(info["compacted_after_planner"])
            self.assertFalse(info["has_explicit_user_after_planner"])

            _write_codex_rollout(
                tx,
                last_ts=t0,
                input_tokens=200000,
                cached_tokens=198000,
                output_tokens=500,
                compacted_after=True,
                user_after="next question",
            )
            info2 = common.inspect_codex_transcript(str(tx))
            assert info2 is not None
            self.assertTrue(info2["compacted_after_planner"])
            self.assertTrue(info2["has_explicit_user_after_planner"])

    def test_inline_warning_for_each_block_only(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            tx, cfg, db = root / "rollout.jsonl", root / "guard.json", root / "state.sqlite"
            _create_t3_codex_db(db, session_id="sess-1", automated_msg=False, is_subagent=False)
            cfg.write_text(json.dumps({"enabled": True, "codex": {"bypass_window_seconds": 123}}))
            _write_codex_rollout(tx, last_ts=1800000000.0, input_tokens=180000,
                                 cached_tokens=175000, output_tokens=400)

            def submit(text, seconds):
                payload = {"session_id": "sess-1", "transcript_path": str(tx), "prompt": text}
                result = codex_user_prompt_submit_hook.evaluate_codex_user_prompt_submit(
                    payload, now_ts=1800000000.0 + seconds, config_path=cfg,
                    data_dir=root / "state", db_path=db)
                self.assertEqual(payload["prompt"], text)
                return result

            self.assertEqual(submit("private-original", 30), {})
            for i, text in enumerate(("private-original", "private-second", "private-third")):
                result = submit(text, 4200 + i)
                self.assertEqual(result["decision"], "block")
                self.assertIn("COLD_CACHE_GUARD", result["reason"])
                for part in ("消息未发送给模型", "冷缓存", "123 秒", "重发", "继续", "/compact", "不会自动重发原文"):
                    self.assertIn(part, result["systemMessage"])
                self.assertNotIn("private-", json.dumps(result))
            self.assertEqual(submit("private-third", 4204), {})
            self.assertIn("systemMessage", submit("again", 4300))
            self.assertEqual(submit("继续", 4301), {})

    def test_user_prompt_submit_blocks_cold_large_and_bypasses_on_resend_or_confirm(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            tx = tmp / "rollout.jsonl"
            cfg_path = tmp / "guard_config.json"
            data_dir = tmp / "state"
            db_path = tmp / "statev2.sqlite"
            _create_t3_codex_db(db_path, session_id="sess-1", automated_msg=False, is_subagent=False)
            cfg_path.write_text(json.dumps({"enabled": True}), encoding="utf-8")
            t0 = 1_800_000_000.0
            _write_codex_rollout(tx, last_ts=t0, input_tokens=180000, cached_tokens=175000, output_tokens=400)

            # Warm (30m) -> allow
            res_warm = codex_user_prompt_submit_hook.evaluate_codex_user_prompt_submit(
                {
                    "session_id": "sess-1",
                    "transcript_path": str(tx),
                    "prompt": "check status",
                },
                now_ts=t0 + 1800,
                config_path=cfg_path,
                data_dir=data_dir,
                db_path=db_path,
            )
            self.assertEqual(res_warm, {})

            # Cold (70m) -> block with decision=block
            res_cold = codex_user_prompt_submit_hook.evaluate_codex_user_prompt_submit(
                {
                    "session_id": "sess-1",
                    "transcript_path": str(tx),
                    "prompt": "check status",
                },
                now_ts=t0 + 4200,
                config_path=cfg_path,
                data_dir=data_dir,
                db_path=db_path,
            )
            self.assertEqual(res_cold.get("decision"), "block")
            self.assertIn("COLD_CACHE_GUARD (code 412)", res_cold.get("reason", ""))

            # Confirm word within 300s -> bypass
            res_confirm = codex_user_prompt_submit_hook.evaluate_codex_user_prompt_submit(
                {
                    "session_id": "sess-1",
                    "transcript_path": str(tx),
                    "prompt": "继续",
                },
                now_ts=t0 + 4250,
                config_path=cfg_path,
                data_dir=data_dir,
                db_path=db_path,
            )
            self.assertEqual(res_confirm, {})

    def test_user_prompt_submit_exempts_automated_t3_wakeup_and_subagent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            tx = tmp / "rollout.jsonl"
            db = tmp / "statev2.sqlite"
            cfg_path = tmp / "guard_config.json"
            data_dir = tmp / "state"
            cfg_path.write_text(json.dumps({"enabled": True}), encoding="utf-8")
            t0 = 1_800_000_000.0
            _write_codex_rollout(tx, last_ts=t0, input_tokens=180000)
            _create_t3_codex_db(
                db,
                session_id="sess-auto",
                run_status="running",
                automated_msg=True,
            )
            res = codex_user_prompt_submit_hook.evaluate_codex_user_prompt_submit(
                {
                    "session_id": "sess-auto",
                    "transcript_path": str(tx),
                    "prompt": "scheduled task",
                },
                now_ts=t0 + 7200,
                config_path=cfg_path,
                data_dir=data_dir,
                db_path=db,
            )
            self.assertEqual(res, {})

            # Subagent with agent_id -> allow
            res_sub = codex_user_prompt_submit_hook.evaluate_codex_user_prompt_submit(
                {
                    "session_id": "sess-other",
                    "agent_id": "sub-1",
                    "transcript_path": str(tx),
                    "prompt": "subagent work",
                },
                now_ts=t0 + 7200,
                config_path=cfg_path,
                data_dir=data_dir,
            )
            self.assertEqual(res_sub, {})

    def test_codex_stop_hook_arms_and_worker_verifies_ready(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            tx = tmp / "rollout.jsonl"
            db = tmp / "statev2.sqlite"
            cfg_path = tmp / "guard_config.json"
            data_dir = tmp / "state"
            fake_t3 = tmp / "t3"
            fake_t3.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            fake_t3.chmod(0o755)
            cfg_path.write_text(
                json.dumps({"enabled": True, "t3_bin": str(fake_t3)}),
                encoding="utf-8",
            )
            t0 = 1_800_000_000.0
            _write_codex_rollout(tx, last_ts=t0, input_tokens=140000, cached_tokens=138000, output_tokens=500)
            _create_t3_codex_db(db, session_id="sess-arm")

            spec = codex_stop_hook.should_arm_codex_pre_compact(
                {
                    "session_id": "sess-arm",
                    "transcript_path": str(tx),
                    "stop_hook_active": False,
                },
                now_ts=t0 + 2,
                config_path=cfg_path,
                db_path=db,
                data_dir=data_dir,
            )
            self.assertIsNotNone(spec)
            assert spec is not None
            self.assertEqual(spec["provider"], "codex")
            self.assertEqual(spec["thread_id"], "t3-codex-thread-1")

            common.write_armed_timer("sess-arm", spec, data_dir=data_dir)

            # At +20m: too early for 140k (default 40m)
            ready_early, reason_early = pre_compact_worker.verify_ready_to_compact(
                spec,
                now_ts=t0 + 20 * 60,
                config_path=cfg_path,
                db_path=db,
                data_dir=data_dir,
            )
            self.assertFalse(ready_early)
            self.assertTrue(reason_early.startswith("too_early:"))

            # At +40m: ready!
            ready_ok, reason_ok = pre_compact_worker.verify_ready_to_compact(
                spec,
                now_ts=t0 + 40 * 60,
                config_path=cfg_path,
                db_path=db,
                data_dir=data_dir,
            )
            self.assertTrue(ready_ok, msg=reason_ok)
            self.assertEqual(reason_ok, "ok")

            # At +55m: past 52m max_pre_compact_idle_minutes -> abort (cache likely already cold)
            ready_late, reason_late = pre_compact_worker.verify_ready_to_compact(
                spec,
                now_ts=t0 + 55 * 60,
                config_path=cfg_path,
                db_path=db,
                data_dir=data_dir,
            )
            self.assertFalse(ready_late)
            self.assertTrue(reason_late.startswith("cache_likely_already_cold:"))

    def test_codex_cancelled_queue_does_not_mask_completed_turn(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db, tx, cfg = root / "state.sqlite", root / "rollout.jsonl", root / "cfg.json"
            t0 = 1_800_000_000.0
            cfg.write_text(json.dumps({"t3_bin": sys.executable}))
            _write_codex_rollout(tx, last_ts=t0, input_tokens=155000, cached_tokens=140000, output_tokens=452)
            _create_t3_codex_db(db, session_id="sess-q", run_status="running")
            with closing(sqlite3.connect(db)) as con, con:
                con.execute("UPDATE orchestration_v2_projection_runs SET completed_at=NULL")
                for n in (4, 5):
                    con.execute(
                        "INSERT INTO orchestration_v2_projection_runs VALUES "
                        "(?, 't3-codex-thread-1', ?, 'cancelled', 'provider-thread:codex:1', ?, ?, ?)",
                        (f"q{n}", n, _iso(t0-90), _iso(t0-60), '{"startedAt":null}'),
                    )
            kwargs = dict(config_path=cfg, db_path=db, data_dir=root / "data")
            spec = codex_stop_hook.should_arm_codex_pre_compact(
                {"session_id": "sess-q", "transcript_path": str(tx)}, now_ts=t0+1, **kwargs)
            assert spec is not None
            self.assertEqual(spec["expected_provider_run_ordinal"], 3)
            common.write_armed_timer("sess-q", spec, data_dir=kwargs["data_dir"])

            def check():
                return pre_compact_worker.verify_ready_to_compact(spec, now_ts=t0+2400, **kwargs)

            self.assertFalse(check()[0])
            with closing(sqlite3.connect(db)) as con, con:
                con.execute("UPDATE orchestration_v2_projection_runs SET status='completed', "
                            "completed_at=? WHERE ordinal=3", (_iso(t0),))
            self.assertEqual(check(), (True, "ok"))
            for status, data in (("cancelled", {"startedAt": _iso(t0-80)}), ("cancelled", {}),
                                 ("queued", {"startedAt": None}), ("failed", {"startedAt": None}),
                                 ("interrupted", {"startedAt": None}), ("completed", {})):
                with self.subTest(status=status, data=data), closing(sqlite3.connect(db)) as con:
                    con.execute("UPDATE orchestration_v2_projection_runs SET status=?, payload_json=? "
                                "WHERE ordinal=5", (status, json.dumps(data)))
                    con.commit()
                    self.assertFalse(check()[0])

    def test_installer_codex_merge_trust_and_uninstall_preserves_orca(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            codex_home = Path(td)
            hooks_path = codex_home / "hooks.json"
            cfg_path = codex_home / "config.toml"
            orca_hook = {"type": "command", "command": "echo orca", "timeout": 10, "statusMessage": "Orca"}
            hooks_path.write_text(
                json.dumps({"hooks": {"UserPromptSubmit": [{"hooks": [orca_hook]}], "Stop": [{"hooks": [orca_hook]}]}}),
                encoding="utf-8",
            )
            cfg_path.write_text(
                'model = "gpt-6.2-sol"\n\n[hooks.state."/x/hooks.json:stop:0:0"]\nenabled = true\ntrusted_hash = "sha256:orca"\n',
                encoding="utf-8",
            )
            expected_entries = install._codex_hook_entries(REPO_ROOT, None)
            fake_list = [
                {
                    "key": f"{hooks_path.resolve()}:user_prompt_submit:1:0",
                    "eventName": "userPromptSubmit",
                    "command": expected_entries["UserPromptSubmit"]["command"],
                    "sourcePath": str(hooks_path.resolve()),
                    "currentHash": "sha256:aaa111",
                    "trustStatus": "trusted",
                    "enabled": True,
                },
                {
                    "key": f"{hooks_path.resolve()}:userPromptSubmit:0:0",
                    "eventName": "userPromptSubmit",
                    "command": "echo orca",
                    "sourcePath": str(hooks_path.resolve()),
                    "currentHash": "sha256:orca",
                    "trustStatus": "trusted",
                    "enabled": True,
                },
                {
                    "key": f"{hooks_path.resolve()}:stop:0:0",
                    "eventName": "stop",
                    "command": "echo orca stop",
                    "sourcePath": str(hooks_path.resolve()),
                    "currentHash": "sha256:orca2",
                    "trustStatus": "trusted",
                    "enabled": True,
                },
                {
                    "key": f"{hooks_path.resolve()}:stop:1:0",
                    "eventName": "stop",
                    "command": expected_entries["Stop"]["command"],
                    "sourcePath": str(hooks_path.resolve()),
                    "currentHash": "sha256:bbb222",
                    "trustStatus": "trusted",
                    "enabled": True,
                },
            ]
            with mock.patch.object(install, "_query_codex_hooks_list", return_value=(fake_list, "")):
                msg1 = install._install_codex(codex_home, mode="symlink", python_exe=None, overwrite_config=False)
                self.assertIn("trusted 2/2", msg1)
                # Idempotent second install
                install._install_codex(codex_home, mode="symlink", python_exe=None, overwrite_config=False)
                merged = json.loads(hooks_path.read_text(encoding="utf-8"))
                self.assertEqual(len(merged["hooks"]["UserPromptSubmit"]), 2)
                self.assertEqual(len(merged["hooks"]["Stop"]), 2)
                self.assertEqual(merged["hooks"]["UserPromptSubmit"][0]["hooks"][0]["command"], "echo orca")

                toml_text = cfg_path.read_text(encoding="utf-8")
                self.assertIn('trusted_hash = "sha256:aaa111"', toml_text)
                self.assertIn('trusted_hash = "sha256:bbb222"', toml_text)
                self.assertIn('trusted_hash = "sha256:orca"', toml_text)

                ok, check_msg = install._check_codex(codex_home)
                self.assertTrue(ok, msg=check_msg)

                install._uninstall_codex(codex_home, purge=False)
                after = json.loads(hooks_path.read_text(encoding="utf-8"))
                self.assertEqual(len(after["hooks"]["UserPromptSubmit"]), 1)
                self.assertEqual(after["hooks"]["UserPromptSubmit"][0]["hooks"][0]["command"], "echo orca")
                toml_after = cfg_path.read_text(encoding="utf-8")
                self.assertNotIn("sha256:aaa111", toml_after)
                self.assertNotIn("sha256:bbb222", toml_after)
                self.assertIn('trusted_hash = "sha256:orca"', toml_after)

    def test_toml_comments_preserved_and_disabled_hook_not_reenabled(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            codex_home = Path(td)
            cfg_path = codex_home / "config.toml"
            key = f"{codex_home / 'hooks.json'}:stop:0:0"
            key_esc = install._toml_escape_key(key)
            cfg_path.write_text(
                f'[hooks.state."{key_esc}"] # user comment\n'
                'enabled = false\n'
                'trusted_hash = "sha256:old"\n\n'
                '[features] # local override\n'
                'apps = false\n',
                encoding="utf-8",
            )
            install._upsert_codex_hook_trust(codex_home, [(key, "sha256:new")])
            updated = cfg_path.read_text(encoding="utf-8")
            self.assertEqual(updated.count(f'[hooks.state."{key_esc}"]'), 1)
            self.assertIn("enabled = false", updated)
            self.assertIn('trusted_hash = "sha256:new"', updated)
            self.assertIn("[features] # local override", updated)

            install._update_codex_hook_trust_after_uninstall(codex_home, {key}, {})
            after = cfg_path.read_text(encoding="utf-8")
            self.assertNotIn("sha256:new", after)
            self.assertIn("[features] # local override", after)
            self.assertIn("apps = false", after)

    def test_isolated_codex_home_and_t3code_home_conflict_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            isolated_codex = tmp / "isolated_codex"
            isolated_codex.mkdir()
            cfg = common.load_provider_config(tmp / "missing.json", provider="codex")
            # Isolated CODEX_HOME without sibling .t3 must NOT fall back to ~/.t3
            with mock.patch.dict("os.environ", {"CODEX_HOME": str(isolated_codex)}, clear=False):
                env_no_t3 = dict(common.os.environ)
                env_no_t3.pop("T3CODE_HOME", None)
                env_no_t3.pop("PLUGIN_DATA", None)
                with mock.patch.dict("os.environ", env_no_t3, clear=True):
                    self.assertIsNone(common.resolve_t3_state_db(cfg))

            # Explicit main t3_state_db conflicting with isolated T3CODE_HOME must return None
            cfg_explicit = dict(cfg)
            cfg_explicit["t3_state_db"] = str(Path.home() / ".t3" / "userdata" / "statev2.sqlite")
            with mock.patch.dict("os.environ", {"T3CODE_HOME": str(tmp / "other_t3")}, clear=False):
                self.assertIsNone(common.resolve_t3_state_db(cfg_explicit))

            # T3-originated rollout fails open in UserPromptSubmit when DB cannot be resolved
            tx = tmp / "rollout.jsonl"
            t0 = 1_800_000_000.0
            _write_codex_rollout(tx, last_ts=t0, input_tokens=180000)
            cfg_path = tmp / "guard_config.json"
            cfg_path.write_text(json.dumps({"enabled": True}), encoding="utf-8")
            with mock.patch.dict("os.environ", {"CODEX_HOME": str(isolated_codex)}, clear=False):
                env_no_t3 = dict(common.os.environ)
                env_no_t3.pop("T3CODE_HOME", None)
                env_no_t3.pop("PLUGIN_DATA", None)
                with mock.patch.dict("os.environ", env_no_t3, clear=True):
                    res = codex_user_prompt_submit_hook.evaluate_codex_user_prompt_submit(
                        {"session_id": "sess-iso", "transcript_path": str(tx), "prompt": "hello"},
                        now_ts=t0 + 7200,
                        config_path=cfg_path,
                        data_dir=tmp / "state",
                    )
                    self.assertEqual(res, {})

    def test_repeated_token_count_does_not_reset_idle_and_context_user_role_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tx = Path(td) / "rollout.jsonl"
            t0 = 1_800_000_000.0
            lines = [
                json.dumps({"timestamp": _iso(t0 - 60), "type": "session_meta", "payload": {"originator": "T3 Code", "id": "concrete-id"}}),
                json.dumps({
                    "timestamp": _iso(t0),
                    "type": "event_msg",
                    "payload": {
                        "type": "token_count",
                        "info": {
                            "last_token_usage": {"input_tokens": 160000, "cached_input_tokens": 150000, "output_tokens": 300, "total_tokens": 160300},
                            "total_token_usage": {"input_tokens": 500000, "output_tokens": 5000},
                        },
                    },
                }),
                # Synthetic context record with role=user (NOT a user_message event!)
                json.dumps({"timestamp": _iso(t0 + 5), "type": "response_item", "payload": {"type": "message", "role": "user", "content": "env context"}}),
                # Rate-limit refresh 2 hours later with identical usage!
                json.dumps({
                    "timestamp": _iso(t0 + 7200),
                    "type": "event_msg",
                    "payload": {
                        "type": "token_count",
                        "info": {
                            "last_token_usage": {"input_tokens": 160000, "cached_input_tokens": 150000, "output_tokens": 300, "total_tokens": 160300},
                            "total_token_usage": {"input_tokens": 500000, "output_tokens": 5000},
                        },
                    },
                }),
            ]
            tx.write_text("\n".join(lines) + "\n", encoding="utf-8")
            info = common.inspect_codex_transcript(str(tx))
            assert info is not None
            self.assertEqual(info["last_planner_ts"], t0)
            self.assertFalse(info["has_explicit_user_after_planner"])

    def test_native_child_prompt_does_not_clear_parent_timer(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            data_dir = tmp / "state"
            cfg_path = tmp / "guard_config.json"
            cfg_path.write_text(json.dumps({"enabled": True}), encoding="utf-8")
            common.write_armed_timer("root-sess", {"arm_token": "tok1"}, data_dir=data_dir)

            res = codex_user_prompt_submit_hook.evaluate_codex_user_prompt_submit(
                {"session_id": "root-sess", "agent_id": "child-agent-1", "prompt": "child task"},
                config_path=cfg_path,
                data_dir=data_dir,
            )
            self.assertEqual(res, {})
            # Parent timer MUST still be intact!
            self.assertTrue(common.timer_file_path("root-sess", data_dir=data_dir).is_file())

    def test_uninstall_migrates_shifted_orca_trust_and_clears_timers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            codex_home = Path(td)
            hooks_path = codex_home / "hooks.json"
            cfg_path = codex_home / "config.toml"
            ccg_stop = install._codex_hook_entries(REPO_ROOT, None)["Stop"]["command"]
            orca_cmd = "echo orca"
            # Put CCG at group 0 and Orca at group 1 so uninstall shifts Orca 1 -> 0!
            hooks_path.write_text(
                json.dumps({
                    "hooks": {
                        "Stop": [
                            {"hooks": [{"type": "command", "command": ccg_stop, "timeout": 10, "statusMessage": "Cold Cache Guard"}]},
                            {"hooks": [{"type": "command", "command": orca_cmd, "timeout": 10, "statusMessage": "Orca"}]},
                        ],
                        "PreToolUse": [
                            {"hooks": [{"type": "command", "command": "echo unrelated", "timeout": 10, "statusMessage": "Cold Cache Guard"}]},
                        ],
                    }
                }),
                encoding="utf-8",
            )
            ccg_key = f"{hooks_path.resolve()}:stop:0:0"
            orca_old_key = f"{hooks_path.resolve()}:stop:1:0"
            orca_new_key = f"{hooks_path.resolve()}:stop:0:0"
            ccg_esc = install._toml_escape_key(ccg_key)
            orca_old_esc = install._toml_escape_key(orca_old_key)
            orca_new_esc = install._toml_escape_key(orca_new_key)
            cfg_path.write_text(
                f'[hooks.state."{ccg_esc}"]\nenabled = true\ntrusted_hash = "sha256:ccg"\n\n'
                f'[hooks.state."{orca_old_esc}"]\nenabled = true\ntrusted_hash = "sha256:orca"\n',
                encoding="utf-8",
            )
            # Arm a timer in codex state dir
            timer_dir = codex_home / ".cold-cache-guard-state" / "timers"
            timer_dir.mkdir(parents=True)
            timer_file = timer_dir / "sess1.json"
            timer_file.write_text('{"provider": "codex", "arm_token": "abc"}', encoding="utf-8")

            before = [
                {"key": ccg_key, "eventName": "stop", "command": ccg_stop, "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:ccg"},
                {"key": orca_old_key, "eventName": "stop", "command": orca_cmd, "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:orca"},
            ]
            after = [
                {"key": orca_new_key, "eventName": "stop", "command": orca_cmd, "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:orca"},
            ]
            with mock.patch.object(install, "_query_codex_hooks_list", side_effect=[(before, ""), (after, "")]):
                install._uninstall_codex(codex_home, purge=False)

            # Unrelated hook with same statusMessage under PreToolUse must remain untouched!
            hj = json.loads(hooks_path.read_text(encoding="utf-8"))
            self.assertEqual(len(hj["hooks"]["PreToolUse"]), 1)
            # Orca trust key migrated from :1:0 to :0:0!
            toml_after = cfg_path.read_text(encoding="utf-8")
            self.assertNotIn("sha256:ccg", toml_after)
            self.assertIn(f'[hooks.state."{orca_new_esc}"]', toml_after)
            self.assertIn('trusted_hash = "sha256:orca"', toml_after)
            # Armed timer invalidated!
            self.assertFalse(timer_file.exists())

    def test_check_codex_fails_on_partial_or_empty_hooks_list_and_bounds_hanging_child(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            codex_home = Path(td)
            entries = install._codex_hook_entries(REPO_ROOT, None)
            install._merge_codex_hooks_json(codex_home, entries)
            # 0 hooks returned -> must fail
            with mock.patch.object(install, "_query_codex_hooks_list", return_value=([], "")):
                ok, _ = install._check_codex(codex_home)
                self.assertFalse(ok)
            # Only 1 hook returned -> must fail
            one_only = [{
                "key": "k1",
                "eventName": "stop",
                "command": entries["Stop"]["command"],
                "sourcePath": str((codex_home / "hooks.json").resolve()),
                "currentHash": "sha256:x",
                "trustStatus": "trusted",
                "enabled": True,
            }]
            with mock.patch.object(install, "_query_codex_hooks_list", return_value=(one_only, "")):
                ok, _ = install._check_codex(codex_home)
                self.assertFalse(ok)

            # Hanging fake codex binary spawning a grandchild must return promptly,
            # terminate the grandchild, and close stdout cleanly without ResourceWarning.
            import gc
            import subprocess
            import warnings

            pid_file = codex_home / "child.pid"
            child_py = codex_home / "child_sleep.py"
            child_py.write_text(
                f"import os, time\n"
                f"open({str(pid_file)!r}, 'w', encoding='utf-8').write(str(os.getpid()))\n"
                f"time.sleep(15)\n",
                encoding="utf-8",
            )
            if os.name == "nt":
                fake_codex = codex_home / "fake_codex.cmd"
                fake_codex.write_text(
                    f'@echo off\r\nstart "" /b "{sys.executable}" "{child_py}"\r\nexit /b 0\r\n',
                    encoding="utf-8",
                )
            else:
                fake_codex = codex_home / "fake_codex.sh"
                fake_codex.write_text(
                    f"#!/bin/sh\ntrap '' TERM\n{sys.executable!r} {str(child_py)!r} &\nwait\n",
                    encoding="utf-8",
                )
                fake_codex.chmod(0o755)
            unraisables: list[object] = []
            orig_unraisable = sys.unraisablehook
            sys.unraisablehook = lambda args: unraisables.append(args)
            try:
                with warnings.catch_warnings(record=True) as caught_warnings:
                    warnings.simplefilter("always", ResourceWarning)
                    t_start = time.monotonic()
                    items, err = install._query_codex_hooks_list(
                        codex_home, codex_bin=str(fake_codex), timeout_s=0.6
                    )
                    elapsed = time.monotonic() - t_start
                    gc.collect()
            finally:
                sys.unraisablehook = orig_unraisable
            self.assertEqual(items, [])
            self.assertIn("timeout", err)
            self.assertLess(elapsed, 2.5)
            self.assertEqual(
                [w for w in caught_warnings if issubclass(w.category, ResourceWarning)],
                [],
                "expected zero ResourceWarnings from RPC cleanup",
            )
            self.assertEqual(unraisables, [], f"unexpected unraisable errors: {unraisables}")
            self.assertTrue(pid_file.is_file(), "grandchild should have started before timeout")
            cpid = int(pid_file.read_text(encoding="utf-8").strip())
            if os.name == "nt":
                tl = subprocess.run(
                    ["tasklist", "/FI", f"PID eq {cpid}"],
                    capture_output=True,
                    text=True,
                    check=False,
                ).stdout
                self.assertNotIn(str(cpid), tl, "grandchild process survived Windows cleanup")

                # If Windows Job Object assignment fails, the suspended shim must be
                # terminated without ever executing or leaking streams.
                pid_file.unlink()
                unraisables2: list[object] = []
                sys.unraisablehook = lambda args: unraisables2.append(args)
                try:
                    with warnings.catch_warnings(record=True) as caught_warnings2:
                        warnings.simplefilter("always", ResourceWarning)
                        with (
                            mock.patch.object(install, "_win_create_kill_job", return_value=None),
                            mock.patch.object(install, "_win_resume_process") as mock_resume,
                        ):
                            items2, err2 = install._query_codex_hooks_list(
                                codex_home, codex_bin=str(fake_codex), timeout_s=0.6
                            )
                        gc.collect()
                finally:
                    sys.unraisablehook = orig_unraisable
                mock_resume.assert_not_called()
                self.assertEqual(items2, [])
                self.assertEqual(err2, "spawn_job_assign_failed")
                self.assertFalse(pid_file.exists(), "suspended shim must not run when job assignment fails")
                self.assertEqual(
                    [w for w in caught_warnings2 if issubclass(w.category, ResourceWarning)],
                    [],
                )
                self.assertEqual(unraisables2, [])
            else:
                with self.assertRaises(ProcessLookupError):
                    os.kill(cpid, 0)

    def test_r2_toml_multiline_quoted_keys_non_ascii_and_mode_preservation(self) -> None:
        import os
        import stat

        with tempfile.TemporaryDirectory() as td:
            codex_home = Path(td)
            key = "user:/tmp/中文路径/hooks.json:stop:0:0"
            cfg_path = codex_home / "config.toml"
            cfg_path.write_text(
                'developer_instructions = """\n'
                f'[hooks.state."{key}"]\n'
                'enabled = false\n'
                '"""\n\n'
                f'[hooks.state."{key}"]\n'
                '"enabled" = false\n'
                '"trusted_hash" = "sha256:old"\n',
                encoding="utf-8",
            )
            os.chmod(cfg_path, 0o600)

            install._upsert_codex_hook_trust(codex_home, [(key, "sha256:new")])
            text = cfg_path.read_text(encoding="utf-8")
            if tomllib is not None:
                parsed = tomllib.loads(text)
                self.assertIn(f'[hooks.state."{key}"]', parsed["developer_instructions"])
                self.assertFalse(parsed["hooks"]["state"][key]["enabled"])
                self.assertEqual(parsed["hooks"]["state"][key]["trusted_hash"], "sha256:new")
            else:
                self.assertIn('"enabled" = false', text)
                self.assertIn('trusted_hash = "sha256:new"', text)
            if os.name != "nt":
                self.assertEqual(stat.S_IMODE(cfg_path.stat().st_mode), 0o600)

            # Simulate Python 3.10 fallback (tomllib=None) with non-ASCII key
            with mock.patch.object(install, "tomllib", None):
                parsed_key = install._parse_hooks_state_table_key(f'[hooks.state."{key}"]')
                self.assertEqual(parsed_key, key)

    def test_r2_strict_hook_ownership_rollback_and_plugin_data_timer_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            codex_home = Path(td)
            plugin_data = codex_home / "custom-plugin-data"
            timers_dir = plugin_data / "timers"
            timers_dir.mkdir(parents=True)
            pd_timer = timers_dir / "sess-pd.json"
            pd_timer.write_text('{"provider": "codex", "token": "abc"}', encoding="utf-8")
            agy_timer = timers_dir / "sess-agy.json"
            agy_timer.write_text('{"token": "agy-keep"}', encoding="utf-8")

            entries = install._codex_hook_entries(REPO_ROOT, None)
            ccg_stop = entries["Stop"]["command"]
            custom_stop = f"{ccg_stop} --custom"
            hooks_path = codex_home / "hooks.json"
            orig_hooks = {
                "hooks": {
                    "Stop": [
                        {"hooks": [entries["Stop"]]},
                        {"hooks": [{"type": "command", "command": custom_stop, "timeout": 10}]},
                    ],
                }
            }
            hooks_path.write_text(json.dumps(orig_hooks, indent=2) + "\n", encoding="utf-8")

            # Custom --custom hook must NOT be classified as owned
            self.assertFalse(
                install._is_owned_codex_hook("Stop", {"command": custom_stop}, codex_home=codex_home)
            )
            self.assertTrue(
                install._is_owned_codex_hook("Stop", entries["Stop"], codex_home=codex_home)
            )

            # Failed second snapshot during uninstall must roll back hooks.json and raise
            before = [
                {"key": "k-ccg", "eventName": "stop", "command": ccg_stop, "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:c"},
                {"key": "k-custom", "eventName": "stop", "command": custom_stop, "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:u"},
            ]
            with mock.patch.object(install, "_query_codex_hooks_list", side_effect=[(before, ""), ([], "hooks_list_rpc_timeout")]):
                with self.assertRaises(RuntimeError):
                    install._uninstall_codex(codex_home, purge=False)
            self.assertEqual(json.loads(hooks_path.read_text(encoding="utf-8")), orig_hooks)

            # Successful uninstall preserves --custom hook and clears PLUGIN_DATA timers
            after = [
                {"key": "k-custom-0", "eventName": "stop", "command": custom_stop, "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:u"},
            ]
            with mock.patch.dict("os.environ", {"PLUGIN_DATA": str(plugin_data)}, clear=False):
                with mock.patch.object(install, "_query_codex_hooks_list", side_effect=[(before, ""), (after, "")]):
                    msg = install._uninstall_codex(codex_home, purge=False)
            self.assertIn("cleared 1 armed timers", msg)
            self.assertFalse(pd_timer.exists())
            self.assertTrue(agy_timer.exists())
            hj_after = json.loads(hooks_path.read_text(encoding="utf-8"))
            self.assertEqual(len(hj_after["hooks"]["Stop"]), 1)
            self.assertEqual(hj_after["hooks"]["Stop"][0]["hooks"][0]["command"], custom_stop)

    def test_r3_inline_hooks_state_custom_python_crlf_rollback_and_empty_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            codex_home = Path(td)
            # 1. Inline [hooks.state] table: upsert preserves enabled=false, uninstall migrates shifted key
            k_ccg = f"user:{(codex_home / 'hooks.json').resolve()}:stop:0:0"
            k_orca_old = f"user:{(codex_home / 'hooks.json').resolve()}:stop:1:0"
            k_orca_new = f"user:{(codex_home / 'hooks.json').resolve()}:stop:0:0"
            k_ccg_esc = install._toml_escape_key(k_ccg)
            k_orca_old_esc = install._toml_escape_key(k_orca_old)
            k_orca_new_esc = install._toml_escape_key(k_orca_new)
            cfg_path = codex_home / "config.toml"
            cfg_path.write_text(
                "[hooks.state]\n"
                f'"{k_ccg_esc}" = {{ enabled = false, trusted_hash = "sha256:old" }}\n'
                f'"{k_orca_old_esc}" = {{ enabled = true, trusted_hash = "sha256:orca" }}\n',
                encoding="utf-8",
            )
            install._upsert_codex_hook_trust(codex_home, [(k_ccg, "sha256:new")])
            t1 = cfg_path.read_text(encoding="utf-8")
            if tomllib is not None:
                parsed = tomllib.loads(t1)
                self.assertFalse(parsed["hooks"]["state"][k_ccg]["enabled"])
                self.assertEqual(parsed["hooks"]["state"][k_ccg]["trusted_hash"], "sha256:new")
            else:
                self.assertIn("enabled = false", t1)
                self.assertIn('trusted_hash = "sha256:new"', t1)

            install._update_codex_hook_trust_after_uninstall(
                codex_home, {k_ccg}, {k_orca_old: k_orca_new}
            )
            t2 = cfg_path.read_text(encoding="utf-8")
            if tomllib is not None:
                parsed2 = tomllib.loads(t2)
                self.assertNotIn(k_orca_old, parsed2["hooks"]["state"])
                self.assertEqual(parsed2["hooks"]["state"][k_orca_new]["trusted_hash"], "sha256:orca")
            else:
                self.assertNotIn(k_orca_old_esc, t2)
                self.assertIn(k_orca_new_esc, t2)

            # Python 3.10 fallback rejects invalid TOML before writing
            with mock.patch.object(install, "tomllib", None):
                with self.assertRaises(ValueError):
                    install._write_validated_toml(codex_home / "bad.toml", "[broken\nkey = 1\n")
                self.assertFalse((codex_home / "bad.toml").exists())

            # 2. Custom --python runner name (e.g. /tmp/.../custom-python) is owned
            custom_py = str(codex_home / "custom-python")
            custom_entries = install._codex_hook_entries(REPO_ROOT, custom_py)
            self.assertTrue(
                install._is_owned_codex_hook("Stop", custom_entries["Stop"], codex_home=codex_home)
            )
            self.assertFalse(
                install._is_owned_codex_hook(
                    "Stop",
                    {"command": f"{custom_entries['Stop']['command']} --custom"},
                    codex_home=codex_home,
                )
            )

            # 3. Empty snapshot ([], "") aborts/rolls back and preserves CRLF bytes
            hooks_path = codex_home / "hooks.json"
            orca_cmd = "orca hook stop"
            raw_crlf = (
                json.dumps(
                    {
                        "hooks": {
                            "Stop": [
                                {"hooks": [custom_entries["Stop"]]},
                                {"hooks": [{"type": "command", "command": orca_cmd, "timeout": 10}]},
                            ]
                        }
                    },
                    indent=2,
                ).replace("\n", "\r\n")
                + "\r\n"
            ).encode("utf-8")
            hooks_path.write_bytes(raw_crlf)

            # Pre-edit empty snapshot -> abort before touching hooks.json
            with mock.patch.object(install, "_query_codex_hooks_list", return_value=([], "")):
                with self.assertRaises(RuntimeError):
                    install._uninstall_codex(codex_home, purge=False)
            self.assertEqual(hooks_path.read_bytes(), raw_crlf)

            # Post-edit empty snapshot -> roll back byte-for-byte preserving CRLF
            before = [
                {"key": k_ccg, "eventName": "stop", "command": custom_entries["Stop"]["command"], "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:c"},
                {"key": k_orca_old, "eventName": "stop", "command": orca_cmd, "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:o"},
            ]
            with mock.patch.object(install, "_query_codex_hooks_list", side_effect=[(before, ""), ([], "")]):
                with self.assertRaises(RuntimeError):
                    install._uninstall_codex(codex_home, purge=False)
            self.assertEqual(hooks_path.read_bytes(), raw_crlf)

    def test_r3_duplicate_token_count_after_user_message_and_large_file(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            tx = tmp / "rollout.jsonl"
            t0 = 1_800_000_000.0
            tc_1 = {
                "timestamp": _iso(t0),
                "type": "event_msg",
                "payload": {
                    "type": "token_count",
                    "info": {
                        "last_token_usage": {"input_tokens": 180000, "cached_input_tokens": 170000, "output_tokens": 300, "total_tokens": 180300},
                        "total_token_usage": {"input_tokens": 500000, "output_tokens": 5000},
                    },
                },
            }
            compacted = {"timestamp": _iso(t0 + 60), "type": "compacted", "payload": {"message": "ok"}}
            user_msg = {"timestamp": _iso(t0 + 120), "type": "event_msg", "payload": {"type": "user_message", "message": "hello"}}
            tc_dup = dict(tc_1, timestamp=_iso(t0 + 7200))
            # Insert >4.5 MiB filler so original tc_1 falls outside LARGE_TAIL_BYTES (4 MiB)
            filler = json.dumps({"timestamp": _iso(t0 + 130), "type": "response_item", "payload": {"type": "message", "role": "assistant", "content": "z" * 100000}})
            lines = [json.dumps(tc_1), json.dumps(compacted), json.dumps(user_msg)] + [filler] * 48 + [json.dumps(tc_dup)]
            tx.write_text("\n".join(lines) + "\n", encoding="utf-8")

            info = common.inspect_codex_transcript(str(tx))
            self.assertIsNotNone(info)
            assert info is not None
            self.assertEqual(info["last_planner_ts"], t0)
            self.assertTrue(info["compacted_after_planner"])

    def test_r2_large_session_meta_and_post_compaction_duplicate_token_count(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            tx = tmp / "rollout.jsonl"
            t0 = 1_800_000_000.0
            # 20 KiB session_meta header (>16 KiB)
            big_meta = {
                "timestamp": _iso(t0 - 10),
                "type": "session_meta",
                "payload": {
                    "id": "real-large-meta-id",
                    "originator": "T3 Code",
                    "base_instructions": "x" * 20000,
                },
            }
            tc_1 = {
                "timestamp": _iso(t0),
                "type": "event_msg",
                "payload": {
                    "type": "token_count",
                    "info": {
                        "last_token_usage": {"input_tokens": 180000, "cached_input_tokens": 170000, "output_tokens": 300, "total_tokens": 180300},
                        "total_token_usage": {"input_tokens": 500000, "output_tokens": 5000},
                    },
                },
            }
            # 600 KiB filler (> SMALL_TAIL_BYTES = 512 KiB) between identical token_counts
            filler = json.dumps({"timestamp": _iso(t0 + 5), "type": "response_item", "payload": {"type": "message", "role": "assistant", "content": "a" * 60000}})
            compacted = {"timestamp": _iso(t0 + 60), "type": "compacted", "payload": {"message": "ok"}}
            tc_dup_after_compact = dict(tc_1, timestamp=_iso(t0 + 7200))
            lines = [json.dumps(big_meta), json.dumps(tc_1)] + [filler] * 11 + [json.dumps(compacted), json.dumps(tc_dup_after_compact)]
            tx.write_text("\n".join(lines) + "\n", encoding="utf-8")

            meta = common.read_codex_session_meta(str(tx))
            self.assertEqual(meta.get("originator"), "T3 Code")
            self.assertEqual(meta.get("id"), "real-large-meta-id")

            info = common.inspect_codex_transcript(str(tx))
            self.assertIsNotNone(info)
            assert info is not None
            self.assertEqual(info["last_planner_ts"], t0)
            self.assertTrue(info["compacted_after_planner"])

    def test_r4_dotted_keys_spaced_header_multiline_array_wc_rejection_and_atomic_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            codex_home = Path(td)
            hooks_path = codex_home / "hooks.json"
            cfg_path = codex_home / "config.toml"
            k_ccg = f"user:{hooks_path.resolve()}:stop:0:0"
            k_orca_old = f"user:{hooks_path.resolve()}:stop:1:0"
            k_orca_new = f"user:{hooks_path.resolve()}:stop:0:0"
            k_ccg_esc = install._toml_escape_key(k_ccg)
            k_orca_old_esc = install._toml_escape_key(k_orca_old)
            k_orca_new_esc = install._toml_escape_key(k_orca_new)

            # 1. Spaced [hooks . state] + multiline notify array + dotted trust keys (including tomllib=None)
            cfg_path.write_text(
                'notify = [\n  "echo",\n  "done",\n]\n\n'
                "[hooks . state]\n"
                f'"{k_ccg_esc}".enabled = false\n'
                f'"{k_ccg_esc}".trusted_hash = "sha256:old"\n'
                f'"{k_orca_old_esc}".enabled = true\n'
                f'"{k_orca_old_esc}".trusted_hash = "sha256:orca"\n',
                encoding="utf-8",
            )
            with mock.patch.object(install, "tomllib", None):
                install._upsert_codex_hook_trust(codex_home, [(k_ccg, "sha256:new")])
            t1 = cfg_path.read_text(encoding="utf-8")
            if tomllib is not None:
                parsed = tomllib.loads(t1)
                self.assertEqual(parsed["notify"], ["echo", "done"])
                self.assertFalse(parsed["hooks"]["state"][k_ccg]["enabled"])
                self.assertEqual(parsed["hooks"]["state"][k_ccg]["trusted_hash"], "sha256:new")
            else:
                self.assertIn(f'"{k_ccg_esc}".trusted_hash = "sha256:new"', t1)

            install._update_codex_hook_trust_after_uninstall(
                codex_home, {k_ccg}, {k_orca_old: k_orca_new}
            )
            t2 = cfg_path.read_text(encoding="utf-8")
            if tomllib is not None:
                parsed2 = tomllib.loads(t2)
                self.assertNotIn(k_orca_old, parsed2["hooks"]["state"])
                self.assertEqual(parsed2["hooks"]["state"][k_orca_new]["trusted_hash"], "sha256:orca")
            else:
                self.assertNotIn(k_orca_old_esc, t2)
                self.assertIn(f'"{k_orca_new_esc}".trusted_hash = "sha256:orca"', t2)

            # 2. Unrelated 2-token command like `wc <managed-script>` is NOT owned
            managed_script = REPO_ROOT / "scripts" / "codex_stop_hook.py"
            self.assertFalse(
                install._is_owned_codex_hook("Stop", {"command": f"wc {managed_script}"}, codex_home=codex_home)
            )

            # 3. Partial pre-edit snapshot missing managed hook aborts BEFORE modifying hooks.json
            entries = install._codex_hook_entries(REPO_ROOT, None)
            orca_cmd = "orca hook stop"
            orig_bytes = (
                json.dumps(
                    {
                        "hooks": {
                            "Stop": [
                                {"hooks": [entries["Stop"]]},
                                {"hooks": [{"type": "command", "command": orca_cmd, "timeout": 10}]},
                            ]
                        }
                    },
                    indent=2,
                )
                + "\n"
            ).encode("utf-8")
            hooks_path.write_bytes(orig_bytes)
            partial_before = [
                {"key": k_orca_old, "eventName": "stop", "command": orca_cmd, "sourcePath": str(hooks_path.resolve()), "currentHash": "sha256:orca"},
            ]
            with mock.patch.object(install, "_query_codex_hooks_list", return_value=(partial_before, "")):
                with self.assertRaises(RuntimeError):
                    install._uninstall_codex(codex_home, purge=False)
            self.assertEqual(hooks_path.read_bytes(), orig_bytes)

            # 4. Shared timer cleanup when PLUGIN_DATA == default codex state dir preserves Antigravity timers
            default_timers = codex_home / ".cold-cache-guard-state" / "timers"
            default_timers.mkdir(parents=True)
            t_codex = default_timers / "c.json"
            t_agy = default_timers / "a.json"
            t_legacy = default_timers / "l.json"
            t_codex.write_text('{"provider": "codex"}', encoding="utf-8")
            t_agy.write_text('{"provider": "antigravity"}', encoding="utf-8")
            t_legacy.write_text('{"arm_token": "legacy"}', encoding="utf-8")
            codex_bypass_file = codex_home / ".cold-cache-guard-state" / "codex_bypass_state.json"
            agy_bypass_file = codex_home / ".cold-cache-guard-state" / "bypass_state.json"
            codex_bypass_file.write_text("{}", encoding="utf-8")
            agy_bypass_file.write_text("{}", encoding="utf-8")
            with mock.patch.dict("os.environ", {"PLUGIN_DATA": str(codex_home / ".cold-cache-guard-state")}, clear=False):
                cleared = install._invalidate_codex_timers(codex_home, purge=True)
            self.assertEqual(cleared, 1)
            self.assertFalse(t_codex.exists())
            self.assertFalse(codex_bypass_file.exists())
            self.assertTrue(agy_bypass_file.exists())
            self.assertTrue(t_agy.exists())
            self.assertTrue(t_legacy.exists())

            # 5. Quoted header segments, multiline string ending with literal quote before `]`, and dotted EOF without newline
            eof_cfg = codex_home / "eof_home"
            eof_cfg.mkdir()
            k_eof = "user:/tmp/h.json:stop:0:0"
            (eof_cfg / "config.toml").write_text(
                'arr = ["""\nhello\n""""]\n'
                "arr2 = ['''\nworld\n'''']\n"
                f'[ "hooks" . "state" . "{k_eof}" ]\n'
                'enabled = false\n'
                'trusted_hash = "sha256:old"',
                encoding="utf-8",
            )
            with mock.patch.object(install, "tomllib", None):
                install._upsert_codex_hook_trust(eof_cfg, [(k_eof, "sha256:new")])
            t_eof = (eof_cfg / "config.toml").read_text(encoding="utf-8")
            if tomllib is not None:
                parsed_eof = tomllib.loads(t_eof)
                self.assertEqual(parsed_eof["arr"], ['hello\n"'])
                self.assertEqual(parsed_eof["arr2"], ["world\n'"])
                self.assertEqual(parsed_eof["hooks"]["state"][k_eof]["trusted_hash"], "sha256:new")
                self.assertFalse(parsed_eof["hooks"]["state"][k_eof]["enabled"])
            else:
                self.assertIn('trusted_hash = "sha256:new"', t_eof)

            # Dotted key at EOF with no trailing newline
            (eof_cfg / "config.toml").write_text(
                '[ "hooks" . "state" ]\n'
                f'"{k_eof}".enabled = false',
                encoding="utf-8",
            )
            install._upsert_codex_hook_trust(eof_cfg, [(k_eof, "sha256:dotted")])
            t_dot = (eof_cfg / "config.toml").read_text(encoding="utf-8")
            if tomllib is not None:
                parsed_dot = tomllib.loads(t_dot)
                self.assertEqual(parsed_dot["hooks"]["state"][k_eof]["trusted_hash"], "sha256:dotted")
                self.assertFalse(parsed_dot["hooks"]["state"][k_eof]["enabled"])
            else:
                self.assertIn(f'"{k_eof}".trusted_hash = "sha256:dotted"', t_dot)

            # 6. Invalid 6-quote endings rejected by fallback validator; custom PLUGIN_DATA purge removes codex_bypass_state.json only
            with mock.patch.object(install, "tomllib", None):
                with self.assertRaises(ValueError):
                    install._validate_toml_fallback('a = """\nx\n""""""\n')
                with self.assertRaises(ValueError):
                    install._validate_toml_fallback("a = '''\nx\n''''''\n")

            custom_pd = codex_home / "shared_pd"
            custom_pd.mkdir()
            pd_codex_bypass = custom_pd / "codex_bypass_state.json"
            pd_agy_bypass = custom_pd / "bypass_state.json"
            pd_codex_bypass.write_text("{}", encoding="utf-8")
            pd_agy_bypass.write_text("{}", encoding="utf-8")
            with mock.patch.dict("os.environ", {"PLUGIN_DATA": str(custom_pd)}, clear=False):
                install._invalidate_codex_timers(codex_home, purge=True)
            self.assertFalse(pd_codex_bypass.exists())
            self.assertTrue(pd_agy_bypass.exists())

            # 7. Symlinked .cold-cache-guard-state or timers/ must never be traversed on uninstall/purge
            if os.name != "nt":
                ext_state = Path(td) / "ext_state"
                (ext_state / "timers").mkdir(parents=True)
                ext_timer = ext_state / "timers" / "codex_ext.json"
                ext_timer.write_text('{"provider": "codex"}', encoding="utf-8")

                link_home1 = Path(td) / "link_home1"
                link_home1.mkdir()
                (link_home1 / ".cold-cache-guard-state").symlink_to(ext_state, target_is_directory=True)
                with mock.patch.dict("os.environ", {"PLUGIN_DATA": ""}, clear=False):
                    self.assertEqual(install._invalidate_codex_timers(link_home1, purge=False), 0)
                    self.assertEqual(install._invalidate_codex_timers(link_home1, purge=True), 0)
                self.assertTrue(ext_timer.exists())

                link_home2 = Path(td) / "link_home2"
                (link_home2 / ".cold-cache-guard-state").mkdir(parents=True)
                (link_home2 / ".cold-cache-guard-state" / "timers").symlink_to(
                    ext_state / "timers", target_is_directory=True
                )
                with mock.patch.dict("os.environ", {"PLUGIN_DATA": ""}, clear=False):
                    self.assertEqual(install._invalidate_codex_timers(link_home2, purge=False), 0)
                    self.assertEqual(install._invalidate_codex_timers(link_home2, purge=True), 0)
                self.assertTrue(ext_timer.exists())


if __name__ == "__main__":
    unittest.main()
