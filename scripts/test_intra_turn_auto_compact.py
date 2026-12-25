#!/usr/bin/env python3
"""Unit tests for cold-cache-guard v3.0 intra-turn auto-compaction + auto-resume."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import common
import pre_compact_worker as worker
import pre_invocation_hook as pre_hook
import pre_tool_use_hook as tool_hook
import stop_hook
from test_auto_pre_compact import create_mock_t3_db


def write_transcript(path: Path, steps: list[dict]) -> None:
    path.write_text(
        "\n".join(json.dumps(s, ensure_ascii=False) for s in steps) + "\n",
        encoding="utf-8",
    )


class IntraTurnAutoCompactTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.tmp = Path(self.tmpdir.name)
        self.data_dir = self.tmp / "data"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.transcript = self.tmp / "transcript_full.jsonl"
        self.db_path = self.tmp / "statev2.sqlite"
        self.t3_bin = self.tmp / "t3"
        self.t3_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        self.t3_bin.chmod(0o755)
        self.cfg = self.tmp / "guard_config.json"
        self.cfg.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 150000,
                    "high_context_tokens": 195000,
                    "high_context_idle_minutes": 3,
                    "critical_context_tokens": 225000,
                    "critical_context_idle_seconds": 45,
                    "intra_turn_auto_compact_enabled": True,
                    "intra_turn_soft_tokens": 215000,
                    "intra_turn_hard_tokens": 255000,
                    "intra_turn_compact_delay_seconds": 3,
                    "intra_turn_compact_wait_timeout_seconds": 30,
                    "intra_turn_max_cycles_per_window": 3,
                    "intra_turn_cycle_window_seconds": 1800,
                    "intra_turn_max_hard_denies": 3,
                    "intra_turn_resume_prompt": "[AUTO-COMPACT RESUME] continue",
                    "auto_pre_compact_enabled": True,
                    "silent_auto_pre_compact": True,
                    "pre_compact_idle_minutes": 12,
                    "max_pre_compact_idle_minutes": 18,
                    "idle_minutes_threshold": 60,
                    "ignore_subagents": True,
                    "t3_bin": str(self.t3_bin),
                    "t3_state_db": str(self.db_path),
                }
            ),
            encoding="utf-8",
        )
        self.t0 = datetime(2026, 12, 17, 0, 0, 0, tzinfo=timezone.utc).timestamp()
        self.t0_iso = "2026-12-17T00:00:00Z"

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def _planner_step(
        self, step_index: int, total_tokens: int, *, content: str = ""
    ) -> dict:
        step = {
            "step_index": step_index,
            "type": "PLANNER_RESPONSE",
            "created_at": self.t0_iso,
            "input_tokens": 5000,
            "cache_read_tokens": total_tokens - 6000,
            "output_tokens": 1000,
        }
        if content:
            step["content"] = content
        return step

    def test_soft_trigger_debounce_hard_brake_and_safety_valve(self) -> None:
        create_mock_t3_db(self.db_path, run_status="running")
        write_transcript(self.transcript, [self._planner_step(20, 220000)])

        payload = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "invocationNum": 2,
            "transcriptPath": str(self.transcript),
        }
        # First mid-turn call >= 215k injects soft checkpoint systemMessage.
        res1 = pre_hook.evaluate_pre_invocation(
            payload,
            now_ts=self.t0 + 10,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertIn("injectSteps", res1)
        sys_msg = res1["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("AUTO-COMPACT CHECKPOINT REQUEST", sys_msg)
        self.assertIn("220k", sys_msg)

        # Debounce: second mid-turn call does NOT inject again.
        res2 = pre_hook.evaluate_pre_invocation(
            dict(payload, invocationNum=3),
            now_ts=self.t0 + 15,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertEqual(res2, {})

        # PreToolUse at 220k (< 255k hard threshold) still allows tool call.
        tool_payload = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "transcriptPath": str(self.transcript),
            "toolCall": {"id": "tc-1", "name": "run_command", "args": {}},
        }
        self.assertEqual(
            tool_hook.evaluate_pre_tool_use(
                tool_payload,
                now_ts=self.t0 + 16,
                config_path=self.cfg,
                data_dir=self.data_dir,
            ),
            {},
        )

        # Context grows to 260k (>= 255k) -> PreToolUse denies 3 times, 4th opens safety valve.
        write_transcript(self.transcript, [self._planner_step(24, 260000)])
        for expected_idx in (1, 2, 3):
            deny = tool_hook.evaluate_pre_tool_use(
                tool_payload,
                now_ts=self.t0 + 20 + expected_idx,
                config_path=self.cfg,
                data_dir=self.data_dir,
            )
            self.assertEqual(deny.get("decision"), "deny")
            self.assertIn(f"第 {expected_idx}/3 次拦截", deny.get("reason", ""))

        # 4th attempt hits safety valve -> allows to prevent deadlock.
        valve = tool_hook.evaluate_pre_tool_use(
            tool_payload,
            now_ts=self.t0 + 25,
            config_path=self.cfg,
            data_dir=self.data_dir,
        )
        self.assertEqual(valve, {})

    def test_stop_arms_fast_3s_auto_resume_and_worker_verifies_ready(self) -> None:
        create_mock_t3_db(self.db_path, run_status="completed", run_ordinal=4)
        write_transcript(
            self.transcript,
            [
                self._planner_step(
                    30,
                    222000,
                    content="[AUTO-COMPACT CHECKPOINT]\n- done: A\n- next: B",
                )
            ],
        )

        # Simulate PreInvocation soft trigger having fired.
        common.save_intra_turn_state(
            "conv-1",
            {
                "status": "checkpoint_requested",
                "requested_at": self.t0 + 5,
                "requested_tokens": 222000,
                "requested_step_index": 30,
                "hard_denies": 0,
                "thread_id": "thread-1",
            },
            data_dir=self.data_dir,
        )

        stop_payload = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": True,
            "transcriptPath": str(self.transcript),
        }
        spec = stop_hook.should_arm_pre_compact(
            stop_payload,
            now_ts=self.t0 + 10,
            config_path=self.cfg,
            db_path=self.db_path,
            data_dir=self.data_dir,
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        self.assertTrue(spec.get("auto_resume"))
        self.assertEqual(spec.get("override_idle_seconds"), 3)
        self.assertEqual(spec.get("trigger_override"), "intra_turn_checkpoint")

        common.write_armed_timer("conv-1", spec, data_dir=self.data_dir)

        # Too early at +0.5s after arming
        ok_early, reason_early = worker.verify_ready_to_compact(
            spec,
            now_ts=self.t0 + 10.5,
            config_path=self.cfg,
            db_path=self.db_path,
            data_dir=self.data_dir,
        )
        self.assertFalse(ok_early)
        self.assertTrue(reason_early.startswith("too_early:"))

        # Ready at +3.1s after arming
        ok_due, reason_due = worker.verify_ready_to_compact(
            spec,
            now_ts=self.t0 + 13.1,
            config_path=self.cfg,
            db_path=self.db_path,
            data_dir=self.data_dir,
        )
        self.assertTrue(ok_due)
        self.assertEqual(reason_due, "ok_intra_turn_checkpoint")

    def test_completed_turn_without_checkpoint_marker_does_not_auto_resume(self) -> None:
        create_mock_t3_db(self.db_path, run_status="completed", run_ordinal=4)
        write_transcript(
            self.transcript,
            [
                self._planner_step(
                    31,
                    222000,
                    content="全部任务已经完成并验证通过，交付结果如下。",
                )
            ],
        )
        common.save_intra_turn_state(
            "conv-1",
            {
                "status": "checkpoint_requested",
                "requested_at": self.t0 + 5,
                "requested_tokens": 222000,
                "requested_step_index": 30,
                "hard_denies": 0,
                "thread_id": "thread-1",
            },
            data_dir=self.data_dir,
        )
        stop_payload = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": True,
            "transcriptPath": str(self.transcript),
        }
        spec = stop_hook.should_arm_pre_compact(
            stop_payload,
            now_ts=self.t0 + 10,
            config_path=self.cfg,
            db_path=self.db_path,
            data_dir=self.data_dir,
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        # Must NOT schedule auto_resume or 3s override when task completed cleanly!
        self.assertFalse(spec.get("auto_resume", False))
        self.assertIsNone(spec.get("override_idle_seconds"))
        self.assertIsNone(spec.get("trigger_override"))
        st = common.load_intra_turn_state("conv-1", data_dir=self.data_dir)
        self.assertEqual(st.get("status"), "idle")

    def test_wait_for_compaction_complete_and_auto_resume_flow(self) -> None:
        # Initial state: run ordinal 4 completed, step 30.
        create_mock_t3_db(self.db_path, run_status="completed", run_ordinal=4)
        # Simulate post-/compact state: run ordinal 5 completed with idleCompaction message,
        # and transcript has USER_INPUT("/compact") + CHECKPOINT(status="DONE").
        con = sqlite3.connect(str(self.db_path))
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-5",
                "thread-1",
                5,
                "antigravity",
                "pt-1",
                "completed",
                "2026-12-17T00:00:14Z",
                "2026-12-17T00:00:20Z",
                json.dumps({"userMessageId": "ccg-idle-compact:thread-1:tok-abc123"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "ccg-idle-compact:thread-1:tok-abc123",
                "thread-1",
                "run-5",
                None,
                "user",
                0,
                "2026-12-17T00:00:14Z",
                "2026-12-17T00:00:14Z",
                json.dumps(
                    {
                        "createdBy": "agent",
                        "idleCompaction": "beforeCacheExpires",
                        "text": "/compact",
                    }
                ),
                "/compact",
            ),
        )
        con.commit()
        con.close()

        write_transcript(
            self.transcript,
            [
                self._planner_step(30, 222000),
                {
                    "step_index": 31,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "/compact",
                },
                {
                    "step_index": 32,
                    "source": "SYSTEM",
                    "type": "CHECKPOINT",
                    "status": "DONE",
                    "content": "# Summary",
                },
            ],
        )

        spec = {
            "arm_token": "tok-abc123",
            "conversation_id": "conv-1",
            "thread_id": "thread-1",
            "transcript_path": str(self.transcript),
            "last_planner_step_index": 30,
            "expected_provider_run_ordinal": 4,
            "auto_resume": True,
            "resume_prompt": "[AUTO-COMPACT RESUME] continue",
        }
        cfg = common.load_config(self.cfg)
        ok, reason = worker.wait_for_compaction_complete(
            spec,
            self.db_path,
            cfg,
            timeout_s=5.0,
            poll_interval_s=0.1,
        )
        self.assertTrue(ok)
        self.assertEqual(reason, "compacted")

        # A child finishing during /compact must get its delivery opportunity first.
        info = common.inspect_t3_thread(self.db_path, "conv-1")
        with mock.patch.object(worker, "inspect_t3_thread", side_effect=[
            dict(info, pending_delivery_provider_subagents=1),
            dict(info, claimed_delivery_provider_subagents=1),
            dict(info, latest_provider_run_ordinal=6, latest_provider_user_trigger="delegated_completion"),
        ]), mock.patch.object(worker.time, "sleep") as sleep:
            self.assertEqual(worker.wait_for_compaction_complete(spec, self.db_path, cfg),
                             (False, "unexpected_run"))
            self.assertEqual(sleep.call_count, 2)

        # Verify _handle_auto_resume dispatches continuation and records cycle completion.
        with mock.patch.object(
            worker,
            "dispatch_auto_resume",
            return_value=worker.SilentDispatchResult(rc=0, err="", pre_dispatch=False),
        ) as m_resume:
            rc = worker._handle_auto_resume(
                spec,
                self.t3_bin,
                self.db_path,
                cfg,
                data_dir=self.data_dir,
            )
            self.assertEqual(rc, 0)
            m_resume.assert_called_once()

        st = common.load_intra_turn_state("conv-1", data_dir=self.data_dir)
        self.assertEqual(st.get("status"), "idle")
        self.assertEqual(len(st.get("completed_cycles") or []), 1)

    def test_server_compact_persisted_as_user_matches_only_own_dispatch(self) -> None:
        create_mock_t3_db(self.db_path, run_status="completed", run_ordinal=5)
        write_transcript(self.transcript, [
            self._planner_step(30, 240558),
            {"step_index": 31, "source": "USER_EXPLICIT", "type": "USER_INPUT",
             "content": "<USER_REQUEST>\n/compact\n</USER_REQUEST>"},
            {"step_index": 32, "type": "CHECKPOINT", "status": "DONE"},
        ])
        spec = dict(arm_token="0123456789abcdef", conversation_id="conv-1",
                    thread_id="thread-1", transcript_path=str(self.transcript),
                    last_planner_step_index=30, expected_provider_run_ordinal=4,
                    resume_prompt="continue")
        cfg = common.load_config(self.cfg)
        with sqlite3.connect(self.db_path) as con:
            for message_id, text, reason in [
                ("ccg-idle-compact:thread-1:0123456789ab", "/compact", "compacted"),
                ("ccg-idle-compact:thread-1:111111111111", "/compact", "unexpected_compaction"),
                ("manual", "/compact", "human_interrupted_run"),
                ("ccg-idle-compact:thread-1:0123456789ab", "stop", "human_interrupted_run"),
            ]:
                con.execute("DELETE FROM orchestration_v2_projection_messages")
                con.execute("UPDATE orchestration_v2_projection_runs SET payload_json=? WHERE ordinal=5",
                            (json.dumps({"userMessageId": message_id}),))
                con.execute("INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
                            (message_id, "thread-1", "run-5", None, "user", 0,
                             "2026-12-17T00:00:14Z", "2026-12-17T00:00:14Z",
                             json.dumps(dict(createdBy="user", creationSource="server",
                                             text=text, attachments=[])), None))
                con.commit()
                if reason == "compacted":
                    con.execute("UPDATE orchestration_v2_projection_runs SET status='queued'")
                    con.commit()
                    def finish_compact(_delay):
                        con.execute("UPDATE orchestration_v2_projection_runs SET status='completed'")
                        con.commit()
                    with mock.patch.object(worker.time, "sleep", side_effect=finish_compact) as poll:
                        self.assertEqual(worker.wait_for_compaction_complete(
                            spec, self.db_path, cfg, timeout_s=1), (True, "compacted"))
                        poll.assert_called_once()
                    con.execute(
                        "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
                        ("run-6", "thread-1", 6, "antigravity", None, "preparing",
                         "2026-12-17T00:00:22Z", None, json.dumps({"userMessageId": "human"}),
                         "antigravity"))
                    for status in ("queued", "preparing", "starting", "running"):
                        con.execute("UPDATE orchestration_v2_projection_runs SET status=? WHERE ordinal=6",
                                    (status,))
                        con.commit()
                        self.assertEqual(worker.wait_for_compaction_complete(
                            spec, self.db_path, cfg, timeout_s=1), (False, "queued_run"))
                    con.execute("DELETE FROM orchestration_v2_projection_runs WHERE ordinal=6")
                    con.commit()
                with self.subTest(message_id=message_id, text=text):
                    self.assertEqual(worker.wait_for_compaction_complete(
                        spec, self.db_path, cfg, timeout_s=1), (reason == "compacted", reason))
                    with mock.patch.object(worker, "dispatch_auto_resume",
                                           return_value=worker.SilentDispatchResult(
                                               rc=0, err="", pre_dispatch=False)) as resume:
                        worker._handle_auto_resume(spec, self.t3_bin, self.db_path, cfg,
                                                   data_dir=self.data_dir)
                        self.assertEqual(resume.call_count, int(reason == "compacted"))
        con.close()

    def test_human_takeover_aborts_auto_resume(self) -> None:
        create_mock_t3_db(self.db_path, run_status="completed", run_ordinal=4)
        write_transcript(
            self.transcript,
            [
                self._planner_step(30, 222000),
                {
                    "step_index": 31,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "先停一下，改做别的事",
                },
            ],
        )
        spec = {
            "arm_token": "tok-abc123",
            "conversation_id": "conv-1",
            "thread_id": "thread-1",
            "transcript_path": str(self.transcript),
            "last_planner_step_index": 30,
            "expected_provider_run_ordinal": 4,
            "auto_resume": True,
        }
        cfg = common.load_config(self.cfg)
        ok, reason = worker.wait_for_compaction_complete(
            spec,
            self.db_path,
            cfg,
            timeout_s=2.0,
            poll_interval_s=0.1,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "human_interrupted_transcript")

    def test_cycle_rate_limit_fuse_and_invocation_zero_clears_stale_state(self) -> None:
        create_mock_t3_db(self.db_path, run_status="running")
        write_transcript(self.transcript, [self._planner_step(40, 230000)])

        # 3 recent cycles already completed -> fuse prevents 4th trigger.
        common.save_intra_turn_state(
            "conv-1",
            {
                "status": "idle",
                "completed_cycles": [self.t0 - 600, self.t0 - 300, self.t0 - 60],
            },
            data_dir=self.data_dir,
        )
        res = pre_hook.evaluate_pre_invocation(
            {
                "conversationId": "conv-1",
                "rootConversationId": "conv-1",
                "invocationNum": 2,
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.t0,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertEqual(res, {})

        # invocationNum == 0 clears stale checkpoint_requested while keeping completed_cycles.
        common.save_intra_turn_state(
            "conv-1",
            {
                "status": "checkpoint_requested",
                "requested_at": self.t0 - 10,
                "completed_cycles": [self.t0 - 60],
            },
            data_dir=self.data_dir,
        )
        pre_hook.evaluate_pre_invocation(
            {
                "conversationId": "conv-1",
                "rootConversationId": "conv-1",
                "invocationNum": 0,
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.t0,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        st = common.load_intra_turn_state("conv-1", data_dir=self.data_dir)
        self.assertEqual(st.get("status"), "idle")
        self.assertEqual(len(st.get("completed_cycles") or []), 1)

    def test_skips_subagent_and_non_t3_session(self) -> None:
        write_transcript(self.transcript, [self._planner_step(40, 240000)])
        # Non-T3 (empty db / missing thread) -> skips cleanly
        res_non_t3 = pre_hook.evaluate_pre_invocation(
            {
                "conversationId": "conv-unknown",
                "rootConversationId": "conv-unknown",
                "invocationNum": 2,
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.t0,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertEqual(res_non_t3, {})

        # Subagent -> skips cleanly
        create_mock_t3_db(self.db_path, run_status="running")
        res_sub = pre_hook.evaluate_pre_invocation(
            {
                "conversationId": "conv-sub",
                "rootConversationId": "conv-1",
                "invocationNum": 2,
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.t0,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertEqual(res_sub, {})

    def test_cli_only_mode_does_not_ask_model_to_pause(self) -> None:
        create_mock_t3_db(self.db_path, run_status="running")
        write_transcript(self.transcript, [self._planner_step(40, 240000)])
        cfg = json.loads(self.cfg.read_text())
        cfg["silent_auto_pre_compact"] = False
        self.cfg.write_text(json.dumps(cfg))
        self.assertEqual(pre_hook.evaluate_pre_invocation(
            {"conversationId": "conv-1", "invocationNum": 2,
             "transcriptPath": str(self.transcript)},
            now_ts=self.t0, config_path=self.cfg, data_dir=self.data_dir,
            db_path=self.db_path), {})

    def test_long_tool_output_and_unrelated_empty_list_do_not_hide_running_task(self) -> None:
        steps = [
            {"step_index": 1, "type": "GENERIC", "status": "RUNNING",
             "content": "Tool is running as a background task with task id: conv-1/task-1"},
            {"step_index": 2, "type": "GENERIC", "status": "DONE",
             "content": "x" * common.SMALL_TAIL_BYTES},
            self._planner_step(3, 240000),
            {"step_index": 4, "type": "GENERIC", "status": "DONE", "content": "[]"},
        ]
        write_transcript(self.transcript, steps)
        info = common.inspect_transcript(str(self.transcript), after_step_index=0,
                                         background_threshold=235000)
        self.assertEqual(info["active_background_tasks"], 1)
        steps[2]["tool_calls"] = [{"name": "run_command"}]
        steps[3]["content"] = "Task: conv-1/task-1\nStatus: DONE"
        self.assertEqual(common.count_active_background_work(steps)["active_background_tasks"], 1)
        steps[3]["content"] = "[]"
        steps[2]["tool_calls"] = [{"name": "manage_task", "args": {"Action": '"list"'}}]
        self.assertEqual(common.count_active_background_work(steps)["active_background_tasks"], 0)

    def test_soft_trigger_defers_while_background_tasks_running_and_fires_after_finish(
        self,
    ) -> None:
        create_mock_t3_db(self.db_path, run_status="running")
        steps = [
            self._planner_step(203, 225000),
            {
                "step_index": 204,
                "type": "GENERIC",
                "status": "RUNNING",
                "content": (
                    "Created At: 2026-12-25T07:22:29+08:00\n"
                    "Tool is running as a background task with task id: conv-1/task-204\n"
                    "Task Description: python3 scan.py"
                ),
            },
            {
                "step_index": 206,
                "type": "GENERIC",
                "status": "RUNNING",
                "content": (
                    "Created At: 2026-12-25T07:22:48+08:00\n"
                    "Tool is running as a background task with task id: conv-1/task-206\n"
                    "Task Description: python3 grep.py"
                ),
            },
            {
                "step_index": 207,
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": (
                    "<SYSTEM_MESSAGE>\n"
                    '[Message] timestamp=2026-12-24T23:22:45Z sender=conv-1/task-204 '
                    'priority=MESSAGE_PRIORITY_HIGH content=Task id "conv-1/task-204" finished with result:\nok'
                ),
            },
            self._planner_step(211, 236000),
            {
                "step_index": 212,
                "type": "GENERIC",
                "status": "RUNNING",
                "content": (
                    "Created At: 2026-12-25T07:23:18+08:00\n"
                    "Tool is running as a background task with task id: conv-1/task-212\n"
                    "Task Description: python3 fetch.py"
                ),
            },
        ]
        write_transcript(self.transcript, steps)
        payload = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "invocationNum": 4,
            "transcriptPath": str(self.transcript),
        }

        # 2 active background tasks (task-206, task-212) -> must defer.
        res1 = pre_hook.evaluate_pre_invocation(
            payload,
            now_ts=self.t0 + 10,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertEqual(res1, {})
        self.assertNotEqual(
            common.load_intra_turn_state("conv-1", data_dir=self.data_dir).get("status"),
            "checkpoint_requested",
        )

        # Progress timeout notice for task-206 is NOT completion -> still defers.
        steps.append(
            {
                "step_index": 213,
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": (
                    "<SYSTEM_MESSAGE>\n"
                    "[Message] timestamp=2026-12-24T23:23:30Z sender=conv-1/task-206 "
                    "priority=MESSAGE_PRIORITY_HIGH content=Background command is still running after 60s: python3 grep.py"
                ),
            }
        )
        # task-212 finishes -> still 1 active task (task-206) -> still defers.
        steps.append(
            {
                "step_index": 215,
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": (
                    "<SYSTEM_MESSAGE>\n"
                    '[Message] timestamp=2026-12-24T23:23:41Z sender=conv-1/task-212 '
                    'priority=MESSAGE_PRIORITY_HIGH content=Task id "conv-1/task-212" finished with result:\ndone'
                ),
            }
        )
        steps.append(self._planner_step(216, 241000))
        write_transcript(self.transcript, steps)
        res2 = pre_hook.evaluate_pre_invocation(
            dict(payload, invocationNum=5),
            now_ts=self.t0 + 20,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertEqual(res2, {})

        # task-206 finishes -> 0 active background tasks -> soft trigger fires cleanly!
        steps.append(
            {
                "step_index": 220,
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": (
                    "<SYSTEM_MESSAGE>\n"
                    '[Message] timestamp=2026-12-24T23:24:28Z sender=conv-1/task-206 '
                    'priority=MESSAGE_PRIORITY_HIGH content=Task id "conv-1/task-206" finished with result:\nall done'
                ),
            }
        )
        write_transcript(self.transcript, steps)
        res3 = pre_hook.evaluate_pre_invocation(
            dict(payload, invocationNum=6),
            now_ts=self.t0 + 30,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertIn("injectSteps", res3)
        self.assertIn(
            "AUTO-COMPACT CHECKPOINT REQUEST",
            res3["injectSteps"][0]["systemMessage"]["systemMessage"],
        )

    def test_bg_task_daemon_timer_any_manage_list_and_done_stdout_no_false_positive(
        self,
    ) -> None:
        create_mock_t3_db(self.db_path, run_status="running")
        steps = [
            # 1. IsDaemon=true command must NOT block intra-turn trigger.
            {
                **self._planner_step(10, 220000),
                "tool_calls": [
                    {
                        "name": "run_command",
                        "args": {"CommandLine": '"npm run dev"', "IsDaemon": "true"},
                    }
                ],
            },
            {
                "step_index": 11,
                "type": "GENERIC",
                "status": "RUNNING",
                "content": (
                    "Created At: 2026-12-25T07:00:00+08:00\n"
                    "Tool is running as a background task with task id: conv-1/task-11\n"
                    "Task Description: npm run dev"
                ),
            },
            # 2. Timer with TimerCondition="any" cancelled implicitly by another SYSTEM_MESSAGE.
            {
                **self._planner_step(12, 222000),
                "tool_calls": [
                    {
                        "name": "schedule",
                        "args": {
                            "DurationSeconds": "120",
                            "Prompt": '"check job"',
                            "TimerCondition": '"any"',
                        },
                    }
                ],
            },
            {
                "step_index": 13,
                "type": "GENERIC",
                "status": "RUNNING",
                "content": (
                    "Created At: 2026-12-25T07:00:10+08:00\n"
                    "Tool is running as a background task with task id: conv-1/task-13\n"
                    "Task Description: Timer: 2m, Prompt: check job"
                ),
            },
            {
                "step_index": 14,
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": "<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-24T23:00:20Z sender=conv-1/task-other content=done",
            },
            # 3. Task cleared via manage_task(kill) and another via manage_task(status DONE).
            {
                "step_index": 15,
                "type": "GENERIC",
                "status": "RUNNING",
                "content": (
                    "Created At: 2026-12-25T07:00:25+08:00\n"
                    "Tool is running as a background task with task id: conv-1/task-15\n"
                    "Task Description: sleep 100"
                ),
            },
            {
                "step_index": 16,
                "type": "GENERIC",
                "status": "DONE",
                "content": (
                    "Created At: 2026-12-25T07:00:26+08:00\n"
                    "Completed At: 2026-12-25T07:00:26+08:00\n"
                    'Task "conv-1/task-15" cancelled.'
                ),
            },
            {
                "step_index": 17,
                "type": "GENERIC",
                "status": "RUNNING",
                "content": (
                    "Created At: 2026-12-25T07:00:27+08:00\n"
                    "Tool is running as a background task with task id: conv-1/task-17\n"
                    "Task Description: python3 job.py"
                ),
            },
            {
                "step_index": 18,
                "type": "GENERIC",
                "status": "DONE",
                "content": (
                    "Created At: 2026-12-25T07:00:28+08:00\n"
                    "Completed At: 2026-12-25T07:00:28+08:00\n"
                    "Task: conv-1/task-17\nStatus: DONE\nLog: file:///tmp/x"
                ),
            },
            # 4. DONE step quoting a transcript snippet must NOT cause a false positive.
            {
                "step_index": 19,
                "type": "GENERIC",
                "status": "DONE",
                "content": (
                    "Created At: 2026-12-25T07:00:29+08:00\n"
                    "Completed At: 2026-12-25T07:00:29+08:00\n"
                    "Command output:\n"
                    "Tool is running as a background task with task id: fake/task-999\n"
                ),
            },
            self._planner_step(20, 228000),
        ]
        write_transcript(self.transcript, steps)
        info = common.inspect_transcript(str(self.transcript))
        self.assertIsNotNone(info)
        assert info is not None
        self.assertEqual(info["active_background_tasks"], 0)

        res = pre_hook.evaluate_pre_invocation(
            {
                "conversationId": "conv-1",
                "rootConversationId": "conv-1",
                "invocationNum": 3,
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.t0 + 40,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertIn("injectSteps", res)

    def test_t3_delegate_outlives_checkpoint_and_delivery_blocks_dispatch(self):
        create_mock_t3_db(self.db_path, run_ordinal=4, active_subagent=True)
        payload = dict(conversationId="conv-1", invocationNum=2, fullyIdle=True,
                       transcriptPath=str(self.transcript))
        opts = dict(config_path=self.cfg, data_dir=self.data_dir, db_path=self.db_path)
        cfg = common.load_config(self.cfg)
        info = common.inspect_t3_thread(self.db_path, "conv-1")
        self.assertFalse(common.can_compact_with_delegates(cfg, info, 214999))
        self.assertFalse(common.can_compact_with_delegates(cfg, info, 260000, provider="codex"))
        self.assertTrue(common.can_compact_with_delegates(cfg, info, 215000))
        write_transcript(self.transcript, [self._planner_step(30, 215000)])
        response = pre_hook.evaluate_pre_invocation(payload, now_ts=self.t0, **opts)
        self.assertIn("不要重复派发", response["injectSteps"][0]["systemMessage"]["systemMessage"])
        write_transcript(self.transcript, [
            self._planner_step(31, 216000, content=common.CHECKPOINT_RESUME_MARKER)])
        spec = stop_hook.should_arm_pre_compact(payload, now_ts=self.t0 + 1, **opts)
        self.assertTrue(spec["auto_resume"])
        self.assertIn("sub-1", spec["resume_prompt"])
        self.assertFalse(spec["armed_with_running_subagents"])
        common.write_armed_timer("conv-1", spec, data_dir=self.data_dir)
        self.assertEqual(worker.verify_ready_to_compact(spec, now_ts=self.t0 + 4, **opts),
                         (True, "ok_intra_turn_checkpoint"))
        con = sqlite3.connect(self.db_path)
        self.addCleanup(con.close)
        for status, delivery, origin in [
            ("completed", "pending", "app_owned"), ("completed", "claimed", "app_owned"),
            ("running", None, "provider_native"),
        ]:
            con.execute("UPDATE orchestration_v2_projection_subagents SET status=?, "
                        "completion_delivery_state=?, origin=?", (status, delivery, origin))
            con.commit()
            self.assertEqual(worker.verify_ready_to_compact(spec, now_ts=self.t0 + 5, **opts),
                             (False, "active_subagents"))

    def test_claimed_sibling_and_lagging_native_do_not_discard_checkpoint(self):
        create_mock_t3_db(self.db_path, run_ordinal=4, active_subagent=True)
        con = sqlite3.connect(self.db_path)
        self.addCleanup(con.close)
        insert = ("INSERT INTO orchestration_v2_projection_subagents "
                  "(subagent_id, thread_id, run_id, origin, status, completion_delivery_state) "
                  "VALUES (?, 'thread-1', 'run-4', ?, ?, ?)")
        con.execute(insert, ("prior", "app_owned", "completed", "claimed"))
        con.commit()
        opts = dict(config_path=self.cfg, data_dir=self.data_dir, db_path=self.db_path)
        payload = dict(conversationId="conv-1", invocationNum=2, fullyIdle=True,
                       transcriptPath=str(self.transcript))
        write_transcript(self.transcript, [self._planner_step(30, 240000)])
        self.assertIn("injectSteps", pre_hook.evaluate_pre_invocation(payload, now_ts=self.t0, **opts))
        con.execute(insert, ("native", "provider_native", "running", None))
        con.commit()
        write_transcript(self.transcript, [
            self._planner_step(31, 241000, content=common.CHECKPOINT_RESUME_MARKER)])
        spec = stop_hook.should_arm_pre_compact(payload, now_ts=self.t0 + 1, **opts)
        self.assertTrue(spec["auto_resume"])
        common.write_armed_timer("conv-1", spec, data_dir=self.data_dir)
        for child in ("prior", "native"):
            self.assertEqual(worker.verify_ready_to_compact(spec, now_ts=self.t0 + 4, **opts),
                             (False, "active_subagents"))
            con.execute("DELETE FROM orchestration_v2_projection_subagents WHERE subagent_id=?", (child,))
            con.commit()
        self.assertEqual(worker.verify_ready_to_compact(spec, now_ts=self.t0 + 6, **opts),
                         (True, "ok_intra_turn_checkpoint"))

    def test_resume_rechecks_after_ws_setup_before_sending_and_revokes(self):
        (self.tmp / "server-runtime.json").write_text(json.dumps({"origin": "http://127.0.0.1:3773"}))
        spec = dict(conversation_id="conv-1", thread_id="thread-1", arm_token="0123456789ab",
                    transcript_path=str(self.transcript), expected_provider_run_ordinal=4,
                    last_planner_step_index=30)
        write_transcript(self.transcript, [dict(step_index=31, type="CHECKPOINT", status="DONE")])
        create_mock_t3_db(self.db_path, run_ordinal=5)
        info = common.inspect_t3_thread(self.db_path, "conv-1")
        info.update(latest_provider_message_id="ccg-idle-compact:thread-1:0123456789ab",
                    latest_provider_user_trigger="idle_compaction", latest_provider_run_is_automated=True)
        sent = []
        def ws(*args, on_before_send, **kwargs):
            on_before_send()
            sent.append(True)
            return {"exit": {"_tag": "Success"}}

        for change in [dict(pending_delivery_provider_subagents=1), dict(queued_message_ids=["human"])]:
            with (
                mock.patch.object(worker, "inspect_t3_thread", side_effect=[info, {**info, **change}]),
                mock.patch.object(worker.subprocess, "run", return_value=mock.Mock(
                    returncode=0, stdout='{"sessionId":"fake-session","token":"fake-token"}')) as cli,
                mock.patch.object(worker.urllib.request, "build_opener") as opener,
                mock.patch.object(worker, "_ws_rpc_call", side_effect=ws) as rpc,
                mock.patch.object(worker.time, "sleep", side_effect=AssertionError("unexpected sleep")),
            ):
                opener.return_value.open.return_value.__enter__.return_value.read.return_value = b'{"ticket":"fake"}'
                worker._handle_auto_resume(spec, self.t3_bin, self.db_path, common.load_config(self.cfg),
                                           data_dir=self.data_dir)
                rpc.assert_called_once()
                self.assertIn("revoke", cli.call_args.args[0])
                self.assertEqual(sent, [])
                self.assertIn("resume_superseded", (self.data_dir / "pre_compact.log").read_text())

    def test_worker_compacts_and_resumes_once_while_t3_child_is_still_running(self):
        create_mock_t3_db(self.db_path, run_ordinal=4, active_subagent=True)
        opts = dict(config_path=self.cfg, data_dir=self.data_dir)
        common.save_intra_turn_state("conv-1", dict(status="checkpoint_requested",
                                                    requested_at=self.t0), data_dir=self.data_dir)
        steps = [self._planner_step(31, 240000, content=common.CHECKPOINT_RESUME_MARKER)]
        write_transcript(self.transcript, steps)
        spec = stop_hook.should_arm_pre_compact(
            dict(conversationId="conv-1", fullyIdle=True, transcriptPath=str(self.transcript)),
            now_ts=self.t0 + 1, db_path=self.db_path, **opts)
        common.write_armed_timer("conv-1", spec, data_dir=self.data_dir)
        sent = []

        def send(*args, message_id, text, **kwargs):
            if text != "/compact":
                kwargs["before_send"]()
            sent.append(text)
            if text == "/compact":
                con = sqlite3.connect(self.db_path)
                self.addCleanup(con.close)
                con.execute("INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
                            ("run-5", "thread-1", 5, "antigravity", "pt-1", "completed",
                             self.t0_iso, self.t0_iso, json.dumps({"userMessageId": message_id}), "antigravity"))
                con.execute("INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
                            (message_id, "thread-1", "run-5", None, "user", 0, self.t0_iso, self.t0_iso,
                             json.dumps(dict(createdBy="user", creationSource="server", text=text)), text))
                con.commit()
                write_transcript(self.transcript, steps + [
                    dict(step_index=32, type="USER_INPUT", source="USER_EXPLICIT", content=text),
                    dict(step_index=33, type="CHECKPOINT", status="DONE")])
            return worker.SilentDispatchResult(rc=0, err="", pre_dispatch=False)

        with (
            mock.patch.object(worker, "_dispatch_t3_ws_message", side_effect=send),
            mock.patch.object(worker.time, "time", return_value=self.t0 + 4),
            mock.patch.object(worker.time, "sleep", side_effect=AssertionError("unexpected deferral")),
        ):
            self.assertEqual(worker.run_worker("conv-1", spec["arm_token"], **opts), 0)
            self.assertEqual(worker.run_worker("conv-1", spec["arm_token"], **opts), 0)
        self.assertEqual(sent, ["/compact", spec["resume_prompt"]])
        self.assertIn("sub-1", sent[1])
        self.assertEqual(common.inspect_t3_thread(self.db_path, "conv-1")["running_delegate_ids"], ["sub-1"])

    def test_old_worker_cannot_clear_replacement_checkpoint(self):
        common.save_intra_turn_state("conv-1", dict(status="compact_armed", armed_token="new"),
                                     data_dir=self.data_dir)
        state = common.clear_intra_turn_pending("conv-1", self.data_dir, expected_token="old")
        self.assertEqual(state["armed_token"], "new")
        self.assertEqual(state["status"], "compact_armed")

    def test_resume_message_is_automated_only_with_server_source(self):
        create_mock_t3_db(self.db_path, run_status="running")
        con = sqlite3.connect(self.db_path)
        self.addCleanup(con.close)
        for source in ("server", "client"):
            con.execute("UPDATE orchestration_v2_projection_messages SET message_id=?, payload_json=?",
                        ("ccg-auto-resume:thread-1:0123456789ab",
                         json.dumps(dict(createdBy="user", creationSource=source))))
            con.commit()
            info = common.inspect_t3_thread(self.db_path, "conv-1")
            self.assertEqual(info["latest_provider_run_is_automated"], source == "server")

    def test_native_drain_requires_eligible_parent(self):
        write_transcript(self.transcript, [
            self._planner_step(30, 260000),
            dict(step_index=31, type="GENERIC", status="RUNNING",
                 content="Tool is running as a background task with task id: conv-1/task-31")])
        for options in (dict(is_subagent=True), dict(conv_id="unrelated"), dict(pending_request=True)):
            create_mock_t3_db(self.db_path, **options)
            result = pre_hook.evaluate_pre_invocation(
                dict(conversationId="conv-1", rootConversationId="conv-1", invocationNum=2,
                     transcriptPath=str(self.transcript)), now_ts=self.t0, config_path=self.cfg,
                data_dir=self.data_dir, db_path=self.db_path)
            self.assertEqual(result, {})
            self.assertFalse(common.load_intra_turn_state("conv-1", data_dir=self.data_dir).get("drain_requested"))

    def test_high_context_idle_compaction_keeps_delegate_but_never_resumes(self):
        create_mock_t3_db(self.db_path, active_subagent=True)
        write_transcript(self.transcript, [self._planner_step(30, 240000)])
        opts = dict(config_path=self.cfg, data_dir=self.data_dir, db_path=self.db_path)
        spec = stop_hook.should_arm_pre_compact(
            dict(conversationId="conv-1", fullyIdle=True, transcriptPath=str(self.transcript)),
            now_ts=self.t0, **opts)
        self.assertFalse(spec.get("auto_resume"))
        common.write_armed_timer("conv-1", spec, data_dir=self.data_dir)
        self.assertEqual(worker.verify_ready_to_compact(spec, now_ts=self.t0 + 46, **opts),
                         (True, "ok_critical_context"))

    def test_hard_threshold_requests_native_drain_once_then_checkpoints(self):
        create_mock_t3_db(self.db_path, run_status="running")
        payload = dict(conversationId="conv-1", invocationNum=2, transcriptPath=str(self.transcript))
        opts = dict(config_path=self.cfg, data_dir=self.data_dir, db_path=self.db_path)
        steps = [self._planner_step(30, 255000),
                 dict(step_index=31, type="GENERIC", status="RUNNING",
                      content="Tool is running as a background task with task id: conv-1/task-31")]
        write_transcript(self.transcript, steps)
        response = pre_hook.evaluate_pre_invocation(payload, now_ts=self.t0, **opts)
        self.assertIn("暂停派发", response["injectSteps"][0]["systemMessage"]["systemMessage"])
        self.assertEqual(pre_hook.evaluate_pre_invocation(payload, now_ts=self.t0 + 1, **opts), {})
        steps.append(dict(step_index=32, type="SYSTEM_MESSAGE",
                          content="[Message] sender=conv-1/task-31 content=done"))
        write_transcript(self.transcript, steps)
        response = pre_hook.evaluate_pre_invocation(payload, now_ts=self.t0 + 2, **opts)
        self.assertIn("CHECKPOINT REQUEST", response["injectSteps"][0]["systemMessage"]["systemMessage"])

    def test_native_subagent_in_transcript_and_t3_db_defers_soft_trigger(self) -> None:
        create_mock_t3_db(self.db_path, run_status="running")
        steps = [
            self._planner_step(10, 230000),
            {
                "step_index": 11,
                "type": "GENERIC",
                "status": "DONE",
                "content": (
                    "Created At: 2026-12-25T07:00:00+08:00\n"
                    "Completed At: 2026-12-25T07:00:01+08:00\n"
                    'Created the following subagent:\n{\n  "conversationId": "sub-native-1"\n}'
                ),
            },
        ]
        write_transcript(self.transcript, steps)
        payload = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "invocationNum": 2,
            "transcriptPath": str(self.transcript),
        }
        # Active native subagent in transcript -> must defer.
        self.assertEqual(
            pre_hook.evaluate_pre_invocation(
                payload,
                now_ts=self.t0 + 10,
                config_path=self.cfg,
                data_dir=self.data_dir,
                db_path=self.db_path,
            ),
            {},
        )

        # Native subagent replies -> transcript clears it; now test T3 DB provider_native running guard.
        steps.append(
            {
                "step_index": 12,
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": "<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-24T23:01:00Z sender=sub-native-1 content=done",
            }
        )
        write_transcript(self.transcript, steps)

        con = sqlite3.connect(str(self.db_path))
        con.execute(
            """
            INSERT INTO orchestration_v2_projection_subagents
            (subagent_id, thread_id, run_id, origin, status, completion_delivery_state)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            ("sub-db-1", "thread-1", "run-1", "provider_native", "running", None),
        )
        con.commit()
        con.close()

        # T3 DB still reports provider_native running -> must defer.
        self.assertEqual(
            pre_hook.evaluate_pre_invocation(
                dict(payload, invocationNum=3),
                now_ts=self.t0 + 15,
                config_path=self.cfg,
                data_dir=self.data_dir,
                db_path=self.db_path,
            ),
            {},
        )

        # Once DB marks provider_native idle -> soft trigger fires.
        con = sqlite3.connect(str(self.db_path))
        con.execute(
            "UPDATE orchestration_v2_projection_subagents SET status = 'idle' WHERE subagent_id = 'sub-db-1'"
        )
        con.commit()
        con.close()
        res = pre_hook.evaluate_pre_invocation(
            dict(payload, invocationNum=4),
            now_ts=self.t0 + 20,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertIn("injectSteps", res)

    def test_queued_run_defers_soft_trigger_and_aborts_stop_auto_resume(self) -> None:
        create_mock_t3_db(self.db_path, run_status="running", run_ordinal=4)
        # Insert a queued follow-up user run (ordinal 5).
        con = sqlite3.connect(str(self.db_path))
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-5",
                "thread-1",
                5,
                "antigravity",
                None,
                "queued",
                "2026-12-17T00:00:08Z",
                None,
                json.dumps({"userMessageId": "msg-queued"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-queued",
                "thread-1",
                "run-5",
                None,
                "user",
                0,
                "2026-12-17T00:00:08Z",
                "2026-12-17T00:00:08Z",
                json.dumps({"createdBy": "user", "text": "next question"}),
                "next question",
            ),
        )
        con.commit()
        con.close()

        write_transcript(
            self.transcript,
            [
                self._planner_step(
                    30,
                    240000,
                    content="[AUTO-COMPACT CHECKPOINT]\n- done: X\n- next: Y",
                )
            ],
        )

        spec = dict(arm_token="0123456789abcdef", conversation_id="conv-1",
                    thread_id="thread-1", transcript_path=str(self.transcript),
                    last_planner_step_index=30, expected_provider_run_ordinal=4)
        self.assertEqual(worker.wait_for_compaction_complete(
            spec, self.db_path, common.load_config(self.cfg), timeout_s=1),
            (False, "queued_run"))

        # 1. PreInvocation must NOT inject soft checkpoint request when a queued run exists.
        res = pre_hook.evaluate_pre_invocation(
            {
                "conversationId": "conv-1",
                "rootConversationId": "conv-1",
                "invocationNum": 2,
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.t0 + 10,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertEqual(res, {})

        # 2. Even if checkpoint_requested was already set before the user queued run-5,
        #    Stop hook must NOT arm auto_resume when a queued run is waiting.
        common.save_intra_turn_state(
            "conv-1",
            {
                "status": "checkpoint_requested",
                "requested_at": self.t0 + 5,
                "requested_tokens": 240000,
                "requested_step_index": 30,
                "hard_denies": 0,
                "thread_id": "thread-1",
            },
            data_dir=self.data_dir,
        )
        spec = stop_hook.should_arm_pre_compact(
            {
                "conversationId": "conv-1",
                "rootConversationId": "conv-1",
                "terminationReason": "NO_TOOL_CALL",
                "fullyIdle": True,
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.t0 + 12,
            config_path=self.cfg,
            db_path=self.db_path,
            data_dir=self.data_dir,
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        self.assertFalse(spec.get("auto_resume", False))
        self.assertIsNone(spec.get("override_idle_seconds"))
        self.assertEqual(
            common.load_intra_turn_state("conv-1", data_dir=self.data_dir).get("status"),
            "idle",
        )

    def test_pre_tool_use_hard_brake_skipped_while_background_task_running(self) -> None:
        common.save_intra_turn_state(
            "conv-1",
            {
                "status": "checkpoint_requested",
                "requested_at": self.t0 + 5,
                "requested_tokens": 240000,
                "requested_step_index": 20,
                "hard_denies": 0,
                "thread_id": "thread-1",
            },
            data_dir=self.data_dir,
        )
        write_transcript(
            self.transcript,
            [
                self._planner_step(24, 260000),
                {
                    "step_index": 25,
                    "type": "GENERIC",
                    "status": "RUNNING",
                    "content": (
                        "Created At: 2026-12-25T07:20:00+08:00\n"
                        "Tool is running as a background task with task id: conv-1/task-25\n"
                        "Task Description: python3 long.py"
                    ),
                },
            ],
        )
        tool_payload = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "transcriptPath": str(self.transcript),
            "toolCall": {"id": "tc-1", "name": "manage_task", "args": {}},
        }
        self.assertEqual(
            tool_hook.evaluate_pre_tool_use(
                tool_payload,
                now_ts=self.t0 + 20,
                config_path=self.cfg,
                data_dir=self.data_dir,
            ),
            {},
        )

    def test_idle_watermark_isolates_orphaned_tasks_from_prior_turns_and_preserves_pending_on_not_idle(
        self,
    ) -> None:
        create_mock_t3_db(self.db_path, run_status="running")
        # Turn 1 had an orphaned RUNNING task at step 15 (e.g. cancelled turn).
        steps = [
            self._planner_step(14, 100000),
            {
                "step_index": 15,
                "type": "GENERIC",
                "status": "RUNNING",
                "content": (
                    "Created At: 2026-12-25T07:00:00+08:00\n"
                    "Tool is running as a background task with task id: conv-1/task-15\n"
                    "Task Description: sleep 999"
                ),
            },
        ]
        write_transcript(self.transcript, steps)

        # Turn 1 ends cleanly -> stop_hook records idle watermark at step 15.
        stop_hook._record_idle_watermark(
            {
                "conversationId": "conv-1",
                "fullyIdle": True,
                "transcriptPath": str(self.transcript),
            },
            data_dir=self.data_dir,
        )
        st = common.load_intra_turn_state("conv-1", data_dir=self.data_dir)
        self.assertEqual(st.get("last_idle_step_index"), 15)

        # Turn 2 starts at step 20 with 236k tokens -> orphaned step 15 must NOT block soft trigger!
        steps.append(self._planner_step(20, 236000))
        write_transcript(self.transcript, steps)
        res = pre_hook.evaluate_pre_invocation(
            {
                "conversationId": "conv-1",
                "rootConversationId": "conv-1",
                "invocationNum": 2,
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.t0 + 60,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db_path,
        )
        self.assertIn("injectSteps", res)

        # If Stop fires mid-turn with fullyIdle=False, watermark must NOT advance and state stays intact.
        stop_hook._record_idle_watermark(
            {
                "conversationId": "conv-1",
                "fullyIdle": False,
                "transcriptPath": str(self.transcript),
            },
            data_dir=self.data_dir,
        )
        st_after = common.load_intra_turn_state("conv-1", data_dir=self.data_dir)
        self.assertEqual(st_after.get("last_idle_step_index"), 15)
        self.assertEqual(st_after.get("status"), "checkpoint_requested")


if __name__ == "__main__":
    unittest.main()
