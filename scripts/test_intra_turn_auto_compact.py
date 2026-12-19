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
                json.dumps({"userMessageId": "msg-compact"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-compact",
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


if __name__ == "__main__":
    unittest.main()
