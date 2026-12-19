#!/usr/bin/env python3
"""Unit tests for cold-cache-guard PreInvocation hook."""

from __future__ import annotations

import json
import re
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pre_invocation_hook as hook

# Exact JS regex from T3 Code's AntigravityTurnOutcome.ts (adapted for Python).
T3_STATUS_ERROR_RE = re.compile(r"(?<![A-Z_])([A-Z_]+) \(code (\d{3})\): ([^\x00-\x1f\x7f]+)")


def write_transcript(path: Path, steps: list[dict]) -> None:
    lines = [json.dumps(s, ensure_ascii=False) for s in steps]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


class ColdCacheGuardTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.tmp = Path(self.tmpdir.name)
        self.transcript = self.tmp / "transcript_full.jsonl"
        self.state = self.tmp / "bypass_state.json"
        self.cfg = self.tmp / "guard_config.json"
        self.cfg.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 200000,
                    "idle_minutes_threshold": 15,
                    "bypass_window_seconds": 120,
                    "ignore_subagents": True,
                    "force_prefixes": ["!force", "/force", "强制继续"],
                    "exempt_commands": ["/compact", "/handoff", "/clear", "/reset"],
                }
            ),
            encoding="utf-8",
        )
        # 2026-12-06T09:18:01Z -> 4h 02m later is 2026-12-06T13:20:19Z
        self.last_ts = "2026-12-06T09:18:01Z"
        self.now_cold = datetime(2026, 12, 6, 13, 20, 19, tzinfo=timezone.utc).timestamp()
        self.now_warm = datetime(2026, 12, 6, 9, 28, 0, tzinfo=timezone.utc).timestamp()

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def _base_payload(self, user_input: str = "用人话说明一下你做了什么", **overrides) -> dict:
        p = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "invocationNum": 0,
            "lastUserInput": user_input,
            "transcriptPath": str(self.transcript),
        }
        p.update(overrides)
        return p

    def test_blocks_cold_large_session_and_matches_t3_regex(self) -> None:
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 480,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 3764,
                    "cache_read_tokens": 362055,
                    "output_tokens": 3251,
                },
                {
                    "step_index": 481,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "created_at": "2026-12-06T13:20:19Z",
                    "content": "<USER_REQUEST><user_request>用人话说明一下你做了什么</user_request></USER_REQUEST>",
                },
            ],
        )
        res = hook.evaluate_pre_invocation(
            self._base_payload(),
            now_ts=self.now_cold,
            config_path=self.cfg,
            state_path=self.state,
        )
        self.assertEqual(res.get("terminationBehavior"), "terminate")
        msg = res["injectSteps"][0]["errorMessage"]["userMessage"]
        self.assertTrue(msg.endswith("\n"))
        # Simulate trailing protobuf ASCII wire bytes right after the message.
        simulated_blob = msg + '"trailing_proto_field'
        m = T3_STATUS_ERROR_RE.search(simulated_blob)
        self.assertIsNotNone(m)
        self.assertEqual(m.group(1), "COLD_CACHE_GUARD")
        self.assertEqual(m.group(2), "412")
        self.assertNotIn("trailing_proto_field", m.group(3))
        self.assertIn("369k tokens", m.group(3))
        self.assertIn("4h02m", m.group(3))

    def test_double_send_within_window_bypasses(self) -> None:
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 10,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 5000,
                    "cache_read_tokens": 250000,
                    "output_tokens": 1000,
                },
                {
                    "step_index": 11,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "继续做",
                },
            ],
        )
        first = hook.evaluate_pre_invocation(
            self._base_payload("继续做"),
            now_ts=self.now_cold,
            config_path=self.cfg,
            state_path=self.state,
        )
        self.assertEqual(first.get("terminationBehavior"), "terminate")

        # Re-send same message 10 seconds later -> allowed.
        second = hook.evaluate_pre_invocation(
            self._base_payload("继续做"),
            now_ts=self.now_cold + 10,
            config_path=self.cfg,
            state_path=self.state,
        )
        self.assertEqual(second, {})

    def test_double_send_after_window_blocks_again(self) -> None:
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 10,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 250000,
                    "cache_read_tokens": 0,
                    "output_tokens": 1000,
                },
                {
                    "step_index": 11,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "check status",
                },
            ],
        )
        first = hook.evaluate_pre_invocation(
            self._base_payload("check status"),
            now_ts=self.now_cold,
            config_path=self.cfg,
            state_path=self.state,
        )
        self.assertEqual(first.get("terminationBehavior"), "terminate")

        late = hook.evaluate_pre_invocation(
            self._base_payload("check status"),
            now_ts=self.now_cold + 180,
            config_path=self.cfg,
            state_path=self.state,
        )
        self.assertEqual(late.get("terminationBehavior"), "terminate")

    def test_exempts_compact_and_force_prefix_even_with_t3_wrapper(self) -> None:
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 10,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 300000,
                    "cache_read_tokens": 0,
                    "output_tokens": 1000,
                },
                {
                    "step_index": 11,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "/compact",
                },
            ],
        )
        wrapped_compact = (
            "<USER_REQUEST>\n<t3_code_instructions>rules</t3_code_instructions>\n"
            "<user_request>\n/compact\n</user_request>\n</USER_REQUEST>"
        )
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload(wrapped_compact),
                now_ts=self.now_cold,
                config_path=self.cfg,
                state_path=self.state,
            ),
            {},
        )
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("!force 帮我直接重读继续"),
                now_ts=self.now_cold,
                config_path=self.cfg,
                state_path=self.state,
            ),
            {},
        )

    def test_allows_warm_or_small_or_mid_turn_or_timer_or_subagent(self) -> None:
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 10,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 300000,
                    "cache_read_tokens": 0,
                    "output_tokens": 1000,
                },
                {
                    "step_index": 11,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "hello",
                },
            ],
        )
        # Warm (10 min < 15 min)
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("hello"),
                now_ts=self.now_warm,
                config_path=self.cfg,
                state_path=self.state,
            ),
            {},
        )
        # Mid-turn tool invocation (invocationNum == 1)
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("hello", invocationNum=1),
                now_ts=self.now_cold,
                config_path=self.cfg,
                state_path=self.state,
            ),
            {},
        )
        # Subagent
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("hello", conversationId="sub-1", rootConversationId="root-1"),
                now_ts=self.now_cold,
                config_path=self.cfg,
                state_path=self.state,
            ),
            {},
        )
        # Timer / system wakeup without explicit user input after last planner response
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 10,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 300000,
                    "cache_read_tokens": 0,
                    "output_tokens": 1000,
                },
                {
                    "step_index": 11,
                    "source": "SYSTEM",
                    "type": "SYSTEM_MESSAGE",
                    "content": "Timer fired: check training log",
                },
            ],
        )
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("earlier prompt"),
                now_ts=self.now_cold,
                config_path=self.cfg,
                state_path=self.state,
            ),
            {},
        )
        # Small context (< 200k)
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 10,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 45000,
                    "cache_read_tokens": 0,
                    "output_tokens": 1000,
                },
                {
                    "step_index": 11,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "hello",
                },
            ],
        )
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("hello"),
                now_ts=self.now_cold,
                config_path=self.cfg,
                state_path=self.state,
            ),
            {},
        )

    def test_allows_after_agy_checkpoint_compaction(self) -> None:
        """AGY writes type=CHECKPOINT on /compact; next-morning user message must NOT be blocked."""
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 188,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 2892,
                    "cache_read_tokens": 232193,
                    "output_tokens": 2276,
                },
                {
                    "step_index": 189,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "created_at": "2026-12-06T09:43:00Z",
                    "content": "/compact",
                },
                {
                    "step_index": 190,
                    "source": "SYSTEM",
                    "type": "CHECKPOINT",
                    "status": "DONE",
                    "created_at": "2026-12-06T09:43:01Z",
                    "input_tokens": 3185,
                    "cache_read_tokens": 235086,
                    "output_tokens": 3977,
                    "content": "# Resuming from a compaction\n...",
                },
                {
                    "step_index": 191,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "created_at": "2026-12-06T19:15:00Z",
                    "content": "MCP的提示词配置好了吗？",
                },
            ],
        )
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("MCP的提示词配置好了吗？"),
                now_ts=self.now_cold + 6 * 3600,
                config_path=self.cfg,
                state_path=self.state,
            ),
            {},
        )

    def test_allows_unattended_scheduled_task_and_delegated_completion_on_cold_thread(self) -> None:
        import sqlite3
        from test_auto_pre_compact import create_mock_t3_db

        db_path = self.tmp / "statev2.sqlite"
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 100,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 5000,
                    "cache_read_tokens": 250000,
                    "output_tokens": 1000,
                },
                {
                    "step_index": 101,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "租约已到期，请执行清理收尾",
                },
            ],
        )

        # Case 1: Active run triggered by a scheduled task -> MUST allow (never block unattended job).
        create_mock_t3_db(self.db if hasattr(self, "db") else db_path, run_status="running")
        con = sqlite3.connect(str(db_path))
        con.execute(
            "UPDATE orchestration_v2_projection_messages SET payload_json=? WHERE message_id='msg-1'",
            (json.dumps({"createdBy": "agent", "scheduledTaskId": "scheduled-task:cleanup", "text": "租约已到期，请执行清理收尾"}),),
        )
        con.commit()
        con.close()
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("租约已到期，请执行清理收尾"),
                now_ts=self.now_cold,
                config_path=self.cfg,
                state_path=self.state,
                db_path=db_path,
            ),
            {},
        )

        # Case 2: Active run triggered by delegatedCompletion -> MUST allow.
        con = sqlite3.connect(str(db_path))
        con.execute(
            "UPDATE orchestration_v2_projection_messages SET payload_json=? WHERE message_id='msg-1'",
            (json.dumps({"createdBy": "agent", "delegatedCompletion": {"taskIds": ["t1"]}, "text": "Delegated task finished"}),),
        )
        con.commit()
        con.close()
        self.assertEqual(
            hook.evaluate_pre_invocation(
                self._base_payload("Delegated task finished"),
                now_ts=self.now_cold,
                config_path=self.cfg,
                state_path=self.state,
                db_path=db_path,
            ),
            {},
        )

        # Case 3: Active run triggered by interactive human user -> MUST still block.
        con = sqlite3.connect(str(db_path))
        con.execute(
            "UPDATE orchestration_v2_projection_messages SET payload_json=? WHERE message_id='msg-1'",
            (json.dumps({"createdBy": "user", "text": "允许放行，配额是什么？"}),),
        )
        con.commit()
        con.close()
        res = hook.evaluate_pre_invocation(
            self._base_payload("允许放行，配额是什么？"),
            now_ts=self.now_cold,
            config_path=self.cfg,
            state_path=self.state,
            db_path=db_path,
        )
        self.assertEqual(res.get("terminationBehavior"), "terminate")

    def test_default_bypass_window_300s_allows_136s_resend_and_mentions_confirm_word(self) -> None:
        write_transcript(
            self.transcript,
            [
                {
                    "step_index": 85,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts,
                    "input_tokens": 2458,
                    "cache_read_tokens": 262608,
                    "output_tokens": 625,
                },
                {
                    "step_index": 86,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "content": "按我说的方向先做",
                },
            ],
        )
        plugin_cfg = Path(__file__).resolve().parent.parent / "guard_config.json"
        first = hook.evaluate_pre_invocation(
            self._base_payload("按我说的方向先做"),
            now_ts=self.now_cold,
            config_path=plugin_cfg,
            state_path=self.state,
        )
        self.assertEqual(first.get("terminationBehavior"), "terminate")
        msg = first["injectSteps"][0]["errorMessage"]["userMessage"]
        self.assertIn("300s", msg)
        self.assertIn("继续", msg)
        self.assertIsNotNone(T3_STATUS_ERROR_RE.search(msg))

        # Resend same message 136s later (copy-paste + ACP boot delay) -> allowed!
        second = hook.evaluate_pre_invocation(
            self._base_payload("按我说的方向先做"),
            now_ts=self.now_cold + 136,
            config_path=plugin_cfg,
            state_path=self.state,
        )
        self.assertEqual(second, {})

        # Fresh block followed by short confirm word "继续" -> allowed!
        third = hook.evaluate_pre_invocation(
            self._base_payload("另一条长消息"),
            now_ts=self.now_cold + 500,
            config_path=plugin_cfg,
            state_path=self.state,
        )
        self.assertEqual(third.get("terminationBehavior"), "terminate")
        confirm = hook.evaluate_pre_invocation(
            self._base_payload("继续"),
            now_ts=self.now_cold + 640,
            config_path=plugin_cfg,
            state_path=self.state,
        )
        self.assertEqual(confirm, {})


if __name__ == "__main__":
    unittest.main()
