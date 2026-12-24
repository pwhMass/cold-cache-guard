#!/usr/bin/env python3
"""Unit tests for Stop hook arming & detached pre_compact_worker safety guards."""

from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import common
import pre_compact_worker as worker
import pre_invocation_hook as pre_hook
import stop_hook


def create_mock_t3_db(
    db_path: Path,
    *,
    thread_id: str = "thread-1",
    conv_id: str = "conv-1",
    provider_thread_id: str = "pt-1",
    active_pt_id: str = "pt-1",
    archived_at: str | None = None,
    settled_at: str | None = None,
    snoozed_until: str | None = None,
    is_subagent: bool = False,
    run_ordinal: int = 2,
    run_status: str = "completed",
    extra_active_run: bool = False,
    pending_request: bool = False,
    active_subagent: bool = False,
    subagent_status: str = "running",
    subagent_delivery_state: str = "pending",
    latest_user_text: str = "fix the bug",
) -> None:
    if db_path.exists():
        db_path.unlink()
    con = sqlite3.connect(str(db_path))
    con.executescript(
        """
        CREATE TABLE orchestration_v2_projection_provider_threads (
            provider_thread_id TEXT, thread_id TEXT, owner_node_id TEXT,
            provider TEXT, provider_session_id TEXT, status TEXT,
            first_run_ordinal INT, last_run_ordinal INT, updated_at TEXT,
            payload_json TEXT, driver TEXT, provider_instance_id TEXT
        );
        CREATE TABLE orchestration_v2_projection_threads (
            thread_id TEXT, project_id TEXT, title TEXT, default_provider TEXT,
            runtime_mode TEXT, interaction_mode TEXT, active_provider_thread_id TEXT,
            created_at TEXT, updated_at TEXT, archived_at TEXT, deleted_at TEXT,
            payload_json TEXT, provider_instance_id TEXT, fork_run_ids_json TEXT
        );
        CREATE TABLE orchestration_v2_projection_runs (
            run_id TEXT, thread_id TEXT, ordinal INT, provider TEXT,
            provider_thread_id TEXT, status TEXT, requested_at TEXT,
            completed_at TEXT, payload_json TEXT, provider_instance_id TEXT
        );
        CREATE TABLE orchestration_v2_projection_runtime_requests (
            runtime_request_id TEXT, thread_id TEXT, node_id TEXT,
            provider_turn_id TEXT, kind TEXT, status TEXT,
            created_at TEXT, resolved_at TEXT, payload_json TEXT
        );
        CREATE TABLE orchestration_v2_projection_subagents (
            subagent_id TEXT, thread_id TEXT, run_id TEXT, parent_node_id TEXT,
            provider TEXT, provider_thread_id TEXT, child_thread_id TEXT,
            origin TEXT, status TEXT, started_at TEXT, completed_at TEXT,
            updated_at TEXT, payload_json TEXT, driver TEXT,
            provider_instance_id TEXT, completion_delivery_state TEXT
        );
        CREATE TABLE orchestration_v2_projection_messages (
            message_id TEXT, thread_id TEXT, run_id TEXT, node_id TEXT,
            role TEXT, streaming INT, created_at TEXT, updated_at TEXT,
            payload_json TEXT, search_text TEXT
        );
        """
    )
    pt_payload = json.dumps({"nativeThreadRef": {"driver": "antigravity", "nativeId": conv_id}})
    con.execute(
        "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            provider_thread_id,
            thread_id,
            None,
            "antigravity",
            "ps-1",
            "idle",
            1,
            run_ordinal,
            "2026-12-06T09:18:42Z",
            pt_payload,
            "antigravity",
            "antigravity",
        ),
    )
    t_payload = json.dumps(
        {
            "settledAt": settled_at,
            "settledOverride": None,
            "snoozedUntil": snoozed_until,
            "lineage": {"relationshipToParent": "subagent" if is_subagent else None},
        }
    )
    con.execute(
        "INSERT INTO orchestration_v2_projection_threads VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            thread_id,
            "proj-1",
            "Test Thread",
            "antigravity",
            "full-access",
            "default",
            active_pt_id,
            "2026-12-06T06:00:00Z",
            "2026-12-06T09:18:42Z",
            archived_at,
            None,
            t_payload,
            "antigravity",
            None,
        ),
    )
    con.execute(
        "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
        (
            f"run-{run_ordinal}",
            thread_id,
            run_ordinal,
            "antigravity",
            provider_thread_id,
            run_status,
            "2026-12-06T09:00:00Z",
            "2026-12-06T09:18:42Z",
            "{}",
            "antigravity",
        ),
    )
    if extra_active_run:
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                f"run-{run_ordinal + 1}",
                thread_id,
                run_ordinal + 1,
                "antigravity",
                provider_thread_id,
                "running",
                "2026-12-06T09:25:00Z",
                None,
                "{}",
                "antigravity",
            ),
        )
    if pending_request:
        con.execute(
            "INSERT INTO orchestration_v2_projection_runtime_requests VALUES (?,?,?,?,?,?,?,?,?)",
            ("req-1", thread_id, "n-1", "t-1", "approval", "pending", "2026-12-06T09:18:00Z", None, "{}"),
        )
    if active_subagent:
        con.execute(
            "INSERT INTO orchestration_v2_projection_subagents VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "sub-1",
                thread_id,
                f"run-{run_ordinal}",
                "n-1",
                "antigravity",
                provider_thread_id,
                "child-1",
                "app_owned",
                subagent_status,
                "2026-12-06T09:10:00Z",
                "2026-12-06T09:15:00Z" if subagent_status == "completed" else None,
                "2026-12-06T09:18:00Z",
                "{}",
                "antigravity",
                "antigravity",
                subagent_delivery_state,
            ),
        )
    con.execute(
        "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
        (
            "msg-1",
            thread_id,
            f"run-{run_ordinal}",
            "n-1",
            "user",
            0,
            "2026-12-06T09:00:00Z",
            "2026-12-06T09:00:00Z",
            json.dumps({"text": latest_user_text}),
            latest_user_text,
        ),
    )
    con.commit()
    con.close()


class AutoPreCompactTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.tmp = Path(self.tmpdir.name).resolve()
        self.db = self.tmp / "statev2.sqlite"
        self.transcript = self.tmp / "transcript_full.jsonl"
        self.data_dir = self.tmp / "data"
        self.cfg = self.tmp / "guard_config.json"
        self.cfg.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 200000,
                    "high_context_tokens": 0,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 10,
                    "max_pre_compact_idle_minutes": 20,
                    "idle_minutes_threshold": 15,
                    "bypass_window_seconds": 120,
                    "ignore_subagents": True,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                    "force_prefixes": ["!force"],
                    "exempt_commands": ["/compact", "/handoff"],
                }
            ),
            encoding="utf-8",
        )
        self.last_ts_iso = "2026-12-06T09:18:00Z"
        self.last_ts = datetime(2026, 12, 6, 9, 18, 0, tzinfo=timezone.utc).timestamp()

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def _write_planner_transcript(self, tokens: int = 350000, step_index: int = 480) -> None:
        self.transcript.write_text(
            json.dumps(
                {
                    "step_index": step_index,
                    "type": "PLANNER_RESPONSE",
                    "created_at": self.last_ts_iso,
                    "input_tokens": 4000,
                    "cache_read_tokens": tokens - 4000,
                    "output_tokens": 1000,
                }
            )
            + "\n",
            encoding="utf-8",
        )

    def _stop_payload(self, **overrides) -> dict:
        p = {
            "conversationId": "conv-1",
            "rootConversationId": "conv-1",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": True,
            "lastUserInput": "fix the bug",
            "transcriptPath": str(self.transcript),
        }
        p.update(overrides)
        return p

    def test_arms_and_verifies_ready_at_10m_idle(self) -> None:
        create_mock_t3_db(self.db)
        self._write_planner_transcript(tokens=350000)

        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        self.assertEqual(spec["thread_id"], "thread-1")
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        ready, reason = worker.verify_ready_to_compact(
            spec,
            now_ts=self.last_ts + 605,  # 10m 05s
            config_path=self.cfg,
            db_path=self.db,
            data_dir=self.data_dir,
        )
        self.assertTrue(ready, reason)

    def test_pre_invocation_cancels_armed_timer(self) -> None:
        create_mock_t3_db(self.db)
        self._write_planner_transcript(tokens=350000)
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        tpath = common.timer_file_path("conv-1", self.data_dir)
        common.atomic_write_json(tpath, spec)
        self.assertTrue(tpath.is_file())

        # User sends a new message 3 minutes later -> cancels timer.
        pre_hook.evaluate_pre_invocation(
            {
                "conversationId": "conv-1",
                "rootConversationId": "conv-1",
                "invocationNum": 0,
                "lastUserInput": "next step",
                "transcriptPath": str(self.transcript),
            },
            now_ts=self.last_ts + 180,
            config_path=self.cfg,
            data_dir=self.data_dir,
        )
        self.assertFalse(tpath.is_file())
        ready, reason = worker.verify_ready_to_compact(
            spec,
            now_ts=self.last_ts + 605,
            config_path=self.cfg,
            db_path=self.db,
            data_dir=self.data_dir,
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "superseded_or_cancelled")

    def test_aborts_if_laptop_slept_past_max_warm_window(self) -> None:
        create_mock_t3_db(self.db)
        self._write_planner_transcript(tokens=350000)
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # Wakes up 45 minutes later (past 20m ceiling) -> must NOT do cold compaction!
        ready, reason = worker.verify_ready_to_compact(
            spec,
            now_ts=self.last_ts + 45 * 60,
            config_path=self.cfg,
            db_path=self.db,
            data_dir=self.data_dir,
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("cache_likely_already_cold"))

    def test_skips_arming_for_compact_or_busy_or_small_or_non_t3(self) -> None:
        create_mock_t3_db(self.db)
        self._write_planner_transcript(tokens=350000)
        # /compact turn -> never re-arm!
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(lastUserInput="/compact"),
                now_ts=self.last_ts + 2,
                config_path=self.cfg,
                db_path=self.db,
            )
        )
        # fullyIdle=False -> background task still running
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(fullyIdle=False),
                now_ts=self.last_ts + 2,
                config_path=self.cfg,
                db_path=self.db,
            )
        )
        # Subagent
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(conversationId="sub-1", rootConversationId="conv-1"),
                now_ts=self.last_ts + 2,
                config_path=self.cfg,
                db_path=self.db,
            )
        )
        # Small context
        self._write_planner_transcript(tokens=80000)
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
            )
        )

    def test_worker_aborts_if_thread_busy_or_pending_request_or_archived(self) -> None:
        create_mock_t3_db(self.db)
        self._write_planner_transcript(tokens=350000)
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # Thread becomes busy
        create_mock_t3_db(self.db, extra_active_run=True)
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 610, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "thread_busy")

        # Thread has pending approval
        create_mock_t3_db(self.db, pending_request=True)
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 610, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "pending_runtime_request")

        # Thread archived
        create_mock_t3_db(self.db, archived_at="2026-12-06T09:20:00Z")
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 610, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "thread_closed_or_snoozed")

    def test_checkpoint_step_marks_already_compacted(self) -> None:
        create_mock_t3_db(self.db)
        self.transcript.write_text(
            "\n".join(
                [
                    json.dumps(
                        {
                            "step_index": 188,
                            "type": "PLANNER_RESPONSE",
                            "created_at": self.last_ts_iso,
                            "input_tokens": 2892,
                            "cache_read_tokens": 232193,
                            "output_tokens": 2276,
                        }
                    ),
                    json.dumps(
                        {
                            "step_index": 190,
                            "source": "SYSTEM",
                            "type": "CHECKPOINT",
                            "status": "DONE",
                            "created_at": "2026-12-06T09:43:00Z",
                            "input_tokens": 3185,
                            "cache_read_tokens": 235086,
                            "output_tokens": 3977,
                        }
                    ),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(), now_ts=self.last_ts + 1600, config_path=self.cfg, db_path=self.db
            )
        )

    def test_arms_during_claimed_subagent_wakeup_race_and_worker_still_guards(self) -> None:
        self._write_planner_transcript(tokens=336309)

        # Running subagent -> must NOT arm yet.
        create_mock_t3_db(self.db, active_subagent=True, subagent_status="running", subagent_delivery_state="pending")
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
            )
        )

        # Completed subagent with pending delivery (not yet consumed) -> must NOT arm yet.
        create_mock_t3_db(self.db, active_subagent=True, subagent_status="completed", subagent_delivery_state="pending")
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
            )
        )

        # Completed subagent with claimed delivery (being consumed by THIS wakeup turn;
        # T3 marks it `delivered` ~350ms after Stop hook returns) -> MUST arm!
        create_mock_t3_db(self.db, active_subagent=True, subagent_status="completed", subagent_delivery_state="claimed")
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # If still stuck in `claimed` 10m later, worker still aborts safely.
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 610, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "active_subagents")

        # Once T3 finishes marking it `delivered` (~350ms after Stop), worker proceeds.
        create_mock_t3_db(
            self.db, active_subagent=True, subagent_status="completed", subagent_delivery_state="delivered"
        )
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 610, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertTrue(ready, reason)

    def test_arms_during_provider_native_subagent_stop_race_and_worker_still_guards(self) -> None:
        self._write_planner_transcript(tokens=250000)
        create_mock_t3_db(self.db)
        con = sqlite3.connect(str(self.db))
        con.execute(
            "INSERT INTO orchestration_v2_projection_subagents VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "sub-native-1",
                "thread-1",
                "run-2",
                "n-1",
                "antigravity",
                None,
                None,
                "provider_native",
                "running",
                "2026-12-06T09:10:00Z",
                None,
                "2026-12-06T09:18:00Z",
                "{}",
                "antigravity",
                "antigravity",
                None,
            ),
        )
        con.commit()
        con.close()

        # Stop hook fires ~300ms before T3 marks provider_native subagents idle,
        # while AGY already guarantees native subagents finished via fullyIdle=True.
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(fullyIdle=True),
            now_ts=self.last_ts + 2,
            config_path=self.cfg,
            db_path=self.db,
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # If still running 10m later, worker still aborts safely.
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 610, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "active_subagents")

        # Once T3 transitions provider_native subagent to idle, worker proceeds.
        con = sqlite3.connect(str(self.db))
        con.execute("UPDATE orchestration_v2_projection_subagents SET status='idle' WHERE subagent_id='sub-native-1'")
        con.commit()
        con.close()
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 610, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertTrue(ready, reason)

    def test_scheduled_fresh_session_never_armed_and_does_not_break_primary_session(self) -> None:
        self._write_planner_transcript(tokens=250000)
        create_mock_t3_db(self.db, provider_thread_id="pt-1", active_pt_id="pt-1", run_ordinal=2)

        # Arm primary interactive conversation (conv-1 / pt-1).
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(conversationId="conv-1", rootConversationId="conv-1"),
            now_ts=self.last_ts + 2,
            config_path=self.cfg,
            db_path=self.db,
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # Now a fresh_session scheduled task runs on the same thread (pt-3 / conv-sched)
        # and takes over active_provider_thread_id while running.
        con = sqlite3.connect(str(self.db))
        con.execute(
            "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "pt-3",
                "thread-1",
                None,
                "antigravity",
                "ps-3",
                "active",
                3,
                3,
                "2026-12-06T09:24:00Z",
                json.dumps({"nativeThreadRef": {"driver": "antigravity", "nativeId": "conv-sched"}}),
                "antigravity",
                "antigravity",
            ),
        )
        con.execute(
            "UPDATE orchestration_v2_projection_threads SET active_provider_thread_id='pt-3' WHERE thread_id='thread-1'"
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-3",
                "thread-1",
                3,
                "antigravity",
                "pt-3",
                "running",
                "2026-12-06T09:23:00Z",
                None,
                json.dumps({"freshContext": True, "startedAt": "2026-12-06T09:23:01Z", "userMessageId": "msg-sched-3"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-sched-3",
                "thread-1",
                "run-3",
                "n-3",
                "user",
                0,
                "2026-12-06T09:23:00Z",
                "2026-12-06T09:23:00Z",
                json.dumps({"createdBy": "agent", "scheduledTaskId": "scheduled-task:hb", "text": "heartbeat"}),
                "heartbeat",
            ),
        )
        con.commit()
        con.close()

        # 1) While side scheduled run is running, primary session returns retryable `side_run_busy`.
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 610, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "side_run_busy")
        self.assertIn(reason, worker.RETRYABLE_BUSY_REASONS)

        # 2) The fresh_session scheduled run itself must NEVER be armed even if >= 200k tokens.
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(conversationId="conv-sched", rootConversationId="conv-sched"),
                now_ts=self.last_ts + 610,
                config_path=self.cfg,
                db_path=self.db,
            )
        )

        # 3) Once the fresh_session scheduled run finishes (even while active_provider_thread_id
        # still points to pt-3 and latest_run_ordinal == 3), primary session pt-1 is ready to compact!
        con = sqlite3.connect(str(self.db))
        con.execute("UPDATE orchestration_v2_projection_runs SET status='completed', completed_at='2026-12-06T09:28:30Z' WHERE run_id='run-3'")
        con.commit()
        con.close()
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 640, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertTrue(ready, reason)

        # 4) However, if a NON-scheduled manual freshContext run starts, pt-1 predates the
        # context boundary and must NOT be compacted.
        con = sqlite3.connect(str(self.db))
        con.execute(
            "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "pt-4",
                "thread-1",
                None,
                "antigravity",
                "ps-4",
                "idle",
                4,
                4,
                "2026-12-06T09:29:00Z",
                json.dumps({"nativeThreadRef": {"driver": "antigravity", "nativeId": "conv-manual-fresh"}}),
                "antigravity",
                "antigravity",
            ),
        )
        con.execute(
            "UPDATE orchestration_v2_projection_threads SET active_provider_thread_id='pt-4' WHERE thread_id='thread-1'"
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-4",
                "thread-1",
                4,
                "antigravity",
                "pt-4",
                "completed",
                "2026-12-06T09:29:00Z",
                "2026-12-06T09:29:10Z",
                json.dumps({"freshContext": True, "startedAt": "2026-12-06T09:29:01Z", "userMessageId": "msg-4"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-4",
                "thread-1",
                "run-4",
                "n-4",
                "user",
                0,
                "2026-12-06T09:29:00Z",
                "2026-12-06T09:29:00Z",
                json.dumps({"createdBy": "user", "text": "fresh manual start"}),
                "fresh manual start",
            ),
        )
        con.commit()
        con.close()
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 670, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "provider_thread_inactive")

    def test_accelerates_pre_compact_before_upcoming_fresh_session_scheduled_task(self) -> None:
        """30m fresh_session heartbeat fires 10m after user turn."""
        self.cfg.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 200000,
                    "high_context_tokens": 0,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 25,
                    "max_pre_compact_idle_minutes": 35,
                    "scheduled_pre_compact_min_idle_minutes": 5,
                    "scheduled_pre_compact_lead_seconds": 120,
                    "idle_minutes_threshold": 60,
                    "bypass_window_seconds": 120,
                    "ignore_subagents": True,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                    "force_prefixes": ["!force"],
                    "exempt_commands": ["/compact", "/handoff"],
                }
            ),
            encoding="utf-8",
        )
        self._write_planner_transcript(tokens=382000)
        create_mock_t3_db(self.db, provider_thread_id="pt-1", active_pt_id="pt-1", run_ordinal=30)

        def _set_scheduled_task(next_run_iso: str, *, thread_mode: str = "fresh_session", enabled: int = 1) -> None:
            con = sqlite3.connect(str(self.db))
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS scheduled_tasks (
                    task_id TEXT PRIMARY KEY,
                    thread_id TEXT,
                    enabled INTEGER NOT NULL,
                    next_run_at TEXT,
                    thread_mode TEXT NOT NULL
                )
                """
            )
            con.execute("DELETE FROM scheduled_tasks")
            con.execute(
                "INSERT INTO scheduled_tasks VALUES (?,?,?,?,?)",
                ("scheduled-task:hb", "thread-1", enabled, next_run_iso, thread_mode),
            )
            con.commit()
            con.close()

        # Scheduled fresh_session task fires 10m after last_ts (09:28:00Z).
        _set_scheduled_task("2026-12-06T09:28:00Z")

        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        self.assertIsNotNone(spec.get("next_fresh_scheduled_run_ts"))
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # At +4m (below 5m min early idle): must NOT trigger yet.
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 4 * 60, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("too_early:"), reason)

        # At +6m (past 5m min idle, but 4m before next_run_at > 120s lead): must NOT trigger yet.
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 6 * 60, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("too_early:"), reason)

        # At +8m (120s before 09:28:00Z, 8m idle >= 5m): MUST trigger early!
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 8 * 60, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertTrue(ready, reason)
        self.assertEqual(reason, "ok_before_scheduled_fresh_run")

        # Non-fresh_session (`continue`) or disabled tasks must NOT accelerate compaction.
        _set_scheduled_task("2026-12-06T09:28:00Z", thread_mode="continue", enabled=1)
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 8 * 60, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("too_early:"), reason)

        _set_scheduled_task("2026-12-06T09:28:00Z", thread_mode="fresh_session", enabled=0)
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 8 * 60, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("too_early:"), reason)

        # If next_run_at is only 3m away (09:21:00Z), at +1m (lead window) idle < 5m -> do NOT interrupt user.
        _set_scheduled_task("2026-12-06T09:21:00Z", thread_mode="fresh_session", enabled=1)
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 60, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("too_early:"), reason)

        # Normal 25m trigger still works once idle reaches 25m even with no imminent scheduled run.
        _set_scheduled_task("2026-12-06T09:58:00Z", thread_mode="fresh_session", enabled=1)
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 25 * 60 + 5, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertTrue(ready, reason)
        self.assertEqual(reason, "ok")

    def test_worker_loop_fires_before_scheduled_task_and_handles_defer_back_to_wait(self) -> None:
        from unittest import mock

        self._write_planner_transcript(tokens=382000)
        create_mock_t3_db(self.db, provider_thread_id="pt-1", active_pt_id="pt-1", run_ordinal=30)
        con = sqlite3.connect(str(self.db))
        con.execute(
            """
            CREATE TABLE scheduled_tasks (
                task_id TEXT PRIMARY KEY,
                thread_id TEXT,
                enabled INTEGER NOT NULL,
                next_run_at TEXT,
                thread_mode TEXT NOT NULL
            )
            """
        )
        con.execute(
            "INSERT INTO scheduled_tasks VALUES (?,?,?,?,?)",
            ("scheduled-task:hb", "thread-1", 1, "2026-12-06T09:26:00Z", "fresh_session"),
        )
        con.commit()
        con.close()

        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # Simulate clock starting at +5m30s, hitting early_due at +6m (120s before 09:26:00Z),
        # getting side_run_busy once, then too_early once, then ok_before_scheduled_fresh_run.
        fake_now = [self.last_ts + 330.0]

        def fake_time() -> float:
            return fake_now[0]

        def fake_sleep(dt: float) -> None:
            fake_now[0] += max(dt, 15.0)

        verify_outcomes = iter(
            [
                (False, "side_run_busy"),
                (False, "too_early:375s"),
                (True, "ok_before_scheduled_fresh_run"),
            ]
        )

        with (
            mock.patch.object(worker.time, "time", side_effect=fake_time),
            mock.patch.object(worker.time, "sleep", side_effect=fake_sleep),
            mock.patch.object(
                worker, "verify_ready_to_compact", side_effect=lambda *a, **kw: next(verify_outcomes)
            ),
            mock.patch.object(
                worker,
                "dispatch_silent_compact",
                return_value=worker.SilentDispatchResult(0, "", pre_dispatch=False),
            ) as mock_silent,
        ):
            rc = worker.run_worker(
                "conv-1",
                spec["arm_token"],
                config_path=self.cfg,
                data_dir=self.data_dir,
            )

        self.assertEqual(rc, 0)
        self.assertEqual(mock_silent.call_count, 1)
        self.assertEqual(mock_silent.call_args[0][2], "thread-1")
        log_text = (self.data_dir / "pre_compact.log").read_text(encoding="utf-8")
        self.assertIn("defer thread=thread-1 conv=conv-1 reason=side_run_busy", log_text)
        self.assertIn("trigger=before_scheduled_fresh_run", log_text)
        self.assertIn("mode=silent_ws", log_text)
        self.assertNotIn("skip thread=thread-1", log_text)

    def test_automated_wakeup_uses_human_idle_for_pre_scheduled_compact(self) -> None:
        """Human ended 10m ago, delegated_completion ended 3m before heartbeat."""
        self.cfg.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 200000,
                    "high_context_tokens": 0,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 25,
                    "max_pre_compact_idle_minutes": 35,
                    "max_busy_defer_idle_minutes": 50,
                    "scheduled_pre_compact_min_idle_minutes": 5,
                    "scheduled_pre_compact_lead_seconds": 120,
                    "idle_minutes_threshold": 60,
                    "bypass_window_seconds": 300,
                    "ignore_subagents": True,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                    "force_prefixes": ["!force"],
                    "exempt_commands": ["/compact", "/handoff"],
                }
            ),
            encoding="utf-8",
        )
        self._write_planner_transcript(tokens=265691)
        create_mock_t3_db(self.db, provider_thread_id="pt-1", active_pt_id="pt-1", run_ordinal=73)
        con = sqlite3.connect(str(self.db))
        con.execute(
            "UPDATE orchestration_v2_projection_runs SET completed_at=? WHERE run_id='run-73'",
            ("2026-12-06T09:08:01Z",),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-74",
                "thread-1",
                74,
                "antigravity",
                "pt-1",
                "completed",
                "2026-12-06T09:16:00Z",
                "2026-12-06T09:18:10Z",
                json.dumps({"userMessageId": "msg-74", "completedAt": "2026-12-06T09:18:10Z"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-74",
                "thread-1",
                "run-74",
                "n-74",
                "user",
                0,
                "2026-12-06T09:16:00Z",
                "2026-12-06T09:16:00Z",
                json.dumps(
                    {
                        "createdBy": "agent",
                        "delegatedCompletion": {"taskIds": ["t-74"]},
                        "text": "Delegated task completed",
                    }
                ),
                "Delegated task completed",
            ),
        )
        con.execute(
            """
            CREATE TABLE scheduled_tasks (
                task_id TEXT PRIMARY KEY,
                thread_id TEXT,
                enabled INTEGER NOT NULL,
                next_run_at TEXT,
                thread_mode TEXT NOT NULL
            )
            """
        )
        con.execute(
            "INSERT INTO scheduled_tasks VALUES (?,?,?,?,?)",
            ("scheduled-task:hb", "thread-1", 1, "2026-12-06T09:21:19Z", "fresh_session"),
        )
        con.commit()
        con.close()

        armed_at = self.last_ts + 9  # 09:18:10Z
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        self.assertTrue(spec["latest_provider_run_is_automated"])
        self.assertEqual(
            spec["last_human_activity_ts"],
            datetime(2026, 12, 6, 9, 8, 1, tzinfo=timezone.utc).timestamp(),
        )
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # At armed_at + 26s (< strict 30s settle): must NOT fire yet!
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=armed_at + 26, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("too_early:"), reason)

        # At 09:19:19Z (120s before 09:21:19Z, 69s settled >= 30s, human idle 11m18s >= 5m): MUST fire early!
        fire_ts = datetime(2026, 12, 6, 9, 19, 19, tzinfo=timezone.utc).timestamp()
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=fire_ts, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertTrue(ready, reason)
        self.assertEqual(reason, "ok_before_scheduled_fresh_run")

        # If human was ONLY idle 2m ago before the automated wakeup, must NOT fire yet.
        spec_recent_human = dict(spec)
        spec_recent_human["last_human_activity_ts"] = fire_ts - 120
        ready, reason = worker.verify_ready_to_compact(
            spec_recent_human, now_ts=fire_ts, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("too_early:"), reason)

    def test_side_run_busy_extends_window_and_aborts_on_sleep_jump(self) -> None:
        """Active side_run_busy deferral survives 35m..50m; sleep jump during poll or verify aborts at 35m."""
        from unittest import mock

        self.cfg.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 200000,
                    "high_context_tokens": 0,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 25,
                    "max_pre_compact_idle_minutes": 35,
                    "max_busy_defer_idle_minutes": 50,
                    "scheduled_pre_compact_min_idle_minutes": 5,
                    "scheduled_pre_compact_lead_seconds": 120,
                    "idle_minutes_threshold": 60,
                    "bypass_window_seconds": 300,
                    "ignore_subagents": True,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                    "force_prefixes": ["!force"],
                    "exempt_commands": ["/compact", "/handoff"],
                }
            ),
            encoding="utf-8",
        )
        self._write_planner_transcript(tokens=265691)
        create_mock_t3_db(self.db, provider_thread_id="pt-1", active_pt_id="pt-1", run_ordinal=74)
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # 1) Direct check at 37m WITHOUT allow_busy_defer_window -> aborted.
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=self.last_ts + 37 * 60, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("cache_likely_already_cold:"), reason)

        # 2) Direct check at 37m WITH allow_busy_defer_window -> ok_after_side_busy.
        ready, reason = worker.verify_ready_to_compact(
            spec,
            now_ts=self.last_ts + 37 * 60,
            config_path=self.cfg,
            db_path=self.db,
            data_dir=self.data_dir,
            allow_busy_defer_window=True,
        )
        self.assertTrue(ready, reason)
        self.assertEqual(reason, "ok_after_side_busy")

        # 3) Past 50m even WITH allow_busy_defer_window -> aborted.
        ready, reason = worker.verify_ready_to_compact(
            spec,
            now_ts=self.last_ts + 51 * 60,
            config_path=self.cfg,
            db_path=self.db,
            data_dir=self.data_dir,
            allow_busy_defer_window=True,
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("cache_likely_already_cold:"), reason)

        # 4) Worker loop: actively polling side_run_busy 25m -> 37m -> fires /compact!
        con = sqlite3.connect(str(self.db))
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-side",
                "thread-1",
                75,
                "antigravity",
                "pt-side",
                "running",
                "2026-12-06T09:21:00Z",
                None,
                json.dumps({"freshContext": True, "startedAt": "2026-12-06T09:21:01Z"}),
                "antigravity",
            ),
        )
        con.commit()
        con.close()

        fake_now = [self.last_ts + 25 * 60 + 5]
        cleared = [False]

        def fake_time() -> float:
            return fake_now[0]

        def fake_sleep(dt: float) -> None:
            fake_now[0] += max(dt, 15.0)
            if not cleared[0] and fake_now[0] >= self.last_ts + 37 * 60:
                c = sqlite3.connect(str(self.db))
                c.execute("UPDATE orchestration_v2_projection_runs SET status='completed' WHERE run_id='run-side'")
                c.commit()
                c.close()
                cleared[0] = True

        with (
            mock.patch.object(worker.time, "time", side_effect=fake_time),
            mock.patch.object(worker.time, "sleep", side_effect=fake_sleep),
            mock.patch.object(
                worker,
                "dispatch_silent_compact",
                return_value=worker.SilentDispatchResult(0, "", pre_dispatch=False),
            ) as mock_run,
        ):
            rc = worker.run_worker(
                "conv-1",
                spec["arm_token"],
                config_path=self.cfg,
                data_dir=self.data_dir,
            )

        self.assertEqual(rc, 0)
        self.assertEqual(mock_run.call_count, 1)
        log_text = (self.data_dir / "pre_compact.log").read_text(encoding="utf-8")
        self.assertIn("defer thread=thread-1 conv=conv-1 reason=side_run_busy", log_text)
        self.assertIn("trigger=after_side_busy", log_text)

        # 5) Sleep jump BEFORE 35m (25m -> 34m, still busy, clears at 37m) -> permanently revokes grace -> aborts at 35m.
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)
        con = sqlite3.connect(str(self.db))
        con.execute("UPDATE orchestration_v2_projection_runs SET status='running' WHERE run_id='run-side'")
        con.commit()
        con.close()

        s1_now = [self.last_ts + 25 * 60 + 5]
        s1_jumped = [False]
        s1_cleared = [False]

        def s1_time() -> float:
            return s1_now[0]

        def s1_sleep(dt: float) -> None:
            if not s1_jumped[0]:
                s1_now[0] = self.last_ts + 34 * 60
                s1_jumped[0] = True
            else:
                s1_now[0] += max(dt, 15.0)
                if not s1_cleared[0] and s1_now[0] >= self.last_ts + 37 * 60:
                    c = sqlite3.connect(str(self.db))
                    c.execute("UPDATE orchestration_v2_projection_runs SET status='completed' WHERE run_id='run-side'")
                    c.commit()
                    c.close()
                    s1_cleared[0] = True

        with (
            mock.patch.object(worker.time, "time", side_effect=s1_time),
            mock.patch.object(worker.time, "sleep", side_effect=s1_sleep),
            mock.patch.object(
                worker,
                "dispatch_silent_compact",
                return_value=worker.SilentDispatchResult(0, "", pre_dispatch=False),
            ) as mock_run_s1,
        ):
            rc2 = worker.run_worker(
                "conv-1",
                spec["arm_token"],
                config_path=self.cfg,
                data_dir=self.data_dir,
            )

        self.assertEqual(rc2, 0)
        self.assertEqual(mock_run_s1.call_count, 0)

        # 6) Suspend occurring BETWEEN poll timestamp and verify completion (25m defer -> 40m resume mid-verify) -> aborts!
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)
        con = sqlite3.connect(str(self.db))
        con.execute("UPDATE orchestration_v2_projection_runs SET status='running' WHERE run_id='run-side'")
        con.commit()
        con.close()

        s2_now = [self.last_ts + 25 * 60 + 5]
        orig_verify = worker.verify_ready_to_compact
        verify_calls = [0]

        def s2_time() -> float:
            return s2_now[0]

        def s2_sleep(dt: float) -> None:
            s2_now[0] += max(dt, 15.0)
            c = sqlite3.connect(str(self.db))
            c.execute("UPDATE orchestration_v2_projection_runs SET status='completed' WHERE run_id='run-side'")
            c.commit()
            c.close()

        def s2_verify(*args, **kwargs):
            verify_calls[0] += 1
            res = orig_verify(*args, **kwargs)
            if verify_calls[0] == 2:
                # Simulate host suspend between poll now and post-verify check (jumps to 40m)!
                s2_now[0] = self.last_ts + 40 * 60
            return res

        with (
            mock.patch.object(worker.time, "time", side_effect=s2_time),
            mock.patch.object(worker.time, "sleep", side_effect=s2_sleep),
            mock.patch.object(worker, "verify_ready_to_compact", side_effect=s2_verify),
            mock.patch.object(
                worker,
                "dispatch_silent_compact",
                return_value=worker.SilentDispatchResult(0, "", pre_dispatch=False),
            ) as mock_run_s2,
        ):
            rc3 = worker.run_worker(
                "conv-1",
                spec["arm_token"],
                config_path=self.cfg,
                data_dir=self.data_dir,
            )

        self.assertEqual(rc3, 0)
        self.assertEqual(mock_run_s2.call_count, 0)

    def test_automated_followup_and_missing_completed_at_preserve_human_activity(self) -> None:
        """Human run with mid-run delegatedCompletion OR missing completed_at uses latest human timestamp."""
        self._write_planner_transcript(tokens=265691)
        create_mock_t3_db(self.db, provider_thread_id="pt-1", active_pt_id="pt-1", run_ordinal=73)
        con = sqlite3.connect(str(self.db))
        # Human run ord=73 started 10m ago, completed_at is NULL, but received a human follow-up 1m ago!
        con.execute(
            "UPDATE orchestration_v2_projection_runs SET requested_at=?, completed_at=NULL, payload_json=? WHERE run_id='run-73'",
            (
                "2026-12-06T09:08:00Z",
                json.dumps({"startedAt": "2026-12-06T09:08:01Z", "userMessageId": "msg-73-a"}),
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-73-b",
                "thread-1",
                "run-73",
                "n-73b",
                "user",
                0,
                "2026-12-06T09:17:00Z",
                "2026-12-06T09:17:00Z",
                json.dumps({"createdBy": "user", "text": "补充一条人类追问"}),
                "补充一条人类追问",
            ),
        )
        # Automated delegated_completion run ord=74 right after.
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-74",
                "thread-1",
                74,
                "antigravity",
                "pt-1",
                "completed",
                "2026-12-06T09:17:10Z",
                "2026-12-06T09:18:01Z",
                json.dumps({"userMessageId": "msg-74", "completedAt": "2026-12-06T09:18:01Z"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-74",
                "thread-1",
                "run-74",
                "n-74",
                "user",
                0,
                "2026-12-06T09:17:10Z",
                "2026-12-06T09:17:10Z",
                json.dumps(
                    {
                        "createdBy": "agent",
                        "delegatedCompletion": {"taskIds": ["t-74"]},
                        "text": "Delegated task finished",
                    }
                ),
                "Delegated task finished",
            ),
        )
        con.execute(
            """
            CREATE TABLE scheduled_tasks (
                task_id TEXT PRIMARY KEY,
                thread_id TEXT,
                enabled INTEGER NOT NULL,
                next_run_at TEXT,
                thread_mode TEXT NOT NULL
            )
            """
        )
        con.execute(
            "INSERT INTO scheduled_tasks VALUES (?,?,?,?,?)",
            ("scheduled-task:hb", "thread-1", 1, "2026-12-06T09:20:00Z", "fresh_session"),
        )
        con.commit()
        con.close()

        armed_at = self.last_ts  # 09:18:01Z
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        # Human follow-up was at 09:17:00Z, NOT startedAt 09:08:01Z!
        self.assertEqual(
            spec["last_human_activity_ts"],
            datetime(2026, 12, 6, 9, 17, 0, tzinfo=timezone.utc).timestamp(),
        )
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # At 09:18:35Z (only 95s after 09:17:00Z human follow-up): must NOT fire early!
        ready, reason = worker.verify_ready_to_compact(
            spec, now_ts=armed_at + 34, config_path=self.cfg, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ready)
        self.assertTrue(reason.startswith("too_early:"), reason)

        # Also verify a human run with a later automated follow-up in the SAME run is NOT purely automated.
        con = sqlite3.connect(str(self.db))
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-81",
                "thread-1",
                81,
                "antigravity",
                "pt-1",
                "completed",
                "2026-12-06T09:17:30Z",
                "2026-12-06T09:18:10Z",
                json.dumps({"userMessageId": "msg-81-human", "completedAt": "2026-12-06T09:18:10Z"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-81-human",
                "thread-1",
                "run-81",
                "n-81a",
                "user",
                0,
                "2026-12-06T09:17:30Z",
                "2026-12-06T09:17:30Z",
                json.dumps({"createdBy": "user", "text": "先按我说的方向做"}),
                "先按我说的方向做",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-81-auto",
                "thread-1",
                "run-81",
                "n-81b",
                "user",
                0,
                "2026-12-06T09:17:50Z",
                "2026-12-06T09:17:50Z",
                json.dumps(
                    {
                        "createdBy": "agent",
                        "delegatedCompletion": {"taskIds": ["t-81"]},
                        "text": "Delegated task finished",
                    }
                ),
                "Delegated task finished",
            ),
        )
        con.commit()
        con.close()

        spec2 = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 9, config_path=self.cfg, db_path=self.db
        )
        assert spec2 is not None
        self.assertFalse(spec2["latest_provider_run_is_automated"])
        self.assertEqual(
            spec2["last_human_activity_ts"],
            datetime(2026, 12, 6, 9, 18, 10, tzinfo=timezone.utc).timestamp(),
        )

    def test_load_config_handles_invalid_and_overflow_busy_defer_safely(self) -> None:
        """Omitted, 0, non-numeric, bool, or 1e309 overflow falls back consistently without skipping later fields."""
        custom_abs_db = str((self.tmp / "custom" / "statev2.sqlite").resolve())
        base = {
            "enabled": True,
            "pre_compact_idle_minutes": 25,
            "max_pre_compact_idle_minutes": 35,
            "idle_minutes_threshold": 45,
            "t3_state_db": custom_abs_db,
        }
        overflow_raw = (
            '{"enabled": true, "pre_compact_idle_minutes": 25, '
            '"max_pre_compact_idle_minutes": 35, "max_busy_defer_idle_minutes": 1e309, '
            '"idle_minutes_threshold": 45, "t3_state_db": ' + json.dumps(custom_abs_db) + '}'
        )
        cases = [
            ("omitted", json.dumps(base)),
            ("zero", json.dumps({**base, "max_busy_defer_idle_minutes": 0})),
            ("str", json.dumps({**base, "max_busy_defer_idle_minutes": "oops"})),
            ("bool", json.dumps({**base, "max_busy_defer_idle_minutes": True})),
            ("overflow", overflow_raw),
        ]
        for label, raw_json in cases:
            p = self.tmp / f"cfg_{label}.json"
            p.write_text(raw_json, encoding="utf-8")
            cfg = common.load_config(p)
            self.assertEqual(cfg["max_busy_defer_idle_minutes"], 40, label)
            self.assertEqual(cfg["idle_minutes_threshold"], 45, label)
            self.assertEqual(cfg["t3_state_db"], custom_abs_db, label)

    def test_worker_sleep_deadline_respects_strict_30s_settle_before_heartbeat(self) -> None:
        """Starting at +11s with strict 30s settle and heartbeat at +31s fires at +30s (not +26s and not +39s)."""
        from unittest import mock

        self._write_planner_transcript(tokens=265691)
        create_mock_t3_db(self.db, provider_thread_id="pt-1", active_pt_id="pt-1", run_ordinal=73)
        con = sqlite3.connect(str(self.db))
        con.execute(
            "UPDATE orchestration_v2_projection_runs SET completed_at=? WHERE run_id='run-73'",
            ("2026-12-06T09:08:01Z",),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-74",
                "thread-1",
                74,
                "antigravity",
                "pt-1",
                "completed",
                "2026-12-06T09:16:00Z",
                "2026-12-06T09:18:01Z",
                json.dumps({"userMessageId": "msg-74", "completedAt": "2026-12-06T09:18:01Z"}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-74",
                "thread-1",
                "run-74",
                "n-74",
                "user",
                0,
                "2026-12-06T09:16:00Z",
                "2026-12-06T09:16:00Z",
                json.dumps(
                    {
                        "createdBy": "agent",
                        "delegatedCompletion": {"taskIds": ["t-74"]},
                        "text": "Delegated task finished",
                    }
                ),
                "Delegated task finished",
            ),
        )
        con.execute(
            """
            CREATE TABLE scheduled_tasks (
                task_id TEXT PRIMARY KEY,
                thread_id TEXT,
                enabled INTEGER NOT NULL,
                next_run_at TEXT,
                thread_mode TEXT NOT NULL
            )
            """
        )
        # Heartbeat is due at armed_at + 31s (09:18:32Z).
        con.execute(
            "INSERT INTO scheduled_tasks VALUES (?,?,?,?,?)",
            ("scheduled-task:hb", "thread-1", 1, "2026-12-06T09:18:32Z", "fresh_session"),
        )
        con.commit()
        con.close()

        armed_at = self.last_ts  # 09:18:01Z
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        fake_now = [armed_at + 11.0]
        sent_at: list[float] = []

        def fake_time() -> float:
            return fake_now[0]

        def fake_sleep(dt: float) -> None:
            fake_now[0] += dt

        def fake_silent(*args, **kwargs):
            sent_at.append(fake_now[0])
            return worker.SilentDispatchResult(0, "", pre_dispatch=False)

        with (
            mock.patch.object(worker.time, "time", side_effect=fake_time),
            mock.patch.object(worker.time, "sleep", side_effect=fake_sleep),
            mock.patch.object(worker, "dispatch_silent_compact", side_effect=fake_silent),
        ):
            rc = worker.run_worker(
                "conv-1",
                spec["arm_token"],
                config_path=self.cfg,
                data_dir=self.data_dir,
            )

        self.assertEqual(rc, 0)
        self.assertEqual(len(sent_at), 1)
        # Must wait full 30s settle (not fire at +26s) AND fire before +31s heartbeat!
        self.assertGreaterEqual(sent_at[0], armed_at + 30.0)
        self.assertLess(sent_at[0], armed_at + 31.0)

    def test_high_context_tier_compacts_at_5m_while_250k_waits_normal_idle(self) -> None:
        """Context >=300k triggers fast 5m idle compaction (`ok_high_context`); 250k still waits 25m."""
        from unittest import mock

        cfg_path = self.tmp / "cfg_high_tier.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 200000,
                    "high_context_tokens": 300000,
                    "high_context_idle_minutes": 5,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 25,
                    "max_pre_compact_idle_minutes": 35,
                    "idle_minutes_threshold": 60,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                }
            ),
            encoding="utf-8",
        )
        create_mock_t3_db(self.db, provider_thread_id="pt-1", active_pt_id="pt-1", run_ordinal=10)
        armed_at = self.last_ts

        # 1. At 250k tokens: 5m idle is still too_early (waits for 25m normal tier).
        self._write_planner_transcript(tokens=250000)
        spec_250k = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=cfg_path, db_path=self.db
        )
        assert spec_250k is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec_250k)
        ok, reason = worker.verify_ready_to_compact(
            spec_250k,
            now_ts=armed_at + 305,
            config_path=cfg_path,
            db_path=self.db,
            data_dir=self.data_dir,
        )
        self.assertFalse(ok)
        self.assertTrue(reason.startswith("too_early:"), reason)

        # 2. At 305k tokens: 4m idle is too_early; 5m idle fires ok_high_context.
        self._write_planner_transcript(tokens=305000)
        spec_305k = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=cfg_path, db_path=self.db
        )
        assert spec_305k is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec_305k)
        ok_4m, reason_4m = worker.verify_ready_to_compact(
            spec_305k,
            now_ts=armed_at + 240,
            config_path=cfg_path,
            db_path=self.db,
            data_dir=self.data_dir,
        )
        self.assertFalse(ok_4m)
        self.assertTrue(reason_4m.startswith("too_early:"), reason_4m)

        ok_5m, reason_5m = worker.verify_ready_to_compact(
            spec_305k,
            now_ts=armed_at + 300,
            config_path=cfg_path,
            db_path=self.db,
            data_dir=self.data_dir,
        )
        self.assertTrue(ok_5m, reason_5m)
        self.assertEqual(reason_5m, "ok_high_context")

        # 3. Verify run_worker sleeps to ~5m and logs trigger=high_context.
        fake_now = [armed_at + 1.0]
        sent_at: list[float] = []

        def fake_time() -> float:
            return fake_now[0]

        def fake_sleep(dt: float) -> None:
            fake_now[0] += dt

        def fake_silent(*args, **kwargs):
            sent_at.append(fake_now[0])
            return worker.SilentDispatchResult(0, "", pre_dispatch=False)

        with (
            mock.patch.object(worker.time, "time", side_effect=fake_time),
            mock.patch.object(worker.time, "sleep", side_effect=fake_sleep),
            mock.patch.object(worker, "dispatch_silent_compact", side_effect=fake_silent),
        ):
            rc = worker.run_worker(
                "conv-1",
                spec_305k["arm_token"],
                config_path=cfg_path,
                data_dir=self.data_dir,
            )

        self.assertEqual(rc, 0)
        self.assertEqual(len(sent_at), 1)
        self.assertGreaterEqual(sent_at[0], armed_at + 300.0)
        self.assertLess(sent_at[0], armed_at + 320.0)
        log_text = (self.data_dir / "pre_compact.log").read_text(encoding="utf-8")
        self.assertIn("trigger=high_context", log_text)

    def test_high_context_tier_can_be_disabled_and_handles_invalid_config(self) -> None:
        """Setting high_context_tokens=0 or high_context_idle_minutes=0 disables fast tier; bad values fall back."""
        for label, extra in (
            ("disabled_tokens", {"high_context_tokens": 0}),
            ("disabled_idle", {"high_context_idle_minutes": 0}),
        ):
            p = self.tmp / f"cfg_{label}.json"
            p.write_text(
                json.dumps(
                    {
                        "min_context_tokens": 200000,
                        "pre_compact_idle_minutes": 25,
                        "max_pre_compact_idle_minutes": 35,
                        **extra,
                    }
                ),
                encoding="utf-8",
            )
            cfg = common.load_config(p)
            idle_m, is_high = common.effective_pre_compact_idle_minutes(cfg, 350000)
            self.assertEqual((idle_m, is_high), (25, False), label)

        bad_p = self.tmp / "cfg_high_bad.json"
        bad_p.write_text(
            '{"high_context_tokens": true, "high_context_idle_minutes": 1e309, "min_context_tokens": 200000}',
            encoding="utf-8",
        )
        bad_cfg = common.load_config(bad_p)
        self.assertEqual(bad_cfg["high_context_tokens"], 300000)
        self.assertEqual(bad_cfg["high_context_idle_minutes"], 5)

    def test_silent_ws_dispatch_end_to_end_with_mock_server_and_revokes_session(self) -> None:
        """Silent auto-compact issues scoped token, gets WS ticket, sends silent server-agent /compact (omitting idleCompaction), and revokes session."""
        import base64
        import hashlib
        import socket
        import struct
        import threading
        from unittest import mock

        captured: dict[str, object] = {"rpc_reqs": [], "rpc_pongs": 0, "ws_pongs": 0}
        secret_token = "tok-super-secret-value-123"
        secret_ticket = "tkt-super-secret-value-456"

        def make_server_frame(opcode: int, payload: bytes, fin: bool = True) -> bytes:
            b1 = (0x80 if fin else 0x00) | (opcode & 0x0F)
            n = len(payload)
            if n < 126:
                hdr = bytes([b1, n])
            elif n < 65536:
                hdr = bytes([b1, 126]) + struct.pack("!H", n)
            else:
                hdr = bytes([b1, 127]) + struct.pack("!Q", n)
            return hdr + payload

        def read_client_frame(conn: socket.socket, buf: bytearray) -> tuple[int, bytes]:
            def need(n: int) -> bytes:
                while len(buf) < n:
                    chunk = conn.recv(4096)
                    if not chunk:
                        raise RuntimeError("client_eof")
                    buf.extend(chunk)
                out = bytes(buf[:n])
                del buf[:n]
                return out

            b1, b2 = need(2)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", need(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", need(8))[0]
            mask = need(4) if masked else None
            payload = need(length)
            if mask:
                payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
            return opcode, payload

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        port = srv.getsockname()[1]
        srv.listen(4)
        srv.settimeout(5.0)

        def server_loop() -> None:
            for _ in range(2):
                conn, _ = srv.accept()
                conn.settimeout(5.0)
                try:
                    raw = b""
                    while b"\r\n\r\n" not in raw:
                        chunk = conn.recv(4096)
                        if not chunk:
                            return
                        raw += chunk
                    hdr_bytes, rest = raw.split(b"\r\n\r\n", 1)
                    lines = hdr_bytes.decode("iso-8859-1").split("\r\n")
                    req_line = lines[0]
                    hdrs = {}
                    for line in lines[1:]:
                        if ":" in line:
                            k, v = line.split(":", 1)
                            hdrs[k.strip().lower()] = v.strip()

                    if req_line.startswith("POST /api/auth/websocket-ticket/rpc "):
                        captured["ticket_auth"] = hdrs.get("authorization")
                        body = json.dumps({"ticket": secret_ticket, "expiresAt": "2026-12-15T20:00:00Z"}).encode()
                        resp = (
                            b"HTTP/1.1 200 OK\r\n"
                            b"Content-Type: application/json\r\n"
                            + f"Content-Length: {len(body)}\r\n\r\n".encode()
                            + body
                        )
                        conn.sendall(resp)
                    elif req_line.startswith("GET /ws?"):
                        captured["ws_req_line"] = req_line
                        accept = base64.b64encode(
                            hashlib.sha1((hdrs["sec-websocket-key"] + worker.WS_GUID).encode("ascii")).digest()
                        ).decode("ascii")
                        conn.sendall(
                            (
                                "HTTP/1.1 101 Switching Protocols\r\n"
                                "Upgrade: websocket\r\n"
                                "Connection: Upgrade\r\n"
                                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
                            ).encode("ascii")
                        )
                        buf = bytearray(rest)
                        op, payload = read_client_frame(conn, buf)
                        assert op == 0x1
                        req_obj = json.loads(payload.decode("utf-8"))
                        captured["rpc_reqs"].append(req_obj)

                        # Send WS ping + Effect RPC ping + fragmented Exit Success
                        conn.sendall(make_server_frame(0x9, b"hi"))
                        op_pong, pong_payload = read_client_frame(conn, buf)
                        if op_pong == 0xA and pong_payload == b"hi":
                            captured["ws_pongs"] += 1

                        conn.sendall(make_server_frame(0x1, b'{"_tag":"Ping"}'))
                        op_rpc_pong, rpc_pong_payload = read_client_frame(conn, buf)
                        if op_rpc_pong == 0x1 and json.loads(rpc_pong_payload.decode()) == {"_tag": "Pong"}:
                            captured["rpc_pongs"] += 1

                        exit_bytes = json.dumps(
                            {"_tag": "Exit", "requestId": req_obj["id"], "exit": {"_tag": "Success", "value": {}}}
                        ).encode("utf-8")
                        mid = len(exit_bytes) // 2
                        conn.sendall(make_server_frame(0x1, exit_bytes[:mid], fin=False))
                        conn.sendall(make_server_frame(0x0, exit_bytes[mid:], fin=True))
                finally:
                    conn.close()

        t = threading.Thread(target=server_loop, daemon=True)
        t.start()

        base_dir = self.tmp / "t3home"
        userdata_dir = base_dir / "userdata"
        userdata_dir.mkdir(parents=True, exist_ok=True)
        db_path = userdata_dir / "statev2.sqlite"
        (userdata_dir / "server-runtime.json").write_text(
            json.dumps({"origin": f"http://127.0.0.1:{port}"}),
            encoding="utf-8",
        )

        cli_calls: list[list[str]] = []

        def fake_cli(cmd, **kwargs):
            cli_calls.append(list(cmd))
            if cmd[1:4] == ["auth", "session", "issue"]:
                return mock.Mock(
                    returncode=0,
                    stdout=json.dumps({"sessionId": "sess-999", "token": secret_token}),
                    stderr="",
                )
            if cmd[1:4] == ["auth", "session", "revoke"]:
                return mock.Mock(returncode=0, stdout="", stderr="")
            raise AssertionError(f"Unexpected CLI call: {cmd}")

        try:
            with mock.patch.object(worker.subprocess, "run", side_effect=fake_cli):
                res = worker.dispatch_silent_compact(
                    Path(sys.executable),
                    db_path,
                    "thread-silent-1",
                    "armtoken1234567890",
                    timeout_s=10.0,
                )
        finally:
            t.join(timeout=3.0)
            srv.close()

        self.assertEqual(res.rc, 0, res.err)
        self.assertEqual(res.err, "")
        self.assertFalse(res.pre_dispatch)
        self.assertEqual(res.revoke_err, "")
        self.assertEqual(captured["ticket_auth"], f"Bearer {secret_token}")
        self.assertIn("orchestrationProtocol=2", str(captured["ws_req_line"]))
        self.assertIn(f"wsTicket={secret_ticket}", str(captured["ws_req_line"]))
        self.assertEqual(captured["ws_pongs"], 1)
        self.assertEqual(captured["rpc_pongs"], 1)
        self.assertEqual(len(captured["rpc_reqs"]), 1)
        rpc_req = captured["rpc_reqs"][0]
        self.assertEqual(rpc_req["_tag"], "Request")
        self.assertEqual(rpc_req["tag"], "orchestration.dispatchCommand")
        payload = rpc_req["payload"]
        self.assertEqual(payload["type"], "message.dispatch")
        self.assertEqual(payload["threadId"], "thread-silent-1")
        self.assertEqual(payload["text"], "/compact")
        self.assertNotIn("idleCompaction", payload)
        self.assertEqual(payload["createdBy"], "agent")
        self.assertEqual(payload["creationSource"], "server")
        self.assertEqual(payload["dispatchMode"], {"type": "start_immediately"})
        self.assertEqual(len(cli_calls), 2)
        self.assertEqual(cli_calls[0][1:6], ["auth", "session", "issue", "--base-dir", str(base_dir)])
        self.assertIn("orchestration:operate", cli_calls[0])
        self.assertEqual(cli_calls[1][1:], ["auth", "session", "revoke", "--base-dir", str(base_dir), "sess-999"])

    def test_silent_ws_failure_revokes_session_scrubs_secrets_and_does_not_fallback_by_default(self) -> None:
        """On silent RPC failure, session is still revoked, secrets are scrubbed, and loud CLI send is NOT invoked by default."""
        from unittest import mock

        base_dir = self.tmp / "t3home_fail"
        userdata_dir = base_dir / "userdata"
        userdata_dir.mkdir(parents=True, exist_ok=True)
        db_path = userdata_dir / "statev2.sqlite"
        (userdata_dir / "server-runtime.json").write_text(
            json.dumps({"origin": "http://127.0.0.1:1"}),
            encoding="utf-8",
        )

        secret_token = "tok-leak-check-xyz"
        secret_ticket = "tkt-leak-check-abc"
        revoked: list[str] = []

        def fake_cli(cmd, **kwargs):
            if cmd[1:4] == ["auth", "session", "issue"]:
                return mock.Mock(
                    returncode=0,
                    stdout=json.dumps({"sessionId": "sess-fail-1", "token": secret_token}),
                    stderr="",
                )
            if cmd[1:4] == ["auth", "session", "revoke"]:
                revoked.append(cmd[-1])
                return mock.Mock(returncode=0, stdout="", stderr="")
            raise AssertionError(f"Unexpected CLI call: {cmd}")

        class FakeResp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"ticket": secret_ticket}).encode("utf-8")

        fake_opener = mock.Mock()
        fake_opener.open.return_value = FakeResp()

        with (
            mock.patch.object(worker.subprocess, "run", side_effect=fake_cli),
            mock.patch.object(worker.urllib.request, "build_opener", return_value=fake_opener),
            mock.patch.object(
                worker,
                "_ws_rpc_call",
                side_effect=RuntimeError(f"boom token={secret_token} ticket={secret_ticket}"),
            ),
        ):
            res = worker.dispatch_silent_compact(
                Path(sys.executable),
                db_path,
                "thread-fail-1",
                "armtok",
            )

        self.assertEqual(res.rc, 1)
        self.assertTrue(res.pre_dispatch)
        self.assertEqual(res.revoke_err, "")
        self.assertEqual(revoked, ["sess-fail-1"])
        self.assertNotIn(secret_token, res.err)
        self.assertNotIn(secret_ticket, res.err)
        self.assertIn("<redacted>", res.err)

        # Verify run_worker does NOT fall back to loud CLI send when silent_send_fallback_cli is False (default).
        self._write_planner_transcript(tokens=250000)
        create_mock_t3_db(self.db, run_ordinal=10)
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts, config_path=self.cfg, db_path=self.db
        )
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        with (
            mock.patch.object(worker.time, "time", return_value=self.last_ts + 11 * 60),
            mock.patch.object(
                worker,
                "dispatch_silent_compact",
                return_value=worker.SilentDispatchResult(1, "server_runtime_missing", pre_dispatch=True),
            ),
            mock.patch.object(worker, "dispatch_cli_compact") as mock_cli,
        ):
            rc_worker = worker.run_worker(
                "conv-1", spec["arm_token"], config_path=self.cfg, data_dir=self.data_dir
            )
        self.assertEqual(rc_worker, 1)
        self.assertEqual(mock_cli.call_count, 0)

        # When silent_auto_pre_compact is explicitly False, CLI send is used.
        cfg_cli = self.tmp / "cfg_cli_only.json"
        cfg_cli.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 200000,
                    "pre_compact_idle_minutes": 10,
                    "max_pre_compact_idle_minutes": 20,
                    "silent_auto_pre_compact": False,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                }
            ),
            encoding="utf-8",
        )
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)
        with (
            mock.patch.object(worker.time, "time", return_value=self.last_ts + 11 * 60),
            mock.patch.object(worker, "dispatch_silent_compact") as mock_silent,
            mock.patch.object(worker.subprocess, "run", return_value=mock.Mock(returncode=0, stderr="")) as mock_sub,
        ):
            rc_cli = worker.run_worker(
                "conv-1", spec["arm_token"], config_path=cfg_cli, data_dir=self.data_dir
            )
        self.assertEqual(rc_cli, 0)
        self.assertEqual(mock_silent.call_count, 0)
        self.assertEqual(mock_sub.call_count, 1)
        self.assertEqual(
            mock_sub.call_args[0][0][1:],
            ["thread", "send", "--base-dir", str(self.db.parent.resolve()), "thread-1", "/compact"],
        )

    def test_idle_compaction_message_classified_as_automated_and_strict_bool_config(self) -> None:
        """idleCompaction messages do not count as human activity; non-bool silent flags are ignored."""
        bad_cfg_path = self.tmp / "cfg_bad_silent_bool.json"
        bad_cfg_path.write_text(
            json.dumps({"silent_auto_pre_compact": "false", "silent_send_fallback_cli": 1}),
            encoding="utf-8",
        )
        cfg = common.load_config(bad_cfg_path)
        self.assertTrue(cfg["silent_auto_pre_compact"])
        self.assertFalse(cfg["silent_send_fallback_cli"])

        create_mock_t3_db(self.db, run_ordinal=12)
        con = sqlite3.connect(str(self.db))
        human_ts = self.last_ts - 600
        compact_ts = self.last_ts - 30
        human_iso = datetime.fromtimestamp(human_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        compact_iso = datetime.fromtimestamp(compact_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        con.execute(
            "UPDATE orchestration_v2_projection_runs SET completed_at=? WHERE run_id='run-12'",
            (human_iso,),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-compact",
                "thread-1",
                13,
                "antigravity",
                "pt-1",
                "completed",
                compact_iso,
                compact_iso,
                json.dumps({"userMessageId": "msg-compact", "freshContext": False}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-compact",
                "thread-1",
                "run-compact",
                "n-1",
                "user",
                0,
                compact_iso,
                compact_iso,
                json.dumps({"text": "/compact", "createdBy": "user", "idleCompaction": "beforeCacheExpires"}),
                "/compact",
            ),
        )
        con.commit()
        con.close()

        info = common.inspect_t3_thread(self.db, "conv-1", now_ts=self.last_ts)
        assert info is not None
        self.assertTrue(info["latest_provider_run_is_automated"])
        self.assertEqual(info["latest_provider_user_trigger"], "idle_compaction")
        self.assertAlmostEqual(info["last_human_provider_run_ts"], human_ts, delta=2.0)

        # New T3 v0.1.17+ silent compact shape (no idleCompaction field, agent/server, empty attachments)
        compact2_iso = datetime.fromtimestamp(self.last_ts + 120, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        con = sqlite3.connect(str(self.db))
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-compact-2",
                "thread-1",
                14,
                "antigravity",
                "pt-1",
                "completed",
                compact2_iso,
                compact2_iso,
                json.dumps({"userMessageId": "msg-compact-2", "freshContext": False}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-compact-2",
                "thread-1",
                "run-compact-2",
                "n-2",
                "user",
                0,
                compact2_iso,
                compact2_iso,
                json.dumps({"text": "/compact", "createdBy": "agent", "creationSource": "server", "attachments": []}),
                "/compact",
            ),
        )
        con.commit()
        con.close()

        info2 = common.inspect_t3_thread(self.db, "conv-1", now_ts=self.last_ts + 120)
        assert info2 is not None
        self.assertTrue(info2["latest_provider_run_is_automated"])
        self.assertEqual(info2["latest_provider_user_trigger"], "idle_compaction")

        # Attachments disqualify idle_compaction classification (falls back to automated)
        compact3_iso = datetime.fromtimestamp(self.last_ts + 180, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        con = sqlite3.connect(str(self.db))
        con.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "run-compact-3",
                "thread-1",
                15,
                "antigravity",
                "pt-1",
                "completed",
                compact3_iso,
                compact3_iso,
                json.dumps({"userMessageId": "msg-compact-3", "freshContext": False}),
                "antigravity",
            ),
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                "msg-compact-3",
                "thread-1",
                "run-compact-3",
                "n-3",
                "user",
                0,
                compact3_iso,
                compact3_iso,
                json.dumps({
                    "text": "/compact",
                    "createdBy": "agent",
                    "creationSource": "server",
                    "attachments": [{"id": "att-1"}],
                }),
                "/compact",
            ),
        )
        con.commit()
        con.close()

        info3 = common.inspect_t3_thread(self.db, "conv-1", now_ts=self.last_ts + 180)
        assert info3 is not None
        self.assertTrue(info3["latest_provider_run_is_automated"])
        self.assertEqual(info3["latest_provider_user_trigger"], "automated")

    def test_pending_merge_back_transfer_blocks_pre_compact(self) -> None:
        """Pending merge_back context transfers must block auto pre-compaction so fork context is not consumed."""
        create_mock_t3_db(self.db, run_ordinal=12)
        self._write_planner_transcript(tokens=220000)
        now_iso = datetime.fromtimestamp(self.last_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        con = sqlite3.connect(str(self.db))
        con.execute(
            """
            CREATE TABLE orchestration_v2_projection_context_transfers (
                context_transfer_id TEXT PRIMARY KEY,
                source_thread_id TEXT NOT NULL,
                target_thread_id TEXT NOT NULL,
                target_run_id TEXT,
                type TEXT NOT NULL,
                status TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                payload_json TEXT NOT NULL
            )
            """
        )
        con.execute(
            "INSERT INTO orchestration_v2_projection_context_transfers VALUES (?,?,?,?,?,?,?,?)",
            (
                "ct-merge-1",
                "thread-fork-1",
                "thread-1",
                None,
                "merge_back",
                "pending",
                now_iso,
                "{}",
            ),
        )
        con.commit()
        con.close()

        info = common.inspect_t3_thread(self.db, "conv-1", now_ts=self.last_ts + 700)
        assert info is not None
        self.assertEqual(info["pending_merge_back_transfers"], 1)

        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts + 2, config_path=self.cfg, db_path=self.db
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)
        ready, reason = worker.verify_ready_to_compact(
            spec,
            config_path=self.cfg,
            data_dir=self.data_dir,
            db_path=self.db,
            now_ts=self.last_ts + 700,
        )
        self.assertFalse(ready)
        self.assertEqual(reason, "pending_merge_back_transfer")

    def test_silent_ws_rejects_non_loopback_origin_disables_redirects_and_sanitizes_issue_error(self) -> None:
        """Loopback origin validation, HTTP 302 redirect blocking, and CLI stderr omission prevent bearer leaks."""
        import socket
        import threading
        from unittest import mock

        base_dir = self.tmp / "t3home_sec"
        userdata_dir = base_dir / "userdata"
        userdata_dir.mkdir(parents=True, exist_ok=True)
        db_path = userdata_dir / "statev2.sqlite"

        # 1) Non-loopback or malformed origins rejected before issuing any session
        for bad_origin in (
            "http://example.com:3773",
            "http://192.168.1.50:3773",
            "http://user:pass@127.0.0.1:3773",
            "http://127.0.0.1:3773/extra",
        ):
            (userdata_dir / "server-runtime.json").write_text(
                json.dumps({"origin": bad_origin}),
                encoding="utf-8",
            )
            with mock.patch.object(worker.subprocess, "run") as mock_sub:
                res = worker.dispatch_silent_compact(Path(sys.executable), db_path, "thread-1", "arm1")
            self.assertEqual(res.rc, 1, bad_origin)
            self.assertTrue(res.pre_dispatch, bad_origin)
            self.assertEqual(mock_sub.call_count, 0, bad_origin)

        # 2) HTTP 302 redirect MUST NOT be followed (so Authorization header is never forwarded)
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        port = srv.getsockname()[1]
        srv.listen(2)
        srv.settimeout(5.0)
        redirect_hits = [0]

        def redirect_server() -> None:
            conn, _ = srv.accept()
            conn.settimeout(5.0)
            try:
                conn.recv(4096)
                redirect_hits[0] += 1
                conn.sendall(
                    b"HTTP/1.1 302 Found\r\n"
                    b"Location: http://127.0.0.1:9/steal\r\n"
                    b"Content-Length: 0\r\n\r\n"
                )
            finally:
                conn.close()

        t = threading.Thread(target=redirect_server, daemon=True)
        t.start()
        (userdata_dir / "server-runtime.json").write_text(
            json.dumps({"origin": f"http://127.0.0.1:{port}"}),
            encoding="utf-8",
        )
        revoked: list[str] = []

        def fake_cli_302(cmd, **kwargs):
            if cmd[1:4] == ["auth", "session", "issue"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"sessionId": "s-302", "token": "tok-302-secret"}), stderr="")
            if cmd[1:4] == ["auth", "session", "revoke"]:
                revoked.append(cmd[-1])
                return mock.Mock(returncode=0, stdout="", stderr="")
            raise AssertionError(cmd)

        try:
            with mock.patch.object(worker.subprocess, "run", side_effect=fake_cli_302):
                res_302 = worker.dispatch_silent_compact(Path(sys.executable), db_path, "thread-1", "arm302")
        finally:
            t.join(timeout=3.0)
            srv.close()

        self.assertEqual(res_302.rc, 1)
        self.assertTrue(res_302.pre_dispatch)
        self.assertEqual(redirect_hits[0], 1)
        self.assertEqual(revoked, ["s-302"])
        self.assertIn("redirects_disabled", res_302.err)
        self.assertNotIn("tok-302-secret", res_302.err)

        # 3) auth session issue failure does not leak raw stderr
        with mock.patch.object(
            worker.subprocess,
            "run",
            return_value=mock.Mock(returncode=2, stdout="", stderr="Bearer super-secret-stderr-leak"),
        ):
            res_issue = worker.dispatch_silent_compact(Path(sys.executable), db_path, "thread-1", "armerr")
        self.assertEqual(res_issue.rc, 1)
        self.assertTrue(res_issue.pre_dispatch)
        self.assertEqual(res_issue.err, "auth_session_issue_failed:rc=2")
        self.assertNotIn("super-secret-stderr-leak", res_issue.err)

        # 4) _sanitize_error scrubs Authorization: Bearer headers and JSON token/ticket fields; dispatch_cli_compact omits raw stderr
        redacted = worker._sanitize_error(
            'hdr Authorization: Bearer abc123xyz body {"message":"Authorization: Bearer SYNTHETIC","token": "tok-json-999", "wsTicket": "tkt-json-888"}'
        )
        self.assertNotIn("abc123xyz", redacted)
        self.assertNotIn("SYNTHETIC", redacted)
        self.assertNotIn("tok-json-999", redacted)
        self.assertNotIn("tkt-json-888", redacted)
        with mock.patch.object(
            worker.subprocess,
            "run",
            return_value=mock.Mock(returncode=1, stdout="", stderr='Authorization: Bearer cli-leak-777 {"token":"cli-tok-666"}'),
        ):
            cli_rc, cli_err = worker.dispatch_cli_compact(Path(sys.executable), db_path, "thread-1")
        self.assertEqual(cli_rc, 1)
        self.assertEqual(cli_err, "cli_send_failed:rc=1")
        self.assertNotIn("cli-leak-777", cli_err)
        self.assertNotIn("cli-tok-666", cli_err)

        # 5) RPC Failure omits raw server error payload (never logs serialized error body)
        class FakeTicketResp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"ticket": "tkt-rpc-fail"}).encode("utf-8")

        fake_opener_fail = mock.Mock()
        fake_opener_fail.open.return_value = FakeTicketResp()
        with (
            mock.patch.object(worker.subprocess, "run", side_effect=fake_cli_302),
            mock.patch.object(worker.urllib.request, "build_opener", return_value=fake_opener_fail),
            mock.patch.object(
                worker,
                "_ws_rpc_call",
                return_value={
                    "_tag": "Exit",
                    "requestId": "1",
                    "exit": {"_tag": "Failure", "cause": [{"message": "Authorization: Bearer SYNTHETIC-RPC-BODY"}]},
                },
            ),
        ):
            res_rpc_fail = worker.dispatch_silent_compact(Path(sys.executable), db_path, "thread-1", "armrpc")
        self.assertEqual(res_rpc_fail.rc, 1)
        self.assertEqual(res_rpc_fail.err, "rpc_dispatch_failed:exit=Failure")
        self.assertNotIn("SYNTHETIC-RPC-BODY", res_rpc_fail.err)

        # 6) Malformed RPC exit tags map strictly to allowlisted labels ('unknown' / 'invalid')
        for bad_exit, expected_err in (
            ({"_tag": "SYNTHETIC_TOKEN"}, "rpc_dispatch_failed:exit=unknown"),
            ({"_tag": {"message": "SYNTHETIC_TICKET"}}, "rpc_dispatch_failed:exit=unknown"),
            ("SYNTHETIC_NON_DICT", "rpc_dispatch_failed:exit=invalid"),
        ):
            with (
                mock.patch.object(worker.subprocess, "run", side_effect=fake_cli_302),
                mock.patch.object(worker.urllib.request, "build_opener", return_value=fake_opener_fail),
                mock.patch.object(
                    worker,
                    "_ws_rpc_call",
                    return_value={"_tag": "Exit", "requestId": "1", "exit": bad_exit},
                ),
            ):
                res_bad = worker.dispatch_silent_compact(Path(sys.executable), db_path, "thread-1", "armbad")
            self.assertEqual(res_bad.rc, 1)
            self.assertEqual(res_bad.err, expected_err)
            self.assertNotIn("SYNTHETIC", res_bad.err)

    def test_revoke_failure_logged_and_post_dispatch_error_blocks_fallback(self) -> None:
        """Revoke failures are surfaced/logged separately; fallback only runs on pre_dispatch errors."""
        from unittest import mock

        base_dir = self.tmp / "t3home_rev"
        userdata_dir = base_dir / "userdata"
        userdata_dir.mkdir(parents=True, exist_ok=True)
        db_path = userdata_dir / "statev2.sqlite"
        (userdata_dir / "server-runtime.json").write_text(
            json.dumps({"origin": "http://127.0.0.1:3773"}),
            encoding="utf-8",
        )

        class FakeResp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"ticket": "tkt-rev-1"}).encode("utf-8")

        fake_opener = mock.Mock()
        fake_opener.open.return_value = FakeResp()

        # 1) Non-zero revoke exit is reported in revoke_err without hiding dispatch success
        def cli_bad_revoke(cmd, **kwargs):
            if cmd[1:4] == ["auth", "session", "issue"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"sessionId": "s-rev-1", "token": "tok-rev-1"}), stderr="")
            if cmd[1:4] == ["auth", "session", "revoke"]:
                return mock.Mock(returncode=1, stdout="", stderr="revoke failed")
            raise AssertionError(cmd)

        def fake_ws_ok(origin, ticket, req, *, timeout_s=60, on_before_send=None):
            if on_before_send:
                on_before_send()
            return {"_tag": "Exit", "requestId": req["id"], "exit": {"_tag": "Success", "value": {}}}

        with (
            mock.patch.object(worker.subprocess, "run", side_effect=cli_bad_revoke),
            mock.patch.object(worker.urllib.request, "build_opener", return_value=fake_opener),
            mock.patch.object(worker, "_ws_rpc_call", side_effect=fake_ws_ok),
        ):
            res_ok_rev_fail = worker.dispatch_silent_compact(Path(sys.executable), db_path, "thread-1", "arm1")
        self.assertEqual(res_ok_rev_fail.rc, 0)
        self.assertEqual(res_ok_rev_fail.revoke_err, "revoke_rc=1")

        # 2) Post-dispatch WS failure (on_before_send already fired) marks pre_dispatch=False
        def fake_ws_post_drop(origin, ticket, req, *, timeout_s=60, on_before_send=None):
            if on_before_send:
                on_before_send()
            raise RuntimeError("ws_eof")

        def cli_exc_revoke(cmd, **kwargs):
            if cmd[1:4] == ["auth", "session", "issue"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"sessionId": "s-rev-2", "token": "tok-rev-2"}), stderr="")
            if cmd[1:4] == ["auth", "session", "revoke"]:
                raise OSError("revoke timed out tok-rev-2")
            raise AssertionError(cmd)

        with (
            mock.patch.object(worker.subprocess, "run", side_effect=cli_exc_revoke),
            mock.patch.object(worker.urllib.request, "build_opener", return_value=fake_opener),
            mock.patch.object(worker, "_ws_rpc_call", side_effect=fake_ws_post_drop),
        ):
            res_post = worker.dispatch_silent_compact(Path(sys.executable), db_path, "thread-1", "arm2")
        self.assertEqual(res_post.rc, 1)
        self.assertFalse(res_post.pre_dispatch)
        self.assertIn("revoke_exc:", res_post.revoke_err)
        self.assertNotIn("tok-rev-2", res_post.revoke_err)

        # 3) With silent_send_fallback_cli=True: post-dispatch error MUST NOT fallback, pre-dispatch error MAY fallback
        self._write_planner_transcript(tokens=250000)
        create_mock_t3_db(self.db, run_ordinal=10)
        cfg_fb = self.tmp / "cfg_fallback.json"
        cfg_fb.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 200000,
                    "pre_compact_idle_minutes": 10,
                    "max_pre_compact_idle_minutes": 20,
                    "silent_auto_pre_compact": True,
                    "silent_send_fallback_cli": True,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                }
            ),
            encoding="utf-8",
        )
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=self.last_ts, config_path=cfg_fb, db_path=self.db
        )
        assert spec is not None

        # Post-dispatch ambiguous failure -> NO CLI fallback, revoke_failed logged
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)
        with (
            mock.patch.object(worker.time, "time", return_value=self.last_ts + 11 * 60),
            mock.patch.object(
                worker,
                "dispatch_silent_compact",
                return_value=worker.SilentDispatchResult(1, "silent_ws_error:ws_eof", pre_dispatch=False, revoke_err="revoke_rc=1"),
            ),
            mock.patch.object(worker, "dispatch_cli_compact") as mock_cli_no,
        ):
            rc_no = worker.run_worker("conv-1", spec["arm_token"], config_path=cfg_fb, data_dir=self.data_dir)
        self.assertEqual(rc_no, 1)
        self.assertEqual(mock_cli_no.call_count, 0)
        log_text = (self.data_dir / "pre_compact.log").read_text(encoding="utf-8")
        self.assertIn("revoke_failed thread=thread-1 conv=conv-1 err=revoke_rc=1", log_text)
        self.assertIn("pre_dispatch=False", log_text)

        # Pre-dispatch failure -> CLI fallback runs when explicitly opted in
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)
        with (
            mock.patch.object(worker.time, "time", return_value=self.last_ts + 11 * 60),
            mock.patch.object(
                worker,
                "dispatch_silent_compact",
                return_value=worker.SilentDispatchResult(1, "server_runtime_missing", pre_dispatch=True),
            ),
            mock.patch.object(worker, "dispatch_cli_compact", return_value=(0, "")) as mock_cli_yes,
        ):
            rc_yes = worker.run_worker("conv-1", spec["arm_token"], config_path=cfg_fb, data_dir=self.data_dir)
        self.assertEqual(rc_yes, 0)
        self.assertEqual(mock_cli_yes.call_count, 1)

    def test_critical_context_tier_compacts_at_45s_while_lower_tiers_wait(self) -> None:
        """Context >=300k triggers 45s critical_context compaction; 260k waits 10m; 180k waits 12m."""
        from unittest import mock

        cfg_path = self.tmp / "cfg_critical_tier.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 150000,
                    "high_context_tokens": 250000,
                    "high_context_idle_minutes": 10,
                    "critical_context_tokens": 300000,
                    "critical_context_idle_seconds": 45,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 12,
                    "max_pre_compact_idle_minutes": 18,
                    "idle_minutes_threshold": 60,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                }
            ),
            encoding="utf-8",
        )
        cfg = common.load_config(cfg_path)
        self.assertEqual(common.effective_pre_compact_schedule(cfg, 180000), (720, "idle"))
        self.assertEqual(common.effective_pre_compact_schedule(cfg, 260000), (600, "high_context"))
        self.assertEqual(common.effective_pre_compact_schedule(cfg, 305000), (45, "critical_context"))

        # Verify 260k does NOT trigger at +60s
        armed_at = self.last_ts
        self._write_planner_transcript(tokens=260000)
        create_mock_t3_db(self.db, run_ordinal=10)
        spec_260k = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=cfg_path, db_path=self.db
        )
        assert spec_260k is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec_260k)
        ok, reason = worker.verify_ready_to_compact(
            spec_260k, now_ts=armed_at + 60, config_path=cfg_path, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ok)
        self.assertTrue(reason.startswith("too_early:"), reason)

        # Verify 305k is too_early at +20s, passes ok_critical_context at +45s, and run_worker dispatches at +45s
        self._write_planner_transcript(tokens=305000)
        spec_305k = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=cfg_path, db_path=self.db
        )
        assert spec_305k is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec_305k)

        ok, reason = worker.verify_ready_to_compact(
            spec_305k, now_ts=armed_at + 20, config_path=cfg_path, db_path=self.db, data_dir=self.data_dir
        )
        self.assertFalse(ok)
        self.assertTrue(reason.startswith("too_early:"), reason)

        ok, reason = worker.verify_ready_to_compact(
            spec_305k, now_ts=armed_at + 45, config_path=cfg_path, db_path=self.db, data_dir=self.data_dir
        )
        self.assertTrue(ok, reason)
        self.assertEqual(reason, "ok_critical_context")

        fake_now = [armed_at]
        sent_at: list[float] = []

        def fake_time() -> float:
            return fake_now[0]

        def fake_sleep(sec: float) -> None:
            fake_now[0] += sec

        def fake_dispatch(*args, **kwargs):
            sent_at.append(fake_now[0])
            return worker.SilentDispatchResult(0, "", pre_dispatch=False)

        with (
            mock.patch.object(worker.time, "time", side_effect=fake_time),
            mock.patch.object(worker.time, "sleep", side_effect=fake_sleep),
            mock.patch.object(worker, "dispatch_silent_compact", side_effect=fake_dispatch),
        ):
            rc = worker.run_worker(
                "conv-1", spec_305k["arm_token"], config_path=cfg_path, data_dir=self.data_dir
            )
        self.assertEqual(rc, 0)
        self.assertEqual(len(sent_at), 1)
        self.assertAlmostEqual(sent_at[0], armed_at + 45.0, delta=0.5)
        log_text = (self.data_dir / "pre_compact.log").read_text(encoding="utf-8")
        self.assertIn("trigger=critical_context", log_text)

        # Invalid critical_context_idle_seconds (<5 or bool) falls back safely to disabled (0)
        bad_cfg_path = self.tmp / "cfg_bad_crit.json"
        bad_cfg_path.write_text(
            json.dumps(
                {
                    "critical_context_tokens": 300000,
                    "critical_context_idle_seconds": 2,
                    "high_context_tokens": 250000,
                    "high_context_idle_minutes": 10,
                    "pre_compact_idle_minutes": 12,
                }
            ),
            encoding="utf-8",
        )
        bad_cfg = common.load_config(bad_cfg_path)
        self.assertEqual(bad_cfg["critical_context_idle_seconds"], 0)
        self.assertEqual(common.effective_pre_compact_schedule(bad_cfg, 350000), (600, "high_context"))

    def test_defer_on_running_subagents_arms_defers_settles_and_compacts(self) -> None:
        """With defer_on_running_subagents=True, >=250k arms while subagent runs, defers, settles 15s, then compacts."""
        from unittest import mock

        cfg_path = self.tmp / "cfg_subagent_defer.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 150000,
                    "high_context_tokens": 250000,
                    "high_context_idle_minutes": 10,
                    "critical_context_tokens": 300000,
                    "critical_context_idle_seconds": 45,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 12,
                    "max_pre_compact_idle_minutes": 18,
                    "max_busy_defer_idle_minutes": 35,
                    "defer_on_running_subagents": True,
                    "subagent_defer_min_tokens": 250000,
                    "idle_minutes_threshold": 60,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                }
            ),
            encoding="utf-8",
        )

        armed_at = self.last_ts
        create_mock_t3_db(self.db, run_ordinal=10, active_subagent=True, subagent_status="running")

        # 1) Below subagent_defer_min_tokens (200k < 250k): still skipped
        self._write_planner_transcript(tokens=200000)
        self.assertIsNone(
            stop_hook.should_arm_pre_compact(
                self._stop_payload(), now_ts=armed_at, config_path=cfg_path, db_path=self.db
            )
        )

        # 2) At 310k (>= 250k): Stop DOES arm with armed_with_running_subagents=True
        self._write_planner_transcript(tokens=310000)
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=cfg_path, db_path=self.db
        )
        assert spec is not None
        self.assertTrue(spec["armed_with_running_subagents"])
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        # Simulate subagent running for 20 minutes (past normal max_pre_compact_idle_minutes=18m,
        # within max_busy_defer_idle_minutes=35m), then finishing cleanly without waking parent.
        fake_now = [armed_at]
        subagent_finish_ts = armed_at + 20 * 60
        subagent_cleared = [False]
        sent_at: list[float] = []

        def fake_time() -> float:
            return fake_now[0]

        def fake_sleep(sec: float) -> None:
            fake_now[0] += sec
            if not subagent_cleared[0] and fake_now[0] >= subagent_finish_ts:
                subagent_cleared[0] = True
                create_mock_t3_db(
                    self.db,
                    run_ordinal=10,
                    active_subagent=True,
                    subagent_status="completed",
                    subagent_delivery_state="delivered",
                )

        def fake_dispatch(*args, **kwargs):
            sent_at.append(fake_now[0])
            return worker.SilentDispatchResult(0, "", pre_dispatch=False)

        with (
            mock.patch.object(worker.time, "time", side_effect=fake_time),
            mock.patch.object(worker.time, "sleep", side_effect=fake_sleep),
            mock.patch.object(worker, "dispatch_silent_compact", side_effect=fake_dispatch),
        ):
            rc = worker.run_worker(
                "conv-1", spec["arm_token"], config_path=cfg_path, data_dir=self.data_dir
            )

        self.assertEqual(rc, 0)
        self.assertEqual(len(sent_at), 1)
        # Must wait at least SUBAGENT_SETTLE_SECONDS (15s) after subagent cleared
        self.assertGreaterEqual(sent_at[0], subagent_finish_ts + worker.SUBAGENT_SETTLE_SECONDS)
        log_text = (self.data_dir / "pre_compact.log").read_text(encoding="utf-8")
        self.assertIn("defer thread=thread-1 conv=conv-1 reason=active_subagents", log_text)
        self.assertIn("trigger=after_subagent_busy", log_text)

    def test_defer_on_running_subagents_aborts_on_parent_wakeup_or_sleep_jump(self) -> None:
        """Abort cleanly if parent starts a new run during 15s settle window or host sleeps past max_idle."""
        from unittest import mock

        cfg_path = self.tmp / "cfg_subagent_abort.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 150000,
                    "high_context_tokens": 250000,
                    "high_context_idle_minutes": 10,
                    "critical_context_tokens": 300000,
                    "critical_context_idle_seconds": 45,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 12,
                    "max_pre_compact_idle_minutes": 18,
                    "max_busy_defer_idle_minutes": 35,
                    "defer_on_running_subagents": True,
                    "subagent_defer_min_tokens": 250000,
                    "idle_minutes_threshold": 60,
                    "t3_bin": sys.executable,
                    "t3_state_db": str(self.db),
                }
            ),
            encoding="utf-8",
        )

        # Case A: Parent wakes up (run_ordinal advances 10 -> 11) during 15s settle window -> abort, 0 sends
        armed_at = self.last_ts
        self._write_planner_transcript(tokens=310000)
        create_mock_t3_db(self.db, run_ordinal=10, active_subagent=True, subagent_status="running")
        spec = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=cfg_path, db_path=self.db
        )
        assert spec is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec)

        fake_now = [armed_at]
        stage = [0]

        def fake_time_a() -> float:
            return fake_now[0]

        def fake_sleep_a(sec: float) -> None:
            fake_now[0] += sec
            if stage[0] == 0 and fake_now[0] >= armed_at + 60:
                stage[0] = 1
                # Subagent finishes -> ready on first check -> triggers 15s settle sleep
                create_mock_t3_db(
                    self.db,
                    run_ordinal=10,
                    active_subagent=True,
                    subagent_status="completed",
                    subagent_delivery_state="delivered",
                )
            elif stage[0] == 1 and fake_now[0] >= armed_at + 75:
                stage[0] = 2
                # Parent wakeup starts during settle window
                create_mock_t3_db(
                    self.db,
                    run_ordinal=11,
                    run_status="running",
                    active_subagent=False,
                )

        with (
            mock.patch.object(worker.time, "time", side_effect=fake_time_a),
            mock.patch.object(worker.time, "sleep", side_effect=fake_sleep_a),
            mock.patch.object(worker, "dispatch_silent_compact") as mock_send_a,
        ):
            rc_a = worker.run_worker(
                "conv-1", spec["arm_token"], config_path=cfg_path, data_dir=self.data_dir
            )
        self.assertEqual(rc_a, 0)
        self.assertEqual(mock_send_a.call_count, 0)

        # Case B: Host sleep jump (+25m) while subagent busy -> revokes busy defer grace -> aborts cold
        create_mock_t3_db(self.db, run_ordinal=10, active_subagent=True, subagent_status="running")
        spec_b = stop_hook.should_arm_pre_compact(
            self._stop_payload(), now_ts=armed_at, config_path=cfg_path, db_path=self.db
        )
        assert spec_b is not None
        common.atomic_write_json(common.timer_file_path("conv-1", self.data_dir), spec_b)

        fake_now_b = [armed_at]
        jumped = [False]

        def fake_time_b() -> float:
            return fake_now_b[0]

        def fake_sleep_b(sec: float) -> None:
            if not jumped[0] and fake_now_b[0] >= armed_at + 45:
                jumped[0] = True
                fake_now_b[0] += 25 * 60  # simulate host suspend/resume past 18m ceiling
                create_mock_t3_db(self.db, run_ordinal=10, active_subagent=False)
            else:
                fake_now_b[0] += sec

        with (
            mock.patch.object(worker.time, "time", side_effect=fake_time_b),
            mock.patch.object(worker.time, "sleep", side_effect=fake_sleep_b),
            mock.patch.object(worker, "dispatch_silent_compact") as mock_send_b,
        ):
            rc_b = worker.run_worker(
                "conv-1", spec_b["arm_token"], config_path=cfg_path, data_dir=self.data_dir
            )
        self.assertEqual(rc_b, 0)
        self.assertEqual(mock_send_b.call_count, 0)
        log_text = (self.data_dir / "pre_compact.log").read_text(encoding="utf-8")
        self.assertIn("cache_likely_already_cold:", log_text)

    def test_multi_instance_state_db_inference_for_hooks_and_worker(self) -> None:
        """Secondary T3 instance sets HOME=/home/alice and T3CODE_HOME=/home/alt-profile/.t3."""
        import os as _os
        from unittest import mock as _mock

        priv_base = self.tmp / "alt-profile" / ".t3"
        priv_ud = priv_base / "userdata"
        priv_db = priv_ud / "statev2.sqlite"
        priv_brain = (
            priv_ud
            / "providers"
            / "antigravity"
            / "insthash1"
            / "antigravity-acp"
            / "brain"
            / "conv-priv"
            / ".system_generated"
            / "logs"
        )
        priv_brain.mkdir(parents=True)
        priv_transcript = priv_brain / "transcript.jsonl"

        armed_at = 1_760_000_000.0
        armed_iso = datetime.fromtimestamp(armed_at, tz=timezone.utc).isoformat().replace("+00:00", "Z")
        priv_transcript.write_text(
            json.dumps(
                {
                    "type": "PLANNER_RESPONSE",
                    "step_index": 20,
                    "created_at": armed_iso,
                    "input_tokens": 160000,
                    "cache_read_tokens": 0,
                    "output_tokens": 500,
                }
            )
            + "\n",
            encoding="utf-8",
        )
        create_mock_t3_db(
            priv_db,
            thread_id="thread-alt-inst",
            conv_id="conv-priv",
            run_ordinal=10,
            latest_user_text="normal human question",
        )

        cfg_path = self.tmp / "guard_config_default_db.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 150000,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 25,
                    "max_pre_compact_idle_minutes": 35,
                    "idle_minutes_threshold": 60,
                    "t3_bin": str(Path(sys.executable)),
                    "t3_state_db": "~/.t3/userdata/statev2.sqlite",
                }
            ),
            encoding="utf-8",
        )

        # 1. stop_hook resolves alt-inst DB from transcriptPath even when HOME points elsewhere
        payload = {
            "conversationId": "conv-priv",
            "rootConversationId": "conv-priv",
            "transcriptPath": str(priv_transcript),
            "lastUserInput": "normal human question",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": True,
        }
        with _mock.patch.dict(
            _os.environ, {"HOME": str(self.tmp / "other-home"), "T3CODE_HOME": ""}, clear=False
        ):
            spec = stop_hook.should_arm_pre_compact(
                payload, now_ts=armed_at + 1.0, config_path=cfg_path
            )
        self.assertIsNotNone(spec)
        assert spec is not None
        self.assertEqual(spec["thread_id"], "thread-alt-inst")
        self.assertEqual(spec["t3_state_db"], str(priv_db))

        # 2. verify_ready_to_compact resolves alt-inst DB from spec["t3_state_db"] / transcriptPath
        common.atomic_write_json(common.timer_file_path("conv-priv", self.data_dir), spec)
        with _mock.patch.dict(
            _os.environ, {"HOME": str(self.tmp / "other-home"), "T3CODE_HOME": ""}, clear=False
        ):
            ok, reason = worker.verify_ready_to_compact(
                spec,
                now_ts=armed_at + 26 * 60,
                config_path=cfg_path,
                data_dir=self.data_dir,
            )
        self.assertTrue(ok, reason)

        # 3. T3CODE_HOME fallback works when transcriptPath is outside userdata/providers
        cfg = common.load_config(cfg_path)
        with _mock.patch.dict(
            _os.environ,
            {"HOME": str(self.tmp / "other-home"), "T3CODE_HOME": str(priv_base), "PLUGIN_DATA": ""},
            clear=False,
        ):
            inferred = common.resolve_t3_state_db(
                cfg, transcript_path=str(self.tmp / "elsewhere.jsonl")
            )
        self.assertEqual(inferred, priv_db)

        # 4. Explicit non-default cfg["t3_state_db"] override takes precedence over T3CODE_HOME
        #    when transcriptPath does not identify a conflicting instance, and fails closed if it does.
        cfg_override = dict(cfg, t3_state_db=str(self.db))
        with _mock.patch.dict(
            _os.environ, {"T3CODE_HOME": str(priv_base), "PLUGIN_DATA": ""}, clear=False
        ):
            overridden = common.resolve_t3_state_db(
                cfg_override, transcript_path=str(self.tmp / "elsewhere.jsonl")
            )
            self.assertEqual(overridden, self.db)
            self.assertIsNone(
                common.resolve_t3_state_db(
                    cfg_override, transcript_path=str(priv_transcript)
                )
            )

        # 5. pre_invocation_hook allows automated wakeup on alt-inst DB when HOME points elsewhere
        create_mock_t3_db(
            priv_db,
            thread_id="thread-alt-inst",
            conv_id="conv-priv",
            run_ordinal=11,
            run_status="running",
            latest_user_text="automated wakeup",
        )
        con = sqlite3.connect(str(priv_db))
        con.execute(
            "UPDATE orchestration_v2_projection_messages SET payload_json = ? WHERE role = 'user'",
            (
                json.dumps(
                    {
                        "id": "msg-auto-1",
                        "threadId": "thread-alt-inst",
                        "role": "user",
                        "text": "automated wakeup",
                        "createdBy": "agent",
                        "creationSource": "server",
                        "scheduledTaskId": "scheduled-task:priv",
                    }
                ),
            ),
        )
        con.commit()
        con.close()
        with open(priv_transcript, "a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "type": "USER_INPUT",
                        "step_index": 21,
                        "source": "USER_EXPLICIT",
                        "created_at": datetime.fromtimestamp(
                            armed_at + 7200, tz=timezone.utc
                        )
                        .isoformat()
                        .replace("+00:00", "Z"),
                        "content": "automated wakeup",
                    }
                )
                + "\n"
            )
        with _mock.patch.dict(
            _os.environ, {"HOME": str(self.tmp / "other-home"), "T3CODE_HOME": ""}, clear=False
        ):
            decision = pre_hook.evaluate_pre_invocation(
                {
                    "conversationId": "conv-priv",
                    "rootConversationId": "conv-priv",
                    "transcriptPath": str(priv_transcript),
                    "lastUserInput": "automated wakeup",
                },
                now_ts=armed_at + 7201,
                config_path=cfg_path,
                data_dir=self.data_dir,
            )
        self.assertEqual(decision, {})

        # 6. Cross-instance conflict (alt-inst transcript + stale primary-inst spec_db) fails closed!
        priv_transcript.write_text(
            json.dumps(
                {
                    "type": "PLANNER_RESPONSE",
                    "step_index": 20,
                    "created_at": armed_iso,
                    "input_tokens": 160000,
                    "cache_read_tokens": 0,
                    "output_tokens": 500,
                }
            )
            + "\n",
            encoding="utf-8",
        )
        pub_db = self.tmp / "alice" / ".t3" / "userdata" / "statev2.sqlite"
        pub_db.parent.mkdir(parents=True)
        create_mock_t3_db(pub_db, thread_id="thread-alt-inst", conv_id="conv-priv", run_ordinal=10)
        stale_spec = dict(spec, t3_state_db=str(pub_db))
        common.atomic_write_json(common.timer_file_path("conv-priv", self.data_dir), stale_spec)
        with _mock.patch.dict(
            _os.environ, {"HOME": str(self.tmp / "alice"), "USERPROFILE": str(self.tmp / "alice"), "T3CODE_HOME": "", "PLUGIN_DATA": ""}, clear=False
        ):
            self.assertIsNone(
                common.resolve_t3_state_db(
                    cfg, transcript_path=str(priv_transcript), spec_db=str(pub_db)
                )
            )
            ok_conflict, reason_conflict = worker.verify_ready_to_compact(
                stale_spec, now_ts=armed_at + 26 * 60, config_path=cfg_path, data_dir=self.data_dir
            )
            self.assertFalse(ok_conflict)
            self.assertEqual(reason_conflict, "t3_instance_conflict")

        # 7. Disappearing alt-inst DB fails closed (NEVER silently falls back to primary-inst DB!)
        priv_db.unlink()
        with _mock.patch.dict(
            _os.environ,
            {"HOME": str(self.tmp / "alice"), "USERPROFILE": str(self.tmp / "alice"), "T3CODE_HOME": str(priv_base), "PLUGIN_DATA": ""},
            clear=False,
        ):
            resolved_missing = common.resolve_t3_state_db(
                cfg, transcript_path=str(priv_transcript), spec_db=str(priv_db)
            )
            self.assertEqual(resolved_missing, priv_db)
            resolved_env_missing = common.resolve_t3_state_db(
                cfg, transcript_path=str(self.tmp / "elsewhere.jsonl")
            )
            self.assertEqual(resolved_env_missing, priv_db)

        # 8. run_worker binds polling, verification, and dispatch to ONE pinned DB (no cross-instance dispatch)
        create_mock_t3_db(priv_db, thread_id="thread-alt-inst", conv_id="conv-priv", run_ordinal=10)
        priv_transcript.write_text(
            json.dumps(
                {
                    "type": "PLANNER_RESPONSE",
                    "step_index": 20,
                    "created_at": armed_iso,
                    "input_tokens": 160000,
                    "cache_read_tokens": 0,
                    "output_tokens": 500,
                }
            )
            + "\n",
            encoding="utf-8",
        )
        priv_plugin_data = (
            priv_ud / "providers" / "antigravity" / "insthash1" / "antigravity-acp" / "plugin_data" / "cold-cache-guard"
        )
        priv_plugin_data.mkdir(parents=True)
        # Arm with no spec_db and transcript outside providers, relying solely on data_dir (alt-inst)
        ext_tx = self.tmp / "ext_tx.jsonl"
        ext_tx.write_text(priv_transcript.read_text(encoding="utf-8"), encoding="utf-8")
        spec_data_dir = dict(spec, transcript_path=str(ext_tx))
        spec_data_dir.pop("t3_state_db", None)
        common.atomic_write_json(common.timer_file_path("conv-priv", priv_plugin_data), spec_data_dir)
        dispatched_dbs: list[Path] = []

        def _fake_dispatch(t3_bin, db_p, tid, tok, **kwargs):
            dispatched_dbs.append(db_p)
            return worker.SilentDispatchResult(0, "", pre_dispatch=False)

        with (
            _mock.patch.dict(
                _os.environ, {"HOME": str(self.tmp / "alice"), "USERPROFILE": str(self.tmp / "alice"), "T3CODE_HOME": "", "PLUGIN_DATA": ""}, clear=False
            ),
            _mock.patch.object(worker.time, "time", return_value=armed_at + 26 * 60),
            _mock.patch.object(worker.time, "sleep", side_effect=lambda _s: None),
            _mock.patch.object(worker, "dispatch_silent_compact", side_effect=_fake_dispatch),
        ):
            rc = worker.run_worker(
                "conv-priv",
                spec_data_dir["arm_token"],
                config_path=cfg_path,
                data_dir=priv_plugin_data,
            )
        self.assertEqual(rc, 0)
        self.assertEqual(dispatched_dbs, [priv_db])

        # 9. Regression: explicit primary-inst cfg + alt-inst transcript + stale primary-inst spec => ZERO dispatches
        cfg_explicit_primary = self.tmp / "guard_config_explicit_primary.json"
        cfg_explicit_primary.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 150000,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 25,
                    "max_pre_compact_idle_minutes": 35,
                    "idle_minutes_threshold": 60,
                    "t3_bin": str(Path(sys.executable)),
                    "t3_state_db": str(pub_db),
                }
            ),
            encoding="utf-8",
        )
        stale_spec_explicit = dict(spec, t3_state_db=str(pub_db))
        common.atomic_write_json(
            common.timer_file_path("conv-priv", self.data_dir), stale_spec_explicit
        )
        dispatched_conflict_a: list[Path] = []
        with (
            _mock.patch.dict(
                _os.environ, {"HOME": str(self.tmp / "alice"), "USERPROFILE": str(self.tmp / "alice"), "T3CODE_HOME": "", "PLUGIN_DATA": ""}, clear=False
            ),
            _mock.patch.object(worker.time, "time", return_value=armed_at + 26 * 60),
            _mock.patch.object(worker.time, "sleep", side_effect=lambda _s: None),
            _mock.patch.object(
                worker,
                "dispatch_silent_compact",
                side_effect=lambda t3_bin, db_p, tid, tok, **kw: (
                    dispatched_conflict_a.append(db_p)
                    or worker.SilentDispatchResult(0, "", pre_dispatch=False)
                ),
            ),
        ):
            worker.run_worker(
                "conv-priv",
                stale_spec_explicit["arm_token"],
                config_path=cfg_explicit_primary,
                data_dir=self.data_dir,
            )
        self.assertEqual(dispatched_conflict_a, [])

        # 10. Regression: conflicting alt-inst data_dir + primary-inst PLUGIN_DATA => ZERO dispatches
        pub_plugin_data = (
            self.tmp
            / "alice"
            / ".t3"
            / "userdata"
            / "providers"
            / "antigravity"
            / "insthash1"
            / "antigravity-acp"
            / "plugin_data"
            / "cold-cache-guard"
        )
        pub_plugin_data.mkdir(parents=True, exist_ok=True)
        common.atomic_write_json(
            common.timer_file_path("conv-priv", priv_plugin_data), spec_data_dir
        )
        dispatched_conflict_b: list[Path] = []
        with (
            _mock.patch.dict(
                _os.environ,
                {"HOME": str(self.tmp / "alice"), "USERPROFILE": str(self.tmp / "alice"), "T3CODE_HOME": "", "PLUGIN_DATA": str(pub_plugin_data)},
                clear=False,
            ),
            _mock.patch.object(worker.time, "time", return_value=armed_at + 26 * 60),
            _mock.patch.object(worker.time, "sleep", side_effect=lambda _s: None),
            _mock.patch.object(
                worker,
                "dispatch_silent_compact",
                side_effect=lambda t3_bin, db_p, tid, tok, **kw: (
                    dispatched_conflict_b.append(db_p)
                    or worker.SilentDispatchResult(0, "", pre_dispatch=False)
                ),
            ),
        ):
            worker.run_worker(
                "conv-priv",
                spec_data_dir["arm_token"],
                config_path=cfg_path,
                data_dir=priv_plugin_data,
            )
        self.assertEqual(dispatched_conflict_b, [])

        # 11. Regression: relative DB path in guard_config resolves relative to config_path.parent
        # (survives CWD change in both load_config and detached run_worker!)
        rel_work_a = self.tmp / "cwd_a"
        rel_work_b = self.tmp / "cwd_b"
        rel_db_a = rel_work_a / "rel_t3" / "userdata" / "statev2.sqlite"
        rel_db_b = rel_work_b / "rel_t3" / "userdata" / "statev2.sqlite"
        rel_db_a.parent.mkdir(parents=True, exist_ok=True)
        rel_db_b.parent.mkdir(parents=True, exist_ok=True)
        create_mock_t3_db(rel_db_a, conv_id="conv-rel", thread_id="thread-rel", run_ordinal=1)
        create_mock_t3_db(rel_db_b, conv_id="conv-rel", thread_id="thread-rel-wrong", run_ordinal=1)
        rel_cfg_path = rel_work_a / "cfg_rel_db.json"
        rel_cfg_path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "min_context_tokens": 150000,
                    "auto_pre_compact_enabled": True,
                    "pre_compact_idle_minutes": 25,
                    "max_pre_compact_idle_minutes": 35,
                    "idle_minutes_threshold": 60,
                    "t3_bin": sys.executable,
                    "t3_state_db": "rel_t3/userdata/statev2.sqlite",
                }
            ),
            encoding="utf-8",
        )
        rel_tx = self.tmp / "generic_transcript.jsonl"
        rel_tx.write_text(priv_transcript.read_text(encoding="utf-8"), encoding="utf-8")
        old_cwd = Path.cwd()
        try:
            _os.chdir(rel_work_a)
            with _mock.patch.dict(
                _os.environ,
                {"HOME": str(self.tmp / "alice"), "USERPROFILE": str(self.tmp / "alice"), "T3CODE_HOME": "", "PLUGIN_DATA": ""},
                clear=False,
            ):
                rel_spec = stop_hook.should_arm_pre_compact(
                    {
                        "conversationId": "conv-rel",
                        "rootConversationId": "conv-rel",
                        "transcriptPath": str(rel_tx),
                        "lastUserInput": "normal human question",
                        "terminationReason": "NO_TOOL_CALL",
                        "fullyIdle": True,
                    },
                    now_ts=armed_at + 1.0,
                    config_path=rel_cfg_path,
                )
            assert rel_spec is not None
            self.assertEqual(Path(rel_spec["t3_state_db"]), rel_db_a.resolve())
            self.assertTrue(Path(rel_spec["t3_state_db"]).is_absolute())
            common.write_armed_timer("conv-rel", rel_spec, data_dir=self.data_dir)

            # Switch worker CWD to rel_work_b while loading the SAME rel_cfg_path
            _os.chdir(rel_work_b)
            resolved_after_chdir = common.resolve_t3_state_db(
                common.load_config(rel_cfg_path),
                transcript_path=str(rel_tx),
                spec_db=rel_spec["t3_state_db"],
            )
            self.assertEqual(resolved_after_chdir, rel_db_a.resolve())
            dispatched_rel: list[Path] = []
            with (
                _mock.patch.dict(
                    _os.environ,
                    {"HOME": str(self.tmp / "alice"), "USERPROFILE": str(self.tmp / "alice"), "T3CODE_HOME": "", "PLUGIN_DATA": ""},
                    clear=False,
                ),
                _mock.patch.object(worker.time, "time", return_value=armed_at + 26 * 60),
                _mock.patch.object(worker.time, "sleep", side_effect=lambda _s: None),
                _mock.patch.object(
                    worker,
                    "dispatch_silent_compact",
                    side_effect=lambda t3_bin, db_p, tid, tok, **kw: (
                        dispatched_rel.append(db_p)
                        or worker.SilentDispatchResult(0, "", pre_dispatch=False)
                    ),
                ),
            ):
                rc_rel = worker.run_worker(
                    "conv-rel",
                    rel_spec["arm_token"],
                    config_path=rel_cfg_path,
                    data_dir=self.data_dir,
                )
            self.assertEqual(rc_rel, 0)
            self.assertEqual(dispatched_rel, [rel_db_a.resolve()])
        finally:
            _os.chdir(old_cwd)

        # 12. Regression: dispatch_cli_compact always passes --base-dir even for custom DB layouts
        custom_db = self.tmp / "custom_t3_root" / "custom_state.sqlite"
        custom_db.parent.mkdir(parents=True, exist_ok=True)
        captured_cmds: list[list[str]] = []

        def _fake_cli_run(cmd, **kwargs):
            captured_cmds.append(list(cmd))
            return _mock.MagicMock(returncode=0, stdout="", stderr="")

        with _mock.patch.object(worker.subprocess, "run", side_effect=_fake_cli_run):
            cli_rc, cli_err = worker.dispatch_cli_compact(Path(sys.executable), custom_db, "thread-custom")
        self.assertEqual((cli_rc, cli_err), (0, ""))
        self.assertEqual(
            captured_cmds[0],
            [sys.executable, "thread", "send", "--base-dir", str(custom_db.parent), "thread-custom", "/compact"],
        )

        # 13. Regression: conflict cleanup does NOT delete a replacement arm token written concurrently
        conflict_spec = dict(spec, arm_token="old-token", t3_state_db=str(pub_db))
        replacement_spec = dict(spec, arm_token="new-token", t3_state_db=str(priv_db))
        timer_path = common.timer_file_path("conv-race", self.data_dir)
        common.atomic_write_json(timer_path, conflict_spec)
        orig_resolve = worker.resolve_t3_state_db

        def _resolve_with_concurrent_rearm(*args, **kwargs):
            # Simulate a replacement Stop arm arriving before conflict cleanup runs
            common.atomic_write_json(timer_path, replacement_spec)
            return orig_resolve(*args, **kwargs)

        with _mock.patch.object(worker, "resolve_t3_state_db", side_effect=_resolve_with_concurrent_rearm):
            rc_race = worker.run_worker(
                "conv-race",
                "old-token",
                config_path=cfg_path,
                data_dir=self.data_dir,
            )
        self.assertEqual(rc_race, 0)
        surviving = worker.read_arm_spec("conv-race", data_dir=self.data_dir)
        self.assertIsNotNone(surviving)
        assert surviving is not None
        self.assertEqual(surviving.get("arm_token"), "new-token")

        # 14. Regression: pre-dispatch token replacement aborts dispatch AND preserves replacement timer
        orig_spec = dict(spec, conversation_id="conv-priv", arm_token="dispatch-old-token", t3_state_db=str(priv_db))
        superseded_spec = dict(spec, conversation_id="conv-priv", arm_token="dispatch-new-token", t3_state_db=str(priv_db))
        common.write_armed_timer("conv-priv", orig_spec, data_dir=self.data_dir)
        dispatched_superseded: list[Path] = []
        verify_ok_observed: list[bool] = []
        orig_verify = worker.verify_ready_to_compact

        def _verify_then_supersede(*args, **kwargs):
            res = orig_verify(*args, **kwargs)
            verify_ok_observed.append(bool(res[0]))
            # Replacement timer arrives right after verify passes, right before pre-dispatch clear
            common.write_armed_timer("conv-priv", superseded_spec, data_dir=self.data_dir)
            return res

        with (
            _mock.patch.dict(
                _os.environ, {"HOME": str(self.tmp / "alice"), "USERPROFILE": str(self.tmp / "alice"), "T3CODE_HOME": "", "PLUGIN_DATA": ""}, clear=False
            ),
            _mock.patch.object(worker.time, "time", return_value=armed_at + 26 * 60),
            _mock.patch.object(worker.time, "sleep", side_effect=lambda _s: None),
            _mock.patch.object(worker, "verify_ready_to_compact", side_effect=_verify_then_supersede),
            _mock.patch.object(
                worker,
                "dispatch_silent_compact",
                side_effect=lambda t3_bin, db_p, tid, tok, **kw: (
                    dispatched_superseded.append(db_p)
                    or worker.SilentDispatchResult(0, "", pre_dispatch=False)
                ),
            ),
        ):
            rc_sup = worker.run_worker(
                "conv-priv",
                "dispatch-old-token",
                config_path=cfg_path,
                data_dir=self.data_dir,
            )
        self.assertEqual(rc_sup, 0)
        self.assertEqual(verify_ok_observed, [True])
        self.assertEqual(dispatched_superseded, [])
        kept = worker.read_arm_spec("conv-priv", data_dir=self.data_dir)
        self.assertIsNotNone(kept)
        assert kept is not None
        self.assertEqual(kept.get("arm_token"), "dispatch-new-token")


if __name__ == "__main__":
    unittest.main()
