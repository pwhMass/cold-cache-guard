#!/usr/bin/env python3
"""Antigravity Stop hook for cold-cache-guard (v2.0.0).

When a T3 Code Antigravity thread finishes a turn cleanly with context size
>= `min_context_tokens` (default 200,000), arms a single-shot detached waiter
(`pre_compact_worker.py`) that will send `/compact` via `t3 thread send` after
`pre_compact_idle_minutes` (default 10m) while the prompt cache is still warm.

Always returns `{}` immediately (never blocks or delays turn completion).
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from common import (
    CHECKPOINT_RESUME_MARKER,
    CONFIG_PATH,
    append_log,
    atomic_write_json,
    can_compact_with_delegates,
    clear_armed_timer,
    clear_intra_turn_pending,
    effective_arm_min_tokens,
    effective_pre_compact_schedule,
    effective_subagent_defer_min_tokens,
    extract_user_text,
    inspect_t3_thread,
    inspect_transcript,
    is_exempt_command,
    load_config,
    load_intra_turn_state,
    plugin_data_dir,
    record_last_idle_step_index,
    resolve_t3_bin,
    resolve_t3_state_db,
    timer_file_path,
    update_intra_turn_state,
    write_armed_timer,
)

WORKER_SCRIPT = Path(__file__).resolve().parent / "pre_compact_worker.py"


def should_arm_pre_compact(
    payload: dict[str, Any],
    *,
    now_ts: float | None = None,
    config_path: Path = CONFIG_PATH,
    db_path: Path | None = None,
    data_dir: Path | None = None,
) -> dict[str, Any] | None:
    """Return arm spec dict if pre-compaction should be scheduled, else None."""
    cfg = load_config(config_path)
    if not cfg["enabled"] or not cfg["auto_pre_compact_enabled"]:
        return None

    termination_reason = str(payload.get("terminationReason") or "")
    if termination_reason not in ("", "NO_TOOL_CALL", "model_stop"):
        return None

    # Do not arm while background tasks/subagents are still running.
    if payload.get("fullyIdle", True) is False:
        return None

    conv_id = str(payload.get("conversationId") or "").strip()
    root_id = str(payload.get("rootConversationId") or "").strip()
    if not conv_id:
        return None
    if cfg["ignore_subagents"] and root_id and conv_id != root_id:
        return None

    raw_user = str(payload.get("lastUserInput") or "")
    user_text = extract_user_text(raw_user)
    if user_text and is_exempt_command(user_text, cfg):
        return None

    transcript_path = str(payload.get("transcriptPath") or "").strip()
    if not transcript_path:
        return None

    t_info = inspect_transcript(transcript_path)
    if t_info is None:
        return None
    if t_info["compacted_after_planner"]:
        return None

    now = time.time() if now_ts is None else now_ts
    intra_state = load_intra_turn_state(conv_id, data_dir=data_dir)
    intra_req_at = float(intra_state.get("requested_at") or 0)
    intra_pending = (
        bool(cfg.get("intra_turn_auto_compact_enabled", False))
        and intra_state.get("status") == "checkpoint_requested"
        and intra_req_at > 0
        and -60 <= (now - intra_req_at) <= 1800
    )
    last_planner_content = str(t_info.get("last_planner_content") or "")
    has_checkpoint_marker = CHECKPOINT_RESUME_MARKER in last_planner_content
    is_intra_turn_checkpoint = intra_pending and has_checkpoint_marker
    if intra_pending and not has_checkpoint_marker:
        # Agent completed the turn cleanly without requesting a pause-resume:
        # clear pending checkpoint state and fall back to normal silent idle compaction.
        clear_intra_turn_pending(conv_id, data_dir=data_dir)
        append_log(
            f"intra_turn_completed_without_checkpoint conv={conv_id} "
            f"tokens={t_info['context_tokens']} fallback=idle_silent_only",
            data_dir=data_dir,
        )
    min_tokens = (
        min(effective_arm_min_tokens(cfg), int(cfg["intra_turn_soft_tokens"]))
        if is_intra_turn_checkpoint
        else effective_arm_min_tokens(cfg)
    )
    if t_info["context_tokens"] < min_tokens:
        return None

    resolved_db = resolve_t3_state_db(
        cfg,
        transcript_path=transcript_path,
        data_dir=data_dir,
        db_path=db_path,
    )
    if resolved_db is None:
        return None
    t3_info = inspect_t3_thread(resolved_db, conv_id, now_ts=now)
    if t3_info is None:
        return None

    # Note 1: Do NOT block arming on `claimed_delivery_subagents` here. When
    # this turn itself is the wakeup turn consuming a completed delegated task,
    # AGY fires the Stop hook ~300-500ms BEFORE T3 transitions that subagent's
    # `completion_delivery_state` from `claimed` -> `delivered`.
    # Note 2: Do NOT block arming on `running_provider_native_subagents` here
    # either. AGY already checks native subagents via `fullyIdle` (checked
    # above); T3 only transitions `origin='provider_native'` subagents from
    # `running` -> `idle` ~300-500ms AFTER the Stop hook returns.
    # The worker rechecks native work and delivery state before dispatch.
    skip_reasons: list[str] = []
    if t3_info.get("is_scheduled_fresh_session"):
        skip_reasons.append("scheduled_fresh_session")
    elif not t3_info.get("is_conversation_provider_thread", t3_info["is_active_provider_thread"]):
        skip_reasons.append("inactive_provider_thread")
    if t3_info["archived"] or t3_info["deleted"] or t3_info["settled"] or t3_info["snoozed"]:
        skip_reasons.append("closed_or_snoozed")
    if t3_info["is_subagent"]:
        skip_reasons.append("subagent_thread")
    if t3_info["pending_runtime_requests"] > 0:
        skip_reasons.append("pending_runtime_requests")
    running_provider_subs = t3_info.get(
        "running_app_owned_provider_subagents",
        t3_info.get("running_app_owned_subagents", t3_info.get("running_subagents", 0)),
    )
    pending_deliv_subs = t3_info.get(
        "pending_delivery_provider_subagents",
        t3_info.get("pending_delivery_subagents", 0),
    )
    can_defer_subagents = (
        bool(cfg.get("defer_on_running_subagents", False))
        and t_info["context_tokens"] >= effective_subagent_defer_min_tokens(cfg)
    )
    armed_with_running_subagents = False
    concurrent = can_compact_with_delegates(cfg, t3_info, t_info["context_tokens"])
    if running_provider_subs > 0 and not concurrent:
        if can_defer_subagents:
            armed_with_running_subagents = True
        else:
            skip_reasons.append("running_subagents")
    if pending_deliv_subs > 0:
        if can_defer_subagents:
            armed_with_running_subagents = True
        else:
            skip_reasons.append("pending_delivery_subagents")
    if skip_reasons:
        if db_path is None:
            append_log(
                f"not_armed thread={t3_info['thread_id']} conv={conv_id} "
                f"tokens={t_info['context_tokens']} reason={','.join(skip_reasons)}"
            )
        return None

    latest_pt_user = t3_info.get("latest_provider_user_text", t3_info["latest_user_text"])
    if latest_pt_user and is_exempt_command(latest_pt_user, cfg):
        return None

    if resolve_t3_bin(cfg) is None:
        return None

    spec: dict[str, Any] = {
        "arm_token": uuid.uuid4().hex,
        "conversation_id": conv_id,
        "thread_id": t3_info["thread_id"],
        "transcript_path": transcript_path,
        "armed_at": now,
        "last_planner_ts": t_info["last_planner_ts"],
        "last_planner_step_index": t_info["last_planner_step_index"],
        "context_tokens": t_info["context_tokens"],
        "expected_run_ordinal": t3_info["latest_run_ordinal"],
        "expected_provider_run_ordinal": t3_info.get(
            "latest_provider_run_ordinal", t3_info["latest_run_ordinal"]
        ),
        "latest_provider_run_is_automated": bool(
            t3_info.get("latest_provider_run_is_automated", False)
        ),
        "last_human_activity_ts": t3_info.get("last_human_provider_run_ts"),
        "next_fresh_scheduled_run_ts": t3_info.get("next_fresh_scheduled_run_ts"),
        "armed_with_running_subagents": armed_with_running_subagents,
        "t3_state_db": str(resolved_db),
    }
    if is_intra_turn_checkpoint and not armed_with_running_subagents:
        if t3_info.get("has_queued_run"):
            clear_intra_turn_pending(conv_id, data_dir=data_dir)
            append_log(
                f"intra_turn_aborted_queued_run thread={t3_info['thread_id']} conv={conv_id} "
                f"tokens={t_info['context_tokens']}",
                data_dir=data_dir,
            )
        else:
            spec["auto_resume"] = True
            spec["override_idle_seconds"] = int(cfg["intra_turn_compact_delay_seconds"])
            spec["trigger_override"] = "intra_turn_checkpoint"
            spec["resume_prompt"] = str(cfg["intra_turn_resume_prompt"])
            if concurrent:
                delegate_ids = ", ".join(t3_info["running_delegate_ids"])
                spec["resume_prompt"] += (
                    f"\n压缩前仍在运行的 T3 委托 ID 为 {delegate_ids}。"
                    "请按 T3 的通知接收回报，先继续可独立完成的工作，不要重复处理结果或重新派发。"
                )
    return spec


def _spawn_detached_worker(
    worker_cmd: list[str],
    *,
    conv_id: str,
    arm_token: str,
    env: dict[str, str],
) -> str:
    """Spawn worker outside T3's `t3code-acp-*.scope` via systemd-run when available.

    T3 runs each `agy acp` process in its own transient systemd scope and tears
    that scope down on idle or when a `fresh_session` scheduled run starts.
    Launching the waiter as an independent transient user service prevents T3
    scope teardown from silently killing the pending pre-compaction timer.
    """
    systemd_run = (
        None if os.environ.get("CCG_DISABLE_SYSTEMD_RUN") == "1" else shutil.which("systemd-run")
    )
    if systemd_run:
        safe_conv = re.sub(r"[^A-Za-z0-9_.-]+", "", conv_id)[:8] or "conv"
        unit_name = f"ccg-precompact-{safe_conv}-{arm_token[:8]}"
        sd_cmd = [
            systemd_run,
            "--user",
            "--no-block",
            "--collect",
            f"--unit={unit_name}",
            f"--description=cold-cache-guard pre-compact waiter ({safe_conv})",
            f"--setenv=PLUGIN_DATA={env['PLUGIN_DATA']}",
        ]
        if env.get("PATH"):
            sd_cmd.append(f"--setenv=PATH={env['PATH']}")
        if env.get("T3CODE_HOME"):
            sd_cmd.append(f"--setenv=T3CODE_HOME={env['T3CODE_HOME']}")
        if env.get("T3_BIN"):
            sd_cmd.append(f"--setenv=T3_BIN={env['T3_BIN']}")
        if env.get("CODEX_HOME"):
            sd_cmd.append(f"--setenv=CODEX_HOME={env['CODEX_HOME']}")
        sd_cmd.append("--")
        sd_cmd.extend(worker_cmd)
        try:
            proc = subprocess.run(
                sd_cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                timeout=5,
            )
            if proc.returncode == 0:
                return "systemd"
        except Exception:  # noqa: BLE001
            pass

    if os.name == "nt":
        creationflags = (
            getattr(subprocess, "DETACHED_PROCESS", 0)
            | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
            | getattr(subprocess, "CREATE_NO_WINDOW", 0)
        )
        subprocess.Popen(
            worker_cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            creationflags=creationflags,
            env=env,
        )
        return "win_detached"

    subprocess.Popen(
        worker_cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        start_new_session=True,
        env=env,
    )
    return "popen"


def arm_and_spawn(
    spec: dict[str, Any],
    *,
    config_path: Path = CONFIG_PATH,
    data_dir: Path | None = None,
) -> None:
    conv_id = spec["conversation_id"]
    write_armed_timer(conv_id, spec, data_dir=data_dir)
    if spec.get("auto_resume"):
        def _mark_armed(st: dict[str, Any]) -> dict[str, Any]:
            st["status"] = "compact_armed"
            st["armed_token"] = spec["arm_token"]
            return st

        update_intra_turn_state(conv_id, _mark_armed, data_dir=data_dir)

    env = os.environ.copy()
    if data_dir is not None:
        env["PLUGIN_DATA"] = str(data_dir)
    elif "PLUGIN_DATA" not in env:
        env["PLUGIN_DATA"] = str(plugin_data_dir())

    worker_cmd = [
        sys.executable,
        str(WORKER_SCRIPT),
        "--conv-id",
        conv_id,
        "--token",
        spec["arm_token"],
        "--config",
        str(Path(config_path).expanduser().resolve(strict=False)),
    ]
    launcher = _spawn_detached_worker(
        worker_cmd,
        conv_id=conv_id,
        arm_token=spec["arm_token"],
        env=env,
    )
    cfg = load_config(config_path)
    override_s = spec.get("override_idle_seconds")
    if isinstance(override_s, (int, float)) and override_s > 0:
        sched_suffix = f" tier={spec.get('trigger_override') or 'override'}({int(override_s)}s)"
        if spec.get("auto_resume"):
            sched_suffix += " auto_resume=1"
    else:
        idle_s, tier = effective_pre_compact_schedule(
            cfg, int(spec.get("context_tokens") or 0)
        )
        if tier == "critical_context":
            sched_suffix = f" tier=critical_context({idle_s}s)"
        elif tier == "high_context":
            sched_suffix = f" tier=high_context({idle_s // 60}m)"
        else:
            sched_suffix = ""
    if spec.get("armed_with_running_subagents"):
        sched_suffix += " defer_subagents=1"
    next_sched = spec.get("next_fresh_scheduled_run_ts")
    if isinstance(next_sched, (int, float)) and next_sched > float(spec.get("armed_at") or 0):
        delta_s = int(next_sched - float(spec.get("armed_at") or 0))
        sched_suffix += f" next_sched_in={delta_s}s"
    if spec.get("latest_provider_run_is_automated"):
        sched_suffix += " auto_turn=1"
    append_log(
        f"armed thread={spec['thread_id']} conv={conv_id} tokens={spec['context_tokens']} "
        f"step={spec['last_planner_step_index']} token={spec['arm_token'][:8]} launcher={launcher}{sched_suffix}",
        data_dir=data_dir,
    )


def _record_idle_watermark(
    payload: dict[str, Any],
    *,
    data_dir: Path | None = None,
) -> None:
    """When a turn genuinely ends (fullyIdle != False), persist the highest step index."""
    if payload.get("fullyIdle", True) is False:
        return
    conv_id = str(payload.get("conversationId") or "").strip()
    transcript_path = str(payload.get("transcriptPath") or "").strip()
    if not conv_id or not transcript_path:
        return
    t_info = inspect_transcript(transcript_path)
    if t_info is None:
        return
    max_idx = t_info.get("max_step_index")
    if isinstance(max_idx, int):
        record_last_idle_step_index(conv_id, max_idx, data_dir=data_dir)


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if isinstance(payload, dict):
            conv_id = str(payload.get("conversationId") or "").strip()
            fully_idle = payload.get("fullyIdle", True) is not False
            if fully_idle:
                _record_idle_watermark(payload)
            spec = should_arm_pre_compact(payload)
            if spec is not None:
                arm_and_spawn(spec)
            elif conv_id:
                clear_armed_timer(conv_id)
                if fully_idle:
                    clear_intra_turn_pending(conv_id)
    except Exception as exc:  # noqa: BLE001
        print(f"[cold-cache-guard stop_hook error] {exc}", file=sys.stderr)
    finally:
        print("{}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
