#!/usr/bin/env python3
"""Codex Stop hook for cold-cache-guard.

When a T3 Code Codex thread finishes a turn cleanly with context size
>= `effective_arm_min_tokens(codex_cfg)` (default 120,000), arms a single-shot
detached waiter (`pre_compact_worker.py`) that sends a silent
`idleCompaction="beforeCacheExpires"` `/compact` via T3's local WebSocket RPC
while the Codex prompt cache is still warm (< 60 min).

Always prints `{}` immediately (never blocks or delays turn completion).
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from common import (
    CONFIG_PATH,
    append_log,
    clear_armed_timer,
    codex_data_dir,
    effective_arm_min_tokens,
    effective_pre_compact_schedule,
    effective_subagent_defer_min_tokens,
    inspect_codex_transcript,
    inspect_t3_thread,
    is_exempt_command,
    load_provider_config,
    read_codex_session_meta,
    resolve_t3_bin,
    resolve_t3_state_db,
    write_armed_timer,
)
from stop_hook import WORKER_SCRIPT, _spawn_detached_worker


def should_arm_codex_pre_compact(
    payload: dict[str, Any],
    *,
    now_ts: float | None = None,
    config_path: Path = CONFIG_PATH,
    db_path: Path | None = None,
    data_dir: Path | None = None,
) -> dict[str, Any] | None:
    """Return arm spec dict if Codex warm pre-compaction should be scheduled, else None."""
    effective_data_dir = codex_data_dir() if data_dir is None else data_dir
    cfg = load_provider_config(config_path, provider="codex")
    if not cfg["enabled"] or not cfg["auto_pre_compact_enabled"]:
        return None

    # Never re-arm on nested stop-hook continuations or native child agents.
    if payload.get("stop_hook_active") is True:
        return None
    if cfg["ignore_subagents"] and str(payload.get("agent_id") or "").strip():
        return None

    transcript_path = str(payload.get("transcript_path") or "").strip()
    if not transcript_path:
        return None

    meta = read_codex_session_meta(transcript_path)
    rollout_session_id = str(meta.get("id") or meta.get("session_id") or "").strip()
    session_id = rollout_session_id or str(payload.get("session_id") or "").strip()
    if not session_id:
        return None

    t_info = inspect_codex_transcript(transcript_path)
    if t_info is None or t_info["compacted_after_planner"]:
        return None

    if int(t_info["context_tokens"]) < effective_arm_min_tokens(cfg):
        return None

    now = time.time() if now_ts is None else now_ts
    resolved_db = resolve_t3_state_db(
        cfg,
        transcript_path=transcript_path,
        data_dir=effective_data_dir,
        db_path=db_path,
    )
    if resolved_db is None:
        return None

    t3_info = inspect_t3_thread(resolved_db, session_id, now_ts=now, driver="codex")
    if t3_info is None:
        return None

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
        and int(t_info["context_tokens"]) >= effective_subagent_defer_min_tokens(cfg)
    )
    armed_with_running_subagents = False
    if running_provider_subs > 0:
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
                f"codex_not_armed thread={t3_info['thread_id']} conv={session_id} "
                f"tokens={t_info['context_tokens']} reason={','.join(skip_reasons)}",
                data_dir=effective_data_dir,
            )
        return None

    latest_pt_user = t3_info.get("latest_provider_user_text", t3_info["latest_user_text"])
    if latest_pt_user and is_exempt_command(latest_pt_user, cfg):
        return None

    if resolve_t3_bin(cfg) is None:
        return None

    return {
        "provider": "codex",
        "arm_token": uuid.uuid4().hex,
        "conversation_id": session_id,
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


def arm_and_spawn_codex(
    spec: dict[str, Any],
    *,
    config_path: Path = CONFIG_PATH,
    data_dir: Path | None = None,
) -> None:
    effective_data_dir = codex_data_dir() if data_dir is None else data_dir
    conv_id = spec["conversation_id"]
    write_armed_timer(conv_id, spec, data_dir=effective_data_dir)

    env = os.environ.copy()
    env["PLUGIN_DATA"] = str(effective_data_dir)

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
    cfg = load_provider_config(config_path, provider="codex")
    idle_s, tier = effective_pre_compact_schedule(cfg, int(spec.get("context_tokens") or 0))
    if tier == "critical_context":
        sched_suffix = f" tier=critical_context({idle_s}s)"
    elif tier == "high_context":
        sched_suffix = f" tier=high_context({idle_s // 60}m)"
    else:
        sched_suffix = f" tier=idle({idle_s // 60}m)"
    if spec.get("armed_with_running_subagents"):
        sched_suffix += " defer_subagents=1"
    append_log(
        f"codex_armed thread={spec['thread_id']} conv={conv_id} tokens={spec['context_tokens']} "
        f"token={spec['arm_token'][:8]} launcher={launcher}{sched_suffix}",
        data_dir=effective_data_dir,
    )


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if isinstance(payload, dict):
            cfg = load_provider_config(CONFIG_PATH, provider="codex")
            if cfg["ignore_subagents"] and str(payload.get("agent_id") or "").strip():
                return 0
            transcript_path = str(payload.get("transcript_path") or "").strip()
            meta = read_codex_session_meta(transcript_path) if transcript_path else {}
            session_id = (
                str(meta.get("id") or meta.get("session_id") or "").strip()
                or str(payload.get("session_id") or "").strip()
            )
            spec = should_arm_codex_pre_compact(payload)
            if spec is not None:
                arm_and_spawn_codex(spec)
            elif session_id:
                clear_armed_timer(session_id, data_dir=codex_data_dir())
    except Exception as exc:  # noqa: BLE001
        print(f"[cold-cache-guard codex_stop_hook error] {exc}", file=sys.stderr)
    finally:
        print("{}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
