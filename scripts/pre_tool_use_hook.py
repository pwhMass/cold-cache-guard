#!/usr/bin/env python3
"""Antigravity PreToolUse hook for cold-cache-guard (v3.0.0).

Acts as an ultra-fast intra-turn hard brake when a turn has already received a
soft auto-compact checkpoint request (from PreInvocation) and continues calling
tools past `intra_turn_hard_tokens`. Denies further tool calls cleanly (up to
`intra_turn_max_hard_denies` safety valve) so the model emits its Checkpoint and
ends the turn for immediate 3s auto-compact + auto-resume.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

from common import (
    CHECKPOINT_RESUME_MARKER,
    CONFIG_PATH,
    append_log,
    format_tokens,
    inspect_transcript,
    load_config,
    load_intra_turn_state,
    update_intra_turn_state,
)


def allow() -> None:
    print("{}")


def evaluate_pre_tool_use(
    payload: dict[str, Any],
    *,
    now_ts: float | None = None,
    config_path: Path = CONFIG_PATH,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    """Return `{}` to allow tool execution, or `{"decision": "deny", "reason": ...}`."""
    conv_id = str(payload.get("conversationId") or "").strip()
    if not conv_id:
        return {}

    # Ultra-fast path: skip immediately if no checkpoint request is active.
    state = load_intra_turn_state(conv_id, data_dir=data_dir)
    if state.get("status") != "checkpoint_requested":
        return {}

    cfg = load_config(config_path)
    if not cfg["enabled"] or not cfg.get("intra_turn_auto_compact_enabled", False):
        return {}

    root_id = str(payload.get("rootConversationId") or "").strip()
    if cfg["ignore_subagents"] and root_id and conv_id != root_id:
        return {}

    now = time.time() if now_ts is None else now_ts
    requested_at = float(state.get("requested_at") or 0)
    if requested_at <= 0 or (now - requested_at) > 1800 or (now - requested_at) < -60:
        return {}

    max_denies = int(cfg.get("intra_turn_max_hard_denies", 3))
    current_denies = int(state.get("hard_denies") or 0)
    if current_denies >= max_denies:
        return {}

    transcript_path = str(payload.get("transcriptPath") or "").strip()
    if not transcript_path:
        return {}

    info = inspect_transcript(
        transcript_path,
        background_threshold=int(cfg["intra_turn_hard_tokens"]),
        after_step_index=state.get("last_idle_step_index")
        if isinstance(state.get("last_idle_step_index"), int)
        else None,
    )
    if info is None or info["compacted_after_planner"]:
        return {}
    # Never hard-brake tool calls while Antigravity background tasks or native subagents
    # are still running in this turn (e.g. checking/killing/reading them before stopping).
    if int(info.get("active_background_tasks") or 0) > 0 or int(
        info.get("active_native_subagents") or 0
    ) > 0:
        return {}

    context_tokens = int(info["context_tokens"])
    hard_tokens = int(cfg["intra_turn_hard_tokens"])
    if context_tokens < hard_tokens:
        return {}

    denied_count = current_denies

    def _bump(st: dict[str, Any]) -> dict[str, Any]:
        nonlocal denied_count
        if st.get("status") != "checkpoint_requested":
            return st
        c = int(st.get("hard_denies") or 0)
        if c >= max_denies:
            denied_count = c + 1
            return st
        c += 1
        st["hard_denies"] = c
        st["last_hard_deny_at"] = now
        denied_count = c
        return st

    updated = update_intra_turn_state(conv_id, _bump, data_dir=data_dir)
    if updated.get("status") != "checkpoint_requested" or denied_count > max_denies:
        return {}

    tool_call = payload.get("toolCall") if isinstance(payload.get("toolCall"), dict) else {}
    tool_name = str(tool_call.get("name") or "unknown")
    append_log(
        f"intra_turn_hard_brake thread={updated.get('thread_id') or ''} conv={conv_id} "
        f"tool={tool_name} tokens={context_tokens} denies={denied_count}/{max_denies}",
        data_dir=data_dir,
    )
    delay_s = int(cfg["intra_turn_compact_delay_seconds"])
    reason = (
        f"[AUTO-COMPACT HARD BRAKE] 当前上下文已达 {format_tokens(context_tokens)} tokens"
        f"（已触及 {format_tokens(hard_tokens)} 硬闸门，第 {denied_count}/{max_denies} 次拦截）。"
        "本轮工具调用已暂停，请勿再调用任何工具。"
        f"若任务已全部完成请直接交付（不要写 {CHECKPOINT_RESUME_MARKER}）；"
        f"若需压缩后自动续跑，请在首行写 {CHECKPOINT_RESUME_MARKER} 并用 5–10 行列出已完成项、已改文件与下一步精确动作，"
        f"系统将在约 {delay_s} 秒内自动静默 `/compact` 并自动续跑。"
    )
    return {
        "decision": "deny",
        "reason": reason,
    }


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            allow()
            return 0
        result = evaluate_pre_tool_use(payload)
        if result:
            print(json.dumps(result, ensure_ascii=False))
        else:
            allow()
    except Exception as exc:  # noqa: BLE001
        print(f"[cold-cache-guard pre_tool_use error] {exc}", file=sys.stderr)
        allow()
    return 0


if __name__ == "__main__":
    sys.exit(main())
