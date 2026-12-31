#!/usr/bin/env python3
"""Codex UserPromptSubmit hook for cold-cache-guard.

Cancels any armed idle pre-compaction timer immediately when the user submits a
new prompt, and acts as a 0-token cold-cache circuit breaker when a large Codex
session has been idle past `codex.idle_minutes_threshold` (default 60m) without
compaction.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

from common import (
    CONFIG_PATH,
    atomic_write_json,
    clear_armed_timer,
    codex_data_dir,
    extract_user_text,
    format_duration,
    format_tokens,
    inspect_codex_transcript,
    inspect_t3_thread,
    is_exempt_or_forced,
    load_provider_config,
    prompt_fingerprint,
    read_codex_session_meta,
    resolve_t3_state_db,
)

CONFIRM_WORDS = frozenset({"继续", "continue", "yes", "y", "ok", "强发", "确认"})


def allow() -> None:
    print("{}")


def state_file_path(data_dir: Path | None = None) -> Path:
    base = codex_data_dir() if data_dir is None else data_dir
    return base / "codex_bypass_state.json"


def load_state(path: Path) -> dict[str, Any]:
    try:
        if path.is_file():
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except Exception:  # noqa: BLE001
        pass
    return {}


def save_state(path: Path, state: dict[str, Any]) -> None:
    try:
        atomic_write_json(path, state)
    except Exception:  # noqa: BLE001
        pass


def evaluate_codex_user_prompt_submit(
    payload: dict[str, Any],
    *,
    now_ts: float | None = None,
    config_path: Path = CONFIG_PATH,
    state_path: Path | None = None,
    data_dir: Path | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    """Return Codex UserPromptSubmit hook JSON (`{}` to allow, or `decision: block`)."""
    effective_data_dir = codex_data_dir() if data_dir is None else data_dir
    cfg = load_provider_config(config_path, provider="codex")

    # Apply native-child exemption BEFORE touching parent timer state (Codex
    # native descendants share the root session_id).
    if cfg["ignore_subagents"] and str(payload.get("agent_id") or "").strip():
        return {}

    transcript_path = str(payload.get("transcript_path") or "").strip()
    meta = read_codex_session_meta(transcript_path) if transcript_path else {}
    raw_session_id = str(payload.get("session_id") or "").strip()
    rollout_session_id = str(meta.get("id") or meta.get("session_id") or "").strip()
    session_id = rollout_session_id or raw_session_id

    # Any new non-child prompt immediately cancels any pending warm pre-compaction timer.
    if session_id:
        clear_armed_timer(session_id, data_dir=effective_data_dir)
    if raw_session_id and raw_session_id != session_id:
        clear_armed_timer(raw_session_id, data_dir=effective_data_dir)

    if not cfg["enabled"]:
        return {}

    if not transcript_path:
        return {}

    info = inspect_codex_transcript(transcript_path)
    if info is None or info["compacted_after_planner"]:
        return {}

    raw_prompt = str(payload.get("prompt") or "")
    user_text = extract_user_text(raw_prompt)
    if is_exempt_or_forced(user_text, cfg):
        return {}

    now = time.time() if now_ts is None else now_ts
    idle_seconds = now - info["last_planner_ts"]
    context_tokens = int(info["context_tokens"])

    if context_tokens < int(cfg["min_context_tokens"]):
        return {}
    if idle_seconds < int(cfg["idle_minutes_threshold"]) * 60:
        return {}

    # Never cold-block unattended T3 scheduled tasks, delegated completion wakeups,
    # notifications, or T3 app-owned subagent threads. For T3-originated rollouts,
    # fail open if the T3 instance DB cannot be resolved or the thread cannot be
    # verified so automated wakeups never lose their exemption.
    is_t3_origin = str(meta.get("originator") or "").strip() == "T3 Code"
    if session_id:
        resolved_db = resolve_t3_state_db(
            cfg,
            transcript_path=transcript_path,
            data_dir=effective_data_dir,
            db_path=db_path,
        )
        t3_info = (
            inspect_t3_thread(resolved_db, session_id, now_ts=now, driver="codex")
            if resolved_db is not None
            else None
        )
        if t3_info is None:
            if is_t3_origin:
                return {}
        else:
            if t3_info.get("latest_provider_user_is_automated"):
                return {}
            if cfg["ignore_subagents"] and t3_info.get("is_subagent"):
                return {}

    st_path = state_file_path(effective_data_dir) if state_path is None else state_path
    state = load_state(st_path)
    bypass_window = int(cfg["bypass_window_seconds"])

    prune_cutoff = now - max(bypass_window * 4, 600)
    state = {
        k: v
        for k, v in state.items()
        if isinstance(v, dict) and float(v.get("blocked_at") or 0) >= prune_cutoff
    }

    fp = prompt_fingerprint(user_text)
    key = session_id or transcript_path
    prev = state.get(key)
    if isinstance(prev, dict):
        prev_age = now - float(prev.get("blocked_at") or 0)
        if 0 <= prev_age <= bypass_window and (
            prev.get("prompt_hash") == fp or user_text.strip().lower() in CONFIRM_WORDS
        ):
            state.pop(key, None)
            save_state(st_path, state)
            return {}

    state[key] = {
        "prompt_hash": fp,
        "blocked_at": now,
        "context_tokens": context_tokens,
        "idle_seconds": round(idle_seconds, 1),
    }
    save_state(st_path, state)

    tokens_fmt = format_tokens(context_tokens)
    idle_fmt = format_duration(idle_seconds)
    reason = (
        f"COLD_CACHE_GUARD (code 412): 当前 Codex 上下文约 {tokens_fmt} tokens，"
        f"距上次模型调用已过 {idle_fmt}（Prompt Cache 大概率已失效），直接发送将触发全量冷读重算。"
        f"仅需总结/查进度请开新线程 @ 引用本线程（最省）；"
        f"只追问 1 轮或想先答完再趁热 /compact，请在 {bypass_window}s 内重发同一消息（或直接回复“继续” / 以 !force 开头）；"
        f"若确认后续还要多轮深挖也可直接发 /compact（会付 1 次冷读）。"
    )
    # T3 renders warning entries (systemMessage) as inline system notices.
    # A blocked turn's feedback (reason) alone is invisible in that timeline.
    notice = (
        f"⚠️ 消息未发送给模型 · 冷缓存保护（412）\n"
        f"上下文约 {tokens_fmt} tokens，已空闲 {idle_fmt}，缓存可能已失效，发送可能触发全量重算。\n"
        f"要发送原文，请在 {bypass_window} 秒内重发上一条消息。"
        "也可先用 /compact 压缩后重发。窗口内回复“继续”只放行这次回复，不会自动重发原文。"
    )
    return {
        "systemMessage": notice,
        "decision": "block",
        "reason": reason,
    }


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            allow()
            return 0
        result = evaluate_codex_user_prompt_submit(payload)
        if result:
            print(json.dumps(result, ensure_ascii=False))
        else:
            allow()
    except Exception as exc:  # noqa: BLE001
        print(f"[cold-cache-guard codex_user_prompt_submit error] {exc}", file=sys.stderr)
        allow()
    return 0


if __name__ == "__main__":
    sys.exit(main())
