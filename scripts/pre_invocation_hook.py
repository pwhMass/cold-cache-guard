#!/usr/bin/env python3
"""Antigravity PreInvocation hook for cold-cache-guard (v3.0.0).

Two roles:
1. Turn start (`invocationNum == 0`): 0-token cold-cache circuit breaker fallback
   when a large idle thread missed hot pre-compaction, cancels any armed idle
   pre-compaction timer, and clears any stale intra-turn checkpoint state.
2. Mid-turn (`invocationNum >= 1`): when intra-turn auto-compaction is enabled
   and context crosses `intra_turn_soft_tokens`, injects a one-shot systemMessage
   asking the model to emit a crisp Checkpoint and finish the turn so Stop +
   pre_compact_worker can auto-compact in ~3s and auto-resume cleanly.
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
    atomic_write_json,
    can_compact_with_delegates,
    clear_armed_timer,
    clear_intra_turn_pending,
    extract_user_text,
    format_duration,
    format_tokens,
    inspect_t3_thread,
    inspect_transcript,
    is_exempt_or_forced,
    load_config,
    load_intra_turn_state,
    plugin_data_dir,
    prompt_fingerprint,
    resolve_t3_bin,
    resolve_t3_state_db,
    update_intra_turn_state,
)

CONFIRM_WORDS = frozenset({"继续", "continue", "yes", "y", "ok", "强发", "确认"})


def allow() -> None:
    print("{}")


def state_file_path(data_dir: Path | None = None) -> Path:
    base = plugin_data_dir() if data_dir is None else data_dir
    return base / "bypass_state.json"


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


def _evaluate_intra_turn_soft_trigger(
    payload: dict[str, Any],
    cfg: dict[str, Any],
    *,
    now: float,
    data_dir: Path | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    """Trigger a one-shot Checkpoint systemMessage mid-turn when context crosses soft threshold."""
    if not cfg.get("intra_turn_auto_compact_enabled", False) or not cfg["auto_pre_compact_enabled"]:
        return {}

    conv_id = str(payload.get("conversationId") or "").strip()
    if not conv_id:
        return {}
    root_id = str(payload.get("rootConversationId") or "").strip()
    if cfg["ignore_subagents"] and root_id and conv_id != root_id:
        return {}

    transcript_path = str(payload.get("transcriptPath") or "").strip()
    if not transcript_path:
        return {}

    # CLI sends cannot carry the message ID needed to verify a safe resume.
    if not cfg["silent_auto_pre_compact"]:
        return {}

    # Debounce: only inject once per turn while checkpoint_requested is already active.
    state = load_intra_turn_state(conv_id, data_dir=data_dir)
    if state.get("status") == "checkpoint_requested":
        return {}

    # Rate-limit fuse: prevent infinite compact->resume loops if summaries stay oversized.
    window_s = int(cfg["intra_turn_cycle_window_seconds"])
    max_cycles = int(cfg["intra_turn_max_cycles_per_window"])
    raw_cycles = state.get("completed_cycles")
    recent_cycles = [
        float(ts)
        for ts in (raw_cycles if isinstance(raw_cycles, list) else [])
        if isinstance(ts, (int, float)) and 0 <= (now - float(ts)) <= window_s
    ]
    if len(recent_cycles) >= max_cycles:
        return {}

    info = inspect_transcript(
        transcript_path,
        background_threshold=int(cfg["intra_turn_soft_tokens"]),
        after_step_index=state.get("last_idle_step_index")
        if isinstance(state.get("last_idle_step_index"), int)
        else None,
    )
    if info is None or info["compacted_after_planner"]:
        return {}

    context_tokens = int(info["context_tokens"])
    soft_tokens = int(cfg["intra_turn_soft_tokens"])
    if context_tokens < soft_tokens:
        return {}

    def _log_defer(reason: str, thread_id: str = "") -> None:
        step_idx = info.get("last_planner_step_index")
        if (
            state.get("last_defer_reason") == reason
            and state.get("last_defer_step_index") == step_idx
        ):
            return

        def _mark_defer(st: dict[str, Any]) -> dict[str, Any]:
            st["last_defer_reason"] = reason
            st["last_defer_step_index"] = step_idx
            return st

        update_intra_turn_state(conv_id, _mark_defer, data_dir=data_dir)
        append_log(
            f"intra_turn_soft_deferred thread={thread_id} conv={conv_id} "
            f"tokens={context_tokens} reason={reason}",
            data_dir=data_dir,
        )

    if resolve_t3_bin(cfg) is None:
        return {}
    resolved_db = resolve_t3_state_db(
        cfg,
        transcript_path=transcript_path,
        data_dir=data_dir,
        db_path=db_path,
    )
    if resolved_db is None:
        return {}
    t3_info = inspect_t3_thread(resolved_db, conv_id, now_ts=now)
    if t3_info is None:
        return {}
    if t3_info.get("is_scheduled_fresh_session"):
        return {}
    if not t3_info.get("is_conversation_provider_thread", t3_info["is_active_provider_thread"]):
        return {}
    if t3_info["archived"] or t3_info["deleted"] or t3_info["settled"] or t3_info["snoozed"]:
        return {}
    if t3_info["is_subagent"] or t3_info["pending_runtime_requests"] > 0:
        return {}
    if t3_info.get("pending_merge_back_transfers") or t3_info.get("active_side_subagents"):
        return {}
    if t3_info.get("has_queued_run"):
        _log_defer("queued_run", str(t3_info.get("thread_id") or ""))
        return {}
    # Defer while Antigravity background tasks or native subagents are still active in
    # this turn: AGY will reactively wake the model in the same turn instead of ending
    # at Stop(fullyIdle=True), which would leak a dangling [AUTO-COMPACT CHECKPOINT].
    def _drain_native_work() -> dict[str, Any]:
        if context_tokens < cfg["intra_turn_hard_tokens"] or state.get("drain_requested"):
            return {}
        update_intra_turn_state(conv_id, lambda st: {**st, "drain_requested": True}, data_dir=data_dir)
        msg = (
            "上下文已达到压缩硬阈值。请暂停派发新的原生子代理和后台命令，"
            "只处理现有任务的回报和收尾。不要取消任务或输出压缩标记，等系统通知再压缩。"
        )
        return {"injectSteps": [{"systemMessage": {"systemMessage": msg}}]}

    active_bg_tasks = int(info.get("active_background_tasks") or 0)
    active_native_subs = int(info.get("active_native_subagents") or 0)
    if active_bg_tasks > 0 or active_native_subs > 0:
        reasons = []
        if active_bg_tasks > 0:
            reasons.append(f"background_tasks({active_bg_tasks})")
        if active_native_subs > 0:
            reasons.append(f"native_subagents({active_native_subs})")
        _log_defer(",".join(reasons))
        return _drain_native_work()

    running_provider_subs = t3_info.get(
        "running_app_owned_provider_subagents",
        t3_info.get("running_app_owned_subagents", t3_info.get("running_subagents", 0)),
    )
    running_native_subs = t3_info.get(
        "running_provider_native_provider_subagents",
        t3_info.get("running_provider_native_subagents", 0),
    )
    pending_deliv_subs = t3_info.get(
        "pending_delivery_provider_subagents",
        t3_info.get("pending_delivery_subagents", 0),
    )
    concurrent = can_compact_with_delegates(cfg, t3_info, context_tokens)
    if running_native_subs:
        _log_defer("native_subagents", t3_info["thread_id"])
        return _drain_native_work()
    if pending_deliv_subs or (running_provider_subs and not concurrent):
        _log_defer("running_subagents", str(t3_info.get("thread_id") or ""))
        return {}

    def _mark_requested(st: dict[str, Any]) -> dict[str, Any]:
        st["status"] = "checkpoint_requested"
        st["requested_at"] = now
        st["requested_tokens"] = context_tokens
        st["requested_step_index"] = info["last_planner_step_index"]
        st["hard_denies"] = 0
        st["thread_id"] = t3_info["thread_id"]
        st["completed_cycles"] = recent_cycles
        st.pop("last_defer_reason", None)
        st.pop("last_defer_step_index", None)
        return st

    update_intra_turn_state(conv_id, _mark_requested, data_dir=data_dir)
    inv_num = int(payload.get("invocationNum") or 0)
    append_log(
        f"intra_turn_soft_trigger thread={t3_info['thread_id']} conv={conv_id} "
        f"tokens={context_tokens} inv={inv_num} cycles={len(recent_cycles)}/{max_cycles}",
        data_dir=data_dir,
    )
    delay_s = int(cfg["intra_turn_compact_delay_seconds"])
    msg = (
        f"[AUTO-COMPACT CHECKPOINT REQUEST] 当前上下文已达 {format_tokens(context_tokens)} tokens"
        f"（已超过 {format_tokens(soft_tokens)} 自动压缩阈值，接近/进入 >200k 双倍计费区）。\n"
        "请在本步立刻判断并二选一，**不要再发起新的工具调用**：\n"
        f"• **若当前任务已经全部完成（无需续跑）**：直接向用户输出完整最终交付结果，**严禁**包含 `{CHECKPOINT_RESUME_MARKER}` 标记；"
        "本轮结束后不会触发自动续跑，仅按正常空闲规则静默压缩。\n"
        f"• **若还有未完成的后续步骤（需要中途压缩并自动续跑）**：回复**首行必须包含 `{CHECKPOINT_RESUME_MARKER}`**，"
        "用 5–10 行列出已完成事项、已改文件路径与下一步精确动作并立即结束本轮；"
        f"约 {delay_s} 秒后系统将自动静默 `/compact` 并无缝续跑。"
    )
    if concurrent:
        msg += "\nT3 子代理会继续运行。请在交接中记录未完成的委托，压缩后接收结果，不要重复派发。"
    return {
        "injectSteps": [{"systemMessage": {"systemMessage": msg}}],
    }


def evaluate_pre_invocation(
    payload: dict[str, Any],
    *,
    now_ts: float | None = None,
    config_path: Path = CONFIG_PATH,
    state_path: Path | None = None,
    data_dir: Path | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    """Return hook JSON response (`{}` to allow, injectSteps, or terminate payload)."""
    conv_id = str(payload.get("conversationId") or "").strip()
    invocation_num = int(payload.get("invocationNum") or 0)
    # Any new invocation cancels any pending idle pre-compaction timer immediately.
    if conv_id:
        clear_armed_timer(conv_id, data_dir=data_dir)
        if invocation_num == 0:
            clear_intra_turn_pending(conv_id, data_dir=data_dir)

    cfg = load_config(config_path)
    if not cfg["enabled"]:
        return {}

    now = time.time() if now_ts is None else now_ts

    # Mid-turn calls (`invocationNum >= 1`): check intra-turn auto-compaction trigger.
    if invocation_num != 0:
        return _evaluate_intra_turn_soft_trigger(
            payload,
            cfg,
            now=now,
            data_dir=data_dir,
            db_path=db_path,
        )

    root_id = str(payload.get("rootConversationId") or "").strip()
    if cfg["ignore_subagents"] and conv_id and root_id and conv_id != root_id:
        return {}

    transcript_path = str(payload.get("transcriptPath") or "").strip()
    if not transcript_path:
        return {}

    info = inspect_transcript(transcript_path)
    if info is None:
        return {}

    # Never interrupt background task / timer / system wakeups or post-compact turns.
    if not info["has_explicit_user_after_planner"] or info["compacted_after_planner"]:
        return {}

    raw_user = str(payload.get("lastUserInput") or "") or info["last_user_content"]
    user_text = extract_user_text(raw_user)
    if is_exempt_or_forced(user_text, cfg):
        return {}

    idle_seconds = now - info["last_planner_ts"]
    context_tokens = info["context_tokens"]

    if context_tokens < cfg["min_context_tokens"]:
        return {}
    if idle_seconds < cfg["idle_minutes_threshold"] * 60:
        return {}

    # Never cold-block unattended T3 scheduled tasks, delegated completion
    # wakeups, or notifications (T3 injects them as USER_EXPLICIT prompts).
    if conv_id:
        resolved_db = resolve_t3_state_db(
            cfg,
            transcript_path=transcript_path,
            data_dir=data_dir,
            db_path=db_path,
        )
        t3_info = inspect_t3_thread(resolved_db, conv_id, now_ts=now) if resolved_db is not None else None
        if t3_info is not None and t3_info.get("latest_provider_user_is_automated"):
            return {}

    # Check double-send bypass window.
    st_path = state_file_path(data_dir) if state_path is None else state_path
    state = load_state(st_path)
    bypass_window = cfg["bypass_window_seconds"]

    prune_cutoff = now - max(bypass_window * 4, 600)
    state = {
        k: v
        for k, v in state.items()
        if isinstance(v, dict) and float(v.get("blocked_at") or 0) >= prune_cutoff
    }

    fp = prompt_fingerprint(user_text)
    key = conv_id or transcript_path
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
    msg = (
        f"COLD_CACHE_GUARD (code 412): 当前上下文约 {tokens_fmt} tokens，"
        f"距上次模型调用已过 {idle_fmt}（缓存大概率已失效），直接发送将触发全量冷读重算。"
        f"仅需总结/查进度请开新线程 @ 引用本线程（最省）；"
        f"只追问 1 轮或想先答完再趁热 /compact，请在 {bypass_window}s 内重发同一消息（或直接回复“继续” / 以 !force 开头）；"
        f"若确认后续还要多轮深挖也可直接发 /compact（会付 1 次冷读）。\n"
    )
    return {
        "injectSteps": [{"errorMessage": {"userMessage": msg}}],
        "terminationBehavior": "terminate",
    }


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            allow()
            return 0
        result = evaluate_pre_invocation(payload)
        if result:
            print(json.dumps(result, ensure_ascii=False))
        else:
            allow()
    except Exception as exc:  # noqa: BLE001
        print(f"[cold-cache-guard pre_invocation error] {exc}", file=sys.stderr)
        allow()
    return 0


if __name__ == "__main__":
    sys.exit(main())
