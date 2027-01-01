#!/usr/bin/env python3
"""Shared config, transcript, state, and T3 SQLite inspection helpers for cold-cache-guard."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

if os.name == "nt":
    import msvcrt
else:
    import fcntl

PLUGIN_DIR = Path(__file__).resolve().parent.parent
CONFIG_PATH = PLUGIN_DIR / "guard_config.json"

DEFAULT_CONFIG: dict[str, Any] = {
    "enabled": True,
    "min_context_tokens": 200000,
    "high_context_tokens": 300000,
    "high_context_idle_minutes": 5,
    "critical_context_tokens": 0,
    "critical_context_idle_seconds": 0,
    "intra_turn_auto_compact_enabled": False,
    "intra_turn_soft_tokens": 215000,
    "intra_turn_hard_tokens": 255000,
    "intra_turn_compact_delay_seconds": 3,
    "intra_turn_compact_wait_timeout_seconds": 180,
    "intra_turn_max_cycles_per_window": 3,
    "intra_turn_cycle_window_seconds": 1800,
    "intra_turn_max_hard_denies": 3,
    "intra_turn_resume_prompt": (
        "[AUTO-COMPACT RESUME] 上下文刚完成自动压缩。请根据压缩摘要与你上一条 Checkpoint "
        "立即继续完成未竟任务，无需重复汇报已完成内容。"
    ),
    "auto_pre_compact_enabled": True,
    "silent_auto_pre_compact": True,
    "silent_send_fallback_cli": False,
    "pre_compact_idle_minutes": 25,
    "max_pre_compact_idle_minutes": 35,
    "max_busy_defer_idle_minutes": 50,
    "defer_on_running_subagents": False,
    "subagent_defer_min_tokens": 0,
    "scheduled_pre_compact_min_idle_minutes": 5,
    "scheduled_pre_compact_lead_seconds": 120,
    "idle_minutes_threshold": 60,
    "bypass_window_seconds": 300,
    "ignore_subagents": True,
    "t3_bin": "",
    "t3_state_db": "~/.t3/userdata/statev2.sqlite",
    "force_prefixes": ["!force", "/force", "强制继续"],
    "exempt_commands": ["/compact", "/handoff", "/clear", "/reset"],
}

DEFAULT_CODEX_OVERRIDES: dict[str, Any] = {
    "min_context_tokens": 120000,
    "high_context_tokens": 180000,
    "high_context_idle_minutes": 15,
    "critical_context_tokens": 220000,
    "critical_context_idle_seconds": 120,
    "pre_compact_idle_minutes": 40,
    "max_pre_compact_idle_minutes": 52,
    "max_busy_defer_idle_minutes": 55,
    "idle_minutes_threshold": 60,
    "defer_on_running_subagents": True,
    "subagent_defer_min_tokens": 180000,
    "intra_turn_auto_compact_enabled": False,
}

SMALL_TAIL_BYTES = 512 * 1024
LARGE_TAIL_BYTES = 4 * 1024 * 1024
CHECKPOINT_RESUME_MARKER = "[AUTO-COMPACT CHECKPOINT]"

USER_REQUEST_INNER_RE = re.compile(r"<user_request>(.*?)</user_request>", re.DOTALL)
USER_REQUEST_OUTER_RE = re.compile(r"<USER_REQUEST>(.*?)</USER_REQUEST>", re.DOTALL)
WRAPPER_BLOCKS_RE = re.compile(
    r"<(?:t3_code_instructions|runtime_info|workspace_folders|t3_context\b[^>]*|"
    r"ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>.*?</(?:t3_code_instructions|"
    r"runtime_info|workspace_folders|t3_context|ADDITIONAL_METADATA|"
    r"USER_SETTINGS_CHANGE)>",
    re.DOTALL,
)

ACTIVE_RUN_STATUSES = frozenset({"preparing", "queued", "starting", "running", "waiting"})
ACTIVE_SUBAGENT_STATUSES = frozenset({"pending", "running", "waiting"})

AGY_BG_TASK_START_RE = re.compile(
    r"^(?:Created At:[^\n]*\n)?Tool is running as a background task with task id:\s*([^\s]+)",
    re.MULTILINE,
)
AGY_BG_TASK_DESC_RE = re.compile(r"^Task Description:\s*(.*)$", re.MULTILINE)
AGY_SYSMSG_SENDER_RE = re.compile(r"\[Message\][^\n]*\bsender=([^\s]+)")
AGY_TASK_CLOSED_RE = re.compile(
    r'(?:Task "([^"]+)" (?:cancelled|is not running)|cannot kill task "([^"]+)": task is not running)'
)
AGY_TASK_STATUS_RE = re.compile(r"^Task:\s*([^\s]+)\r?\nStatus:\s*(\w+)", re.MULTILINE)
AGY_SUBAGENT_CREATED_RE = re.compile(
    r'Created the following subagent:\s*\{[^{}]*"conversationId"\s*:\s*"([^"]+)"',
    re.DOTALL,
)
AGY_STEP_HEADER_RE = re.compile(r"^(?:(?:Created At|Completed At):[^\n]*\n)+")


def _apply_config_overrides(
    cfg: dict[str, Any],
    raw: dict[str, Any],
    *,
    config_path: Path,
) -> dict[str, Any]:
    for bkey in ("enabled", "auto_pre_compact_enabled", "ignore_subagents"):
        if bkey in raw:
            cfg[bkey] = bool(raw[bkey])
    for strict_bkey in (
        "silent_auto_pre_compact",
        "silent_send_fallback_cli",
        "defer_on_running_subagents",
        "intra_turn_auto_compact_enabled",
    ):
        if strict_bkey in raw and isinstance(raw[strict_bkey], bool):
            cfg[strict_bkey] = raw[strict_bkey]
    valid_busy_defer_configured = False
    for ikey, minimum in (
        ("min_context_tokens", 1000),
        ("pre_compact_idle_minutes", 1),
        ("max_pre_compact_idle_minutes", 2),
        ("max_busy_defer_idle_minutes", 2),
        ("scheduled_pre_compact_min_idle_minutes", 1),
        ("scheduled_pre_compact_lead_seconds", 0),
        ("idle_minutes_threshold", 1),
        ("bypass_window_seconds", 5),
        ("intra_turn_soft_tokens", 10000),
        ("intra_turn_hard_tokens", 10000),
        ("intra_turn_compact_delay_seconds", 1),
        ("intra_turn_compact_wait_timeout_seconds", 15),
        ("intra_turn_max_cycles_per_window", 1),
        ("intra_turn_cycle_window_seconds", 60),
        ("intra_turn_max_hard_denies", 1),
    ):
        if ikey in raw:
            raw_val = raw[ikey]
            if isinstance(raw_val, bool):
                continue
            try:
                val = int(raw_val)
            except (TypeError, ValueError, OverflowError):
                continue
            if val >= minimum:
                cfg[ikey] = val
                if ikey == "max_busy_defer_idle_minutes":
                    valid_busy_defer_configured = True
    for ikey, pos_minimum in (
        ("high_context_tokens", 1000),
        ("high_context_idle_minutes", 1),
        ("critical_context_tokens", 1000),
        ("critical_context_idle_seconds", 5),
        ("subagent_defer_min_tokens", 1000),
    ):
        if ikey in raw:
            raw_val = raw[ikey]
            if isinstance(raw_val, bool):
                continue
            try:
                val = int(raw_val)
            except (TypeError, ValueError, OverflowError):
                continue
            if val == 0 or val >= pos_minimum:
                cfg[ikey] = val
    if cfg["max_pre_compact_idle_minutes"] <= cfg["pre_compact_idle_minutes"]:
        cfg["max_pre_compact_idle_minutes"] = cfg["pre_compact_idle_minutes"] + 5
    if not valid_busy_defer_configured:
        if cfg["idle_minutes_threshold"] > cfg["max_pre_compact_idle_minutes"]:
            cfg["max_busy_defer_idle_minutes"] = max(
                cfg["max_pre_compact_idle_minutes"],
                min(
                    DEFAULT_CONFIG["max_busy_defer_idle_minutes"],
                    cfg["idle_minutes_threshold"] - 5,
                ),
            )
        else:
            cfg["max_busy_defer_idle_minutes"] = cfg["max_pre_compact_idle_minutes"]
    if cfg["max_busy_defer_idle_minutes"] < cfg["max_pre_compact_idle_minutes"]:
        cfg["max_busy_defer_idle_minutes"] = cfg["max_pre_compact_idle_minutes"]
    for skey in ("t3_bin", "t3_state_db", "intra_turn_resume_prompt"):
        val = raw.get(skey)
        if isinstance(val, str) and val.strip():
            cleaned = val.strip()
            if skey == "t3_state_db" and cleaned != DEFAULT_CONFIG["t3_state_db"]:
                expanded = Path(cleaned).expanduser()
                if not expanded.is_absolute():
                    base_parent = config_path.expanduser().resolve(strict=False).parent
                    cleaned = str((base_parent / expanded).resolve(strict=False))
            cfg[skey] = cleaned
    if cfg["intra_turn_hard_tokens"] < cfg["intra_turn_soft_tokens"]:
        cfg["intra_turn_hard_tokens"] = cfg["intra_turn_soft_tokens"]
    for lkey in ("force_prefixes", "exempt_commands"):
        val = raw.get(lkey)
        if isinstance(val, list):
            cfg[lkey] = [str(x).strip() for x in val if str(x).strip()]
    return cfg


def load_config(config_path: Path = CONFIG_PATH) -> dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    try:
        if config_path.is_file():
            raw = json.loads(config_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                _apply_config_overrides(cfg, raw, config_path=config_path)
    except Exception:  # noqa: BLE001
        pass
    return cfg


def load_provider_config(
    config_path: Path = CONFIG_PATH,
    provider: str = "antigravity",
) -> dict[str, Any]:
    """Load config for `provider` (`antigravity` or `codex`), applying provider overrides."""
    cfg = load_config(config_path)
    if provider != "codex":
        return cfg

    # Start from top-level shared settings (t3_bin, t3_state_db, bypass_window_seconds, etc.),
    # layer Codex empirical defaults, then apply any explicit `raw["codex"]` overrides.
    codex_cfg = dict(cfg)
    _apply_config_overrides(codex_cfg, DEFAULT_CODEX_OVERRIDES, config_path=config_path)
    try:
        if config_path.is_file():
            raw = json.loads(config_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                sub = raw.get("codex")
                if isinstance(sub, dict):
                    _apply_config_overrides(codex_cfg, sub, config_path=config_path)
                # Global enabled=false disables all providers unless explicitly overridden.
                if raw.get("enabled") is False and not (isinstance(sub, dict) and "enabled" in sub):
                    codex_cfg["enabled"] = False
    except Exception:  # noqa: BLE001
        pass
    return codex_cfg


def codex_data_dir() -> Path:
    """Return writable per-user state directory for Codex hooks and workers."""
    data_dir = os.environ.get("PLUGIN_DATA", "").strip()
    if data_dir:
        return Path(data_dir).expanduser()
    codex_home = os.environ.get("CODEX_HOME", "").strip()
    base = Path(codex_home).expanduser() if codex_home else (Path.home() / ".codex")
    return base / ".cold-cache-guard-state"


def _infer_t3_db_from_path(raw_path: str | Path | None) -> Path | None:
    """Infer `<base>/userdata/statev2.sqlite` from a path under `<base>/userdata/providers/...`.

    Returns the identified instance DB path unconditionally (even if the DB file is
    temporarily missing) so callers fail closed rather than falling back to another instance.
    """
    if not raw_path:
        return None
    try:
        p = Path(raw_path).expanduser()
    except Exception:  # noqa: BLE001
        return None
    for ancestor in (p, *p.parents):
        if ancestor.name.lower() == "providers" and ancestor.parent.name.lower() == "userdata":
            return ancestor.parent / "statev2.sqlite"
    return None


def _norm_db_path(p: Path) -> Path:
    try:
        return p.expanduser().resolve(strict=False)
    except Exception:  # noqa: BLE001
        return p.expanduser()


def resolve_t3_state_db(
    cfg: dict[str, Any],
    *,
    transcript_path: str | Path | None = None,
    data_dir: str | Path | None = None,
    spec_db: str | Path | None = None,
    db_path: Path | None = None,
    codex_home: str | Path | None = None,
) -> Path | None:
    """Resolve the active T3 instance's `statev2.sqlite` fail-closed.

    Returns `None` if authoritative instance hints conflict (e.g. a secondary-instance
    transcript paired with a stale primary-instance `spec_db` or `data_dir`, or a
    conflicting `T3CODE_HOME` vs explicit `t3_state_db`). Never falls back to the
    primary `~/.t3` instance when an isolated `CODEX_HOME` has no matching T3 instance.
    """
    if db_path is not None:
        return _norm_db_path(Path(db_path))

    default_t3_db = _norm_db_path(Path(DEFAULT_CONFIG["t3_state_db"]))
    configured_raw = str(cfg.get("t3_state_db") or DEFAULT_CONFIG["t3_state_db"]).strip()
    configured_norm = _norm_db_path(Path(configured_raw)) if configured_raw else None
    is_explicit_cfg = bool(configured_raw and configured_raw != DEFAULT_CONFIG["t3_state_db"])
    explicit_main_cfg_db = (
        configured_norm if (is_explicit_cfg and configured_norm == default_t3_db) else None
    )
    explicit_custom_cfg_db = (
        configured_norm if (is_explicit_cfg and configured_norm != default_t3_db) else None
    )

    inferred_tx = _infer_t3_db_from_path(transcript_path)
    inferred_data = _infer_t3_db_from_path(data_dir)
    inferred_env_data = _infer_t3_db_from_path(os.environ.get("PLUGIN_DATA"))
    spec_candidate = (
        _norm_db_path(Path(str(spec_db).strip()))
        if isinstance(spec_db, (str, Path)) and str(spec_db).strip()
        else None
    )
    t3_home_raw = (os.environ.get("T3CODE_HOME") or "").strip()
    t3_home_db = (
        _norm_db_path(Path(t3_home_raw) / "userdata" / "statev2.sqlite")
        if t3_home_raw
        else None
    )
    isolated_t3_home_db = (
        t3_home_db if (t3_home_db is not None and t3_home_db != default_t3_db) else None
    )

    # Validate independent instance hints before applying precedence; fail closed on any conflict.
    # - An explicit custom (non-main) cfg["t3_state_db"] override takes precedence over T3CODE_HOME
    #   when path/spec hints do not identify a conflicting instance, and fails closed if they do.
    # - An explicit main DB path in cfg["t3_state_db"] conflicts with an isolated T3CODE_HOME.
    path_and_spec_hints: list[Path] = [
        _norm_db_path(p)
        for p in (inferred_tx, inferred_data, inferred_env_data, spec_candidate)
        if p is not None
    ]
    if explicit_custom_cfg_db is not None:
        identified = [*path_and_spec_hints, explicit_custom_cfg_db]
    else:
        identified = [
            *path_and_spec_hints,
            *(p for p in (explicit_main_cfg_db, isolated_t3_home_db) if p is not None),
        ]
    if identified:
        first_norm = identified[0]
        for other in identified[1:]:
            if other != first_norm:
                return None
        return first_norm

    if t3_home_db is not None:
        return t3_home_db

    # For isolated CODEX_HOME (not the default `~/.codex`), never silently fall back
    # to the primary `~/.t3` database unless a sibling `<codex_home_parent>/.t3` exists.
    effective_codex_home = (
        _norm_db_path(Path(codex_home))
        if codex_home is not None and str(codex_home).strip()
        else (
            _norm_db_path(Path(os.environ["CODEX_HOME"].strip()))
            if (os.environ.get("CODEX_HOME") or "").strip()
            else None
        )
    )
    default_codex_home = _norm_db_path(Path.home() / ".codex")
    if effective_codex_home is not None and effective_codex_home != default_codex_home:
        sibling_db = _norm_db_path(effective_codex_home.parent / ".t3" / "userdata" / "statev2.sqlite")
        if sibling_db.is_file():
            return sibling_db
        return None

    return _norm_db_path(Path(configured_raw or DEFAULT_CONFIG["t3_state_db"]))


def effective_arm_min_tokens(cfg: dict[str, Any]) -> int:
    """Return the lowest token threshold that should arm the pre-compactor."""
    candidates = [int(cfg["min_context_tokens"])]
    high_tokens = int(cfg.get("high_context_tokens") or 0)
    high_idle = int(cfg.get("high_context_idle_minutes") or 0)
    if high_tokens > 0 and high_idle > 0:
        candidates.append(high_tokens)
    crit_tokens = int(cfg.get("critical_context_tokens") or 0)
    crit_idle_s = int(cfg.get("critical_context_idle_seconds") or 0)
    if crit_tokens > 0 and crit_idle_s > 0:
        candidates.append(crit_tokens)
    return min(candidates)


def can_compact_with_delegates(
    cfg: dict[str, Any], info: dict[str, Any], tokens: int, *, provider: str = "antigravity"
) -> bool:
    """Check running T3 children only. The worker verifies all deliveries before sending."""
    children = info.get("running_delegate_ids") or []
    return bool(
        provider == "antigravity"
        and cfg["intra_turn_auto_compact_enabled"]
        and cfg["silent_auto_pre_compact"]
        and tokens >= cfg["intra_turn_soft_tokens"]
        and children
        and len(children) == info.get("running_app_owned_provider_subagents")
        and not info.get("pending_delivery_provider_subagents")
        and not info.get("active_side_subagents")
    )


def effective_subagent_defer_min_tokens(cfg: dict[str, Any]) -> int:
    """Return the minimum token threshold for deferring on running subagents."""
    configured = int(cfg.get("subagent_defer_min_tokens") or 0)
    arm_min = effective_arm_min_tokens(cfg)
    if configured > 0:
        return max(configured, arm_min)
    return arm_min


def effective_pre_compact_idle_minutes(
    cfg: dict[str, Any],
    context_tokens: int,
) -> tuple[int, bool]:
    """Return `(idle_minutes, is_high_context_tier)` for a given context size."""
    normal_idle = int(cfg["pre_compact_idle_minutes"])
    high_tokens = int(cfg.get("high_context_tokens") or 0)
    high_idle = int(cfg.get("high_context_idle_minutes") or 0)
    if (
        high_tokens > 0
        and high_idle > 0
        and context_tokens >= high_tokens
        and high_idle < normal_idle
    ):
        return high_idle, True
    return normal_idle, False


def effective_pre_compact_schedule(
    cfg: dict[str, Any],
    context_tokens: int,
) -> tuple[int, str]:
    """Return `(idle_seconds, tier)` where tier is critical_context, high_context, or idle."""
    idle_m, is_high = effective_pre_compact_idle_minutes(cfg, context_tokens)
    base_s = idle_m * 60
    tier = "high_context" if is_high else "idle"
    crit_tokens = int(cfg.get("critical_context_tokens") or 0)
    crit_idle_s = int(cfg.get("critical_context_idle_seconds") or 0)
    if (
        crit_tokens > 0
        and crit_idle_s > 0
        and context_tokens >= crit_tokens
        and crit_idle_s < base_s
    ):
        return crit_idle_s, "critical_context"
    return base_s, tier


def _is_executable_file(path: Path) -> bool:
    if not path.is_file():
        return False
    if os.name == "nt":
        return path.suffix.lower() in {".exe", ".cmd", ".bat", ".com", ""}
    return os.access(path, os.X_OK)


def _common_t3_bin_candidates() -> list[Path]:
    """Return common install locations for the `t3` CLI across Linux, macOS, and Windows.

    GUI apps (especially on macOS and Windows) often launch child processes with a
    minimal PATH that omits Homebrew, `~/.local/bin`, npm global bins, or Volta.
    """
    home = Path.home()
    if os.name == "nt":
        local_app_data = Path(os.environ.get("LOCALAPPDATA") or (home / "AppData" / "Local"))
        app_data = Path(os.environ.get("APPDATA") or (home / "AppData" / "Roaming"))
        return [
            home / ".local" / "bin" / "t3.exe",
            home / ".local" / "bin" / "t3.cmd",
            local_app_data / "Programs" / "t3" / "t3.exe",
            local_app_data / "Programs" / "T3 Code" / "resources" / "bin" / "t3.exe",
            app_data / "npm" / "t3.cmd",
            home / ".volta" / "bin" / "t3.exe",
            home / "scoop" / "shims" / "t3.exe",
            home / "scoop" / "shims" / "t3.cmd",
        ]
    candidates: list[Path] = [
        home / ".local" / "bin" / "t3",
        Path("/opt/homebrew/bin/t3"),
        Path("/usr/local/bin/t3"),
        home / ".npm-global" / "bin" / "t3",
        home / ".volta" / "bin" / "t3",
        home / ".asdf" / "shims" / "t3",
    ]
    if sys.platform == "darwin":
        candidates.extend(
            [
                Path("/Applications/T3 Code.app/Contents/Resources/bin/t3"),
                home / "Applications" / "T3 Code.app" / "Contents" / "Resources" / "bin" / "t3",
            ]
        )
    return candidates


def resolve_t3_bin(cfg: dict[str, Any]) -> str | None:
    def _prefer_native_exe(path_str: str) -> str:
        """On Windows, prefer a sibling `.exe` over `.cmd`/`.bat` shims when present."""
        if os.name == "nt" and os.path.splitext(path_str)[1].lower() in {".cmd", ".bat"}:
            sibling_exe = Path(path_str).with_suffix(".exe")
            if sibling_exe.is_file():
                return str(sibling_exe)
        return path_str

    configured = str(cfg.get("t3_bin") or "").strip()
    if configured:
        expanded = os.path.expandvars(configured)
        p = Path(expanded).expanduser()
        if _is_executable_file(p):
            return _prefer_native_exe(str(p))
        # Allow bare command name in config (e.g. "t3")
        if p.name == expanded:
            found_cfg = shutil.which(expanded)
            if found_cfg:
                return _prefer_native_exe(found_cfg)
    env_bin = (os.environ.get("T3_BIN") or "").strip()
    if env_bin:
        p = Path(os.path.expandvars(env_bin)).expanduser()
        if _is_executable_file(p):
            return _prefer_native_exe(str(p))
    found = shutil.which("t3")
    if found:
        return _prefer_native_exe(found)
    for candidate in _common_t3_bin_candidates():
        if _is_executable_file(candidate):
            return _prefer_native_exe(str(candidate))
    return None


_NPM_CMD_ENTRY_RE = re.compile(
    r'"%dp0%\\([^"\r\n]+\.(?:js|cjs|mjs))"',
    re.IGNORECASE,
)
_CMD_UNSAFE_CHARS_RE = re.compile(r'[\r\n\x00&|<>^%!"]')


def _resolve_npm_cmd_node_argv(bin_str: str) -> list[str] | None:
    """If `bin_str` is a standard npm `.cmd` shim, return `[node_exe, entry_js]` to bypass cmd.exe."""
    try:
        shim_path = Path(bin_str)
        if not shim_path.is_file() or shim_path.stat().st_size > 16384:
            return None
        content = shim_path.read_text(encoding="utf-8", errors="ignore")
    except (OSError, NotImplementedError):
        return None
    m = _NPM_CMD_ENTRY_RE.search(content)
    if not m:
        return None
    entry_rel = m.group(1).replace("\\", os.sep)
    entry_path = (shim_path.parent / entry_rel).resolve(strict=False)
    if not entry_path.is_file():
        return None
    sibling_node = shim_path.parent / "node.exe"
    node_bin = str(sibling_node) if sibling_node.is_file() else shutil.which("node")
    if not node_bin:
        return None
    return [node_bin, str(entry_path)]


def build_cli_command(bin_path: Path | str, args: list[str]) -> list[str]:
    """Build a subprocess argv list safely handling Windows `.cmd`/`.bat` shims without shell injection."""
    bin_str = str(bin_path)
    if os.name == "nt" and os.path.splitext(bin_str)[1].lower() in {".cmd", ".bat"}:
        # 1. Prefer direct node invocation for standard npm `.cmd` shims (no cmd.exe parsing).
        direct = _resolve_npm_cmd_node_argv(bin_str)
        if direct is not None:
            return [*direct, *args]
        # 2. Fallback to cmd.exe only after rejecting shell metacharacters / control chars.
        for item in (bin_str, *args):
            if _CMD_UNSAFE_CHARS_RE.search(item):
                raise ValueError("unsafe_windows_cmd_argument")
        comspec = os.environ.get("COMSPEC") or "cmd.exe"
        return [comspec, "/d", "/c", bin_str, *args]
    return [bin_str, *args]


def subprocess_no_window_kwargs() -> dict[str, Any]:
    """Return extra subprocess kwargs to avoid flashing a console window on Windows."""
    if os.name == "nt":
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        if flags:
            return {"creationflags": flags}
    return {}


def plugin_data_dir() -> Path:
    data_dir = os.environ.get("PLUGIN_DATA", "").strip()
    return Path(data_dir) if data_dir else (PLUGIN_DIR / ".state")


def timer_file_path(conv_id: str, data_dir: Path | None = None) -> Path:
    safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", conv_id or "unknown")
    base = plugin_data_dir() if data_dir is None else data_dir
    return base / "timers" / f"{safe_id}.json"


def intra_turn_state_path(conv_id: str, data_dir: Path | None = None) -> Path:
    safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", conv_id or "unknown")
    base = plugin_data_dir() if data_dir is None else data_dir
    return base / "intra_turn_state" / f"{safe_id}.json"


@contextlib.contextmanager
def _exclusive_file_lock(lock_path: Path, timeout_s: float = 3.0) -> Iterator[None]:
    """Cross-platform advisory exclusive file lock (fcntl on POSIX, non-blocking msvcrt with timeout on Windows)."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    open_flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(str(lock_path), open_flags, 0o600)
    try:
        if os.name == "nt":
            if os.fstat(fd).st_size == 0:
                os.write(fd, b"\0")
            deadline = time.monotonic() + max(0.05, float(timeout_s))
            locked = False
            while True:
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                    locked = True
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"lock_timeout:{lock_path}")
                    time.sleep(0.02)
            try:
                yield
            finally:
                if locked:
                    try:
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                    except OSError:
                        pass
        else:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


@contextlib.contextmanager
def _intra_turn_lock(conv_id: str, data_dir: Path | None = None) -> Iterator[None]:
    lock_path = intra_turn_state_path(conv_id, data_dir).with_suffix(".lock")
    with _exclusive_file_lock(lock_path):
        yield


def load_intra_turn_state(conv_id: str, data_dir: Path | None = None) -> dict[str, Any]:
    if not conv_id:
        return {}
    p = intra_turn_state_path(conv_id, data_dir)
    if not p.is_file():
        return {}
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def save_intra_turn_state(
    conv_id: str,
    state: dict[str, Any],
    data_dir: Path | None = None,
) -> Path:
    p = intra_turn_state_path(conv_id, data_dir)
    with _intra_turn_lock(conv_id, data_dir):
        atomic_write_json(p, state)
    return p


def update_intra_turn_state(
    conv_id: str,
    updater: Any,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    """Atomically read-modify-write per-conversation intra-turn auto-compact state."""
    p = intra_turn_state_path(conv_id, data_dir)
    with _intra_turn_lock(conv_id, data_dir):
        current: dict[str, Any] = {}
        if p.is_file():
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    current = raw
            except Exception:  # noqa: BLE001
                current = {}
        updated = updater(dict(current))
        if not isinstance(updated, dict):
            updated = current
        atomic_write_json(p, updated)
        return updated


def clear_intra_turn_pending(
    conv_id: str,
    data_dir: Path | None = None,
    *,
    preserve_statuses: tuple[str, ...] = (),
    expected_token: str | None = None,
) -> dict[str, Any]:
    """Reset active checkpoint/armed status back to idle while keeping cycle history and idle step watermark."""
    if not conv_id:
        return {}
    p = intra_turn_state_path(conv_id, data_dir)
    if not p.is_file():
        return {}

    def _clear(st: dict[str, Any]) -> dict[str, Any]:
        if expected_token is not None and st.get("armed_token") != expected_token:
            return st
        if st.get("status") in preserve_statuses:
            return st
        st["status"] = "idle"
        st.pop("requested_at", None)
        st.pop("requested_tokens", None)
        st.pop("requested_step_index", None)
        st.pop("hard_denies", None)
        st.pop("armed_token", None)
        st.pop("drain_requested", None)
        st.pop("last_defer_reason", None)
        st.pop("last_defer_step_index", None)
        return st

    return update_intra_turn_state(conv_id, _clear, data_dir=data_dir)


def record_last_idle_step_index(
    conv_id: str,
    step_index: int | None,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    """Persist the highest transcript step index observed when a turn ended cleanly."""
    if not conv_id or not isinstance(step_index, int):
        return {}

    def _update(st: dict[str, Any]) -> dict[str, Any]:
        prev = st.get("last_idle_step_index")
        if not isinstance(prev, int) or step_index > prev:
            st["last_idle_step_index"] = step_index
        if "status" not in st:
            st["status"] = "idle"
        return st

    return update_intra_turn_state(conv_id, _update, data_dir=data_dir)


def inspect_compaction_progress(
    transcript_path: str,
    after_step_index: int | None,
    cfg: dict[str, Any],
) -> dict[str, Any]:
    """Check whether compaction completed cleanly after `after_step_index` without human takeover."""
    p = Path(transcript_path).expanduser()
    if not p.is_file():
        return {"compacted": False, "human_interrupted": False}
    steps = _read_tail_steps(p, SMALL_TAIL_BYTES)
    if after_step_index is not None:
        found_anchor = any(st.get("step_index") == after_step_index for st in steps)
        if not found_anchor and p.stat().st_size > SMALL_TAIL_BYTES:
            steps = _read_tail_steps(p, LARGE_TAIL_BYTES)

    compacted = False
    human_interrupted = False
    for st in steps:
        idx = st.get("step_index")
        if after_step_index is not None and isinstance(idx, int) and idx <= after_step_index:
            continue
        st_type = str(st.get("type") or "")
        st_type_u = st_type.upper()
        st_status = str(st.get("status") or "").upper()
        st_source = str(st.get("source") or "")
        if (
            st_type_u == "CHECKPOINT"
            or "COMPACT" in st_type_u
            or st.get("isCompactSummary") is True
        ):
            if st_status in ("", "DONE", "COMPLETED"):
                compacted = True
        if st_type == "USER_INPUT" and st_source == "USER_EXPLICIT":
            text = extract_user_text(str(st.get("content") or ""))
            if text and not is_exempt_command(text, cfg):
                human_interrupted = True
    return {"compacted": compacted, "human_interrupted": human_interrupted}


@contextlib.contextmanager
def _timer_lock(conv_id: str, data_dir: Path | None = None) -> Iterator[None]:
    lock_path = timer_file_path(conv_id, data_dir).with_suffix(".lock")
    with _exclusive_file_lock(lock_path):
        yield


def write_armed_timer(
    conv_id: str,
    spec: dict[str, Any],
    data_dir: Path | None = None,
) -> Path:
    tpath = timer_file_path(conv_id, data_dir)
    with _timer_lock(conv_id, data_dir):
        atomic_write_json(tpath, spec)
    return tpath


def clear_armed_timer(
    conv_id: str,
    data_dir: Path | None = None,
    *,
    expected_token: str | None = None,
) -> bool:
    if not conv_id:
        return False
    try:
        p = timer_file_path(conv_id, data_dir)
        with _timer_lock(conv_id, data_dir):
            if not p.exists():
                return False
            if expected_token is not None:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if not isinstance(raw, dict) or raw.get("arm_token") != expected_token:
                    return False
            p.unlink()
            return True
    except Exception:  # noqa: BLE001
        return False


def atomic_write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    try:
        for attempt in range(4):
            try:
                os.replace(tmp, path)
                return
            except PermissionError:
                if os.name != "nt" or attempt == 3:
                    raise
                time.sleep(0.02 * (attempt + 1))
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def append_log(message: str, data_dir: Path | None = None) -> None:
    try:
        base = plugin_data_dir() if data_dir is None else data_dir
        base.mkdir(parents=True, exist_ok=True)
        log_path = base / "pre_compact.log"
        # Cap log growth around 512 KB.
        if log_path.is_file() and log_path.stat().st_size > 512 * 1024:
            tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-400:]
            log_path.write_text("\n".join(tail) + "\n", encoding="utf-8")
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with log_path.open("a", encoding="utf-8") as f:
            f.write(f"[{ts}] {message}\n")
    except Exception:  # noqa: BLE001
        pass


def extract_user_text(raw_input: str) -> str:
    text = (raw_input or "").strip()
    if not text:
        return ""
    m_inner = USER_REQUEST_INNER_RE.search(text)
    if m_inner:
        return m_inner.group(1).strip()
    m_outer = USER_REQUEST_OUTER_RE.search(text)
    if m_outer:
        text = m_outer.group(1)
    text = WRAPPER_BLOCKS_RE.sub("", text)
    return text.strip()


def is_exempt_command(user_text: str, cfg: dict[str, Any]) -> bool:
    if not user_text:
        return True
    lowered = user_text.lower()
    for cmd in cfg["exempt_commands"]:
        cmd_l = cmd.lower()
        if lowered == cmd_l or lowered.startswith(cmd_l + " ") or lowered.startswith(cmd_l + "\n"):
            return True
    return False


def is_force_prefixed(user_text: str, cfg: dict[str, Any]) -> bool:
    if not user_text:
        return False
    lowered = user_text.lower()
    for prefix in cfg["force_prefixes"]:
        pref_l = prefix.lower()
        if (
            lowered == pref_l
            or lowered.startswith(pref_l + " ")
            or lowered.startswith(pref_l + ":")
            or lowered.startswith(pref_l + "：")
            or lowered.startswith(pref_l + "\n")
        ):
            return True
    return False


def is_exempt_or_forced(user_text: str, cfg: dict[str, Any]) -> bool:
    return is_exempt_command(user_text, cfg) or is_force_prefixed(user_text, cfg)


def parse_iso_timestamp(ts: Any) -> float | None:
    if not isinstance(ts, str) or not ts.strip():
        return None
    s = ts.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def _read_tail_steps(path: Path, max_bytes: int) -> list[dict[str, Any]]:
    size = path.stat().st_size
    start = max(0, size - max_bytes)
    with path.open("rb") as f:
        if start > 0:
            f.seek(start)
        data = f.read()
    lines = data.decode("utf-8", errors="replace").splitlines()
    if start > 0 and lines:
        lines = lines[1:]
    steps: list[dict[str, Any]] = []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
            if isinstance(obj, dict):
                steps.append(obj)
        except Exception:  # noqa: BLE001
            continue
    return steps


def _find_last_planner_with_usage(steps: list[dict[str, Any]]) -> int | None:
    for idx in range(len(steps) - 1, -1, -1):
        st = steps[idx]
        if st.get("type") == "PLANNER_RESPONSE":
            inp = int(st.get("input_tokens") or 0)
            cached = int(st.get("cache_read_tokens") or 0)
            if inp + cached > 0:
                return idx
    return None


def read_codex_session_meta(transcript_path: str) -> dict[str, Any]:
    """Read the `session_meta` header from the beginning of a Codex rollout JSONL."""
    p = Path(transcript_path).expanduser()
    if not p.is_file():
        return {}
    max_line_bytes = 2 * 1024 * 1024
    try:
        with p.open("rb") as f:
            for _ in range(12):
                raw_line = f.readline(max_line_bytes)
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                if isinstance(obj, dict) and obj.get("type") == "session_meta":
                    payload = obj.get("payload")
                    if isinstance(payload, dict):
                        return payload
    except Exception:  # noqa: BLE001
        pass
    return {}


def _codex_usage_signature(info: dict[str, Any]) -> tuple[int, int, int, int] | None:
    last_usage = info.get("last_token_usage")
    if not isinstance(last_usage, dict):
        return None
    last_in = int(last_usage.get("input_tokens") or 0)
    last_out = int(last_usage.get("output_tokens") or 0)
    if last_in <= 0:
        return None
    total_usage = info.get("total_token_usage") if isinstance(info.get("total_token_usage"), dict) else {}
    tot_in = int(total_usage.get("input_tokens") or 0)
    tot_out = int(total_usage.get("output_tokens") or 0)
    if tot_in > 0 or tot_out > 0:
        return (tot_in, tot_out, last_in, last_out)
    return (0, 0, last_in, last_out)


def _find_last_codex_token_count(steps: list[dict[str, Any]]) -> tuple[int, int, bool] | None:
    """Return `(anchor_idx, last_idx, anchor_bounded)` for the latest distinct model usage.

    Codex re-emits `token_count` on rate-limit refreshes with unchanged usage (even
    after a `compacted` record or `user_message`). Anchoring idle time to `anchor_idx`
    (the earliest emission of that exact usage signature) prevents later rate-limit
    refreshes from resetting the idle clock or hiding an intervening compaction.
    `anchor_bounded` is True only when an earlier distinct usage signature was
    observed within `steps`, signalling that no larger scan is needed.
    """
    last_idx: int | None = None
    last_sig: tuple[int, int, int, int] | None = None
    for idx in range(len(steps) - 1, -1, -1):
        st = steps[idx]
        if st.get("type") != "event_msg":
            continue
        payload = st.get("payload")
        if not isinstance(payload, dict) or payload.get("type") != "token_count":
            continue
        info = payload.get("info")
        if not isinstance(info, dict):
            continue
        sig = _codex_usage_signature(info)
        if sig is None:
            continue
        last_idx = idx
        last_sig = sig
        break

    if last_idx is None or last_sig is None:
        return None

    anchor_idx = last_idx
    anchor_bounded = False
    for idx in range(last_idx - 1, -1, -1):
        st = steps[idx]
        if st.get("type") != "event_msg":
            continue
        payload = st.get("payload")
        if not isinstance(payload, dict):
            continue
        if str(payload.get("type") or "").lower() != "token_count":
            continue
        info = payload.get("info")
        if not isinstance(info, dict):
            continue
        sig = _codex_usage_signature(info)
        if sig == last_sig:
            anchor_idx = idx
        elif sig is not None:
            anchor_bounded = True
            break

    return anchor_idx, last_idx, anchor_bounded


def _read_codex_key_events(path: Path) -> list[dict[str, Any]]:
    """Fast streaming scan of a full Codex rollout keeping only token_count, compacted, and user_message events."""
    steps: list[dict[str, Any]] = []
    markers = (b'"token_count"', b'"compacted"', b'"user_message"', b"compact")
    try:
        with path.open("rb") as f:
            for raw in f:
                if not any(m in raw for m in markers):
                    continue
                try:
                    obj = json.loads(raw.decode("utf-8", errors="replace"))
                except Exception:  # noqa: BLE001
                    continue
                if isinstance(obj, dict):
                    steps.append(obj)
    except OSError:
        return []
    return steps


def inspect_codex_transcript(transcript_path: str) -> dict[str, Any] | None:
    """Inspect a Codex rollout JSONL file and return normalized transcript state."""
    p = Path(transcript_path).expanduser()
    if not p.is_file():
        return None

    file_size = p.stat().st_size
    steps = _read_tail_steps(p, SMALL_TAIL_BYTES)
    found = _find_last_codex_token_count(steps)
    if (found is None or not found[2]) and file_size > SMALL_TAIL_BYTES:
        steps = _read_tail_steps(p, LARGE_TAIL_BYTES)
        found = _find_last_codex_token_count(steps)
    if (found is None or not found[2]) and file_size > LARGE_TAIL_BYTES:
        steps = _read_codex_key_events(p)
        found = _find_last_codex_token_count(steps)
    if found is None:
        return None

    anchor_idx, last_idx, _ = found
    tc_event = steps[anchor_idx]
    ts_raw = tc_event.get("timestamp")
    last_ts = parse_iso_timestamp(ts_raw)
    if last_ts is None:
        return None

    info = tc_event["payload"]["info"]
    last_usage = info["last_token_usage"]
    total_usage = info.get("total_token_usage") if isinstance(info.get("total_token_usage"), dict) else {}

    # In Codex rollout JSONL, `input_tokens` already includes `cached_input_tokens`.
    input_tokens = int(last_usage.get("input_tokens") or 0)
    output_tokens = int(last_usage.get("output_tokens") or 0)
    total_tokens = int(last_usage.get("total_tokens") or 0)
    context_tokens = max(input_tokens + output_tokens, total_tokens)

    tot_in = int(total_usage.get("input_tokens") or 0)
    tot_out = int(total_usage.get("output_tokens") or 0)
    step_anchor = f"{ts_raw}:{tot_in}:{tot_out}"

    # Check events after `anchor_idx` (note: rate-limit refreshes between anchor_idx and
    # last_idx carry no user_message/compacted because `_find_last_codex_token_count`
    # stops walking back across those boundaries).
    trailing = steps[anchor_idx + 1 :]
    has_explicit_user = False
    compacted_after = False
    last_user_content = ""
    for st in trailing:
        st_type = str(st.get("type") or "")
        st_type_l = st_type.lower()
        payload = st.get("payload")
        if st_type_l == "compacted":
            compacted_after = True
            continue
        if st_type == "event_msg" and isinstance(payload, dict):
            pt = str(payload.get("type") or "").lower()
            if "compact" in pt:
                compacted_after = True
            elif pt == "user_message":
                has_explicit_user = True
                last_user_content = str(payload.get("message") or payload.get("text") or "")

    return {
        "has_explicit_user_after_planner": has_explicit_user,
        "compacted_after_planner": compacted_after,
        "context_tokens": context_tokens,
        "last_planner_ts": last_ts,
        "last_planner_step_index": step_anchor,
        "last_planner_content": "",
        "last_user_content": last_user_content,
    }


def _decode_tool_arg(raw: Any) -> Any:
    if not isinstance(raw, str):
        return raw
    s = raw.strip()
    if not s:
        return ""
    try:
        return json.loads(s)
    except Exception:  # noqa: BLE001
        return s.strip('"\'')


def _strip_step_headers(content: str) -> str:
    return AGY_STEP_HEADER_RE.sub("", content or "", count=1).strip()


def _classify_bg_task_from_tool_calls(
    task_desc: str,
    tool_calls: list[dict[str, Any]],
) -> dict[str, Any]:
    """Infer daemon/timer/cron metadata for a newly started Antigravity background task."""
    desc = (task_desc or "").strip()
    is_timer = desc.startswith("Timer:")
    is_cron = desc.startswith("Cron:")
    meta: dict[str, Any] = {
        "is_daemon": False,
        "is_timer": is_timer,
        "is_cron": is_cron,
        "timer_condition": "never",
    }
    if not tool_calls:
        return meta

    if is_timer or is_cron:
        sched_calls = [tc for tc in tool_calls if isinstance(tc, dict) and tc.get("name") == "schedule"]
        matched: dict[str, Any] | None = None
        if len(sched_calls) == 1:
            matched = sched_calls[0]
        elif len(sched_calls) > 1:
            for tc in sched_calls:
                args = tc.get("args") if isinstance(tc.get("args"), dict) else {}
                prompt = str(_decode_tool_arg(args.get("Prompt")) or "")
                if prompt and prompt[:40] in desc:
                    matched = tc
                    break
        if matched is not None:
            args = matched.get("args") if isinstance(matched.get("args"), dict) else {}
            is_daemon = str(_decode_tool_arg(args.get("IsDaemon"))).strip().lower() == "true"
            cond_raw = str(_decode_tool_arg(args.get("TimerCondition")) or "").strip()
            meta["is_daemon"] = is_daemon
            meta["timer_condition"] = cond_raw.lower() if cond_raw.lower() in ("any", "never") else (cond_raw or "never")
            if _decode_tool_arg(args.get("CronExpression")):
                meta["is_cron"] = True
                meta["is_timer"] = False
        return meta

    cmd_calls = [tc for tc in tool_calls if isinstance(tc, dict) and tc.get("name") == "run_command"]
    matched_cmd: dict[str, Any] | None = None
    if len(cmd_calls) == 1:
        matched_cmd = cmd_calls[0]
    elif len(cmd_calls) > 1 and desc:
        matches = []
        for tc in cmd_calls:
            args = tc.get("args") if isinstance(tc.get("args"), dict) else {}
            cmd_line = str(_decode_tool_arg(args.get("CommandLine")) or "").strip()
            if cmd_line and (desc.startswith(cmd_line[:40]) or cmd_line.startswith(desc[:40])):
                matches.append(tc)
        if len(matches) == 1:
            matched_cmd = matches[0]
    if matched_cmd is not None:
        args = matched_cmd.get("args") if isinstance(matched_cmd.get("args"), dict) else {}
        if str(_decode_tool_arg(args.get("IsDaemon"))).strip().lower() == "true":
            meta["is_daemon"] = True
    return meta


def count_active_background_work(
    steps: list[dict[str, Any]],
    *,
    after_step_index: int | None = None,
) -> dict[str, Any]:
    """Track still-running non-daemon Antigravity background tasks and native subagents."""
    start_pos = 0
    for idx, st in enumerate(steps):
        st_type_u = str(st.get("type") or "").upper()
        if (
            "COMPACT" in st_type_u
            or st_type_u == "CHECKPOINT"
            or st.get("isCompactSummary") is True
        ):
            start_pos = idx + 1

    active_tasks: dict[str, dict[str, Any]] = {}
    active_subagents: set[str] = set()
    known_subagents: set[str] = set()
    last_planner_tool_calls: list[dict[str, Any]] = []

    for st in steps[start_pos:]:
        st_idx = st.get("step_index")
        if after_step_index is not None and isinstance(st_idx, int) and st_idx <= after_step_index:
            continue

        st_type = str(st.get("type") or "")
        st_status = str(st.get("status") or "").upper()
        content = str(st.get("content") or "")

        if st_type == "PLANNER_RESPONSE":
            raw_tcs = st.get("tool_calls")
            last_planner_tool_calls = [tc for tc in raw_tcs if isinstance(tc, dict)] if isinstance(raw_tcs, list) else []
            for tc in last_planner_tool_calls:
                if tc.get("name") == "send_message":
                    args = tc.get("args") if isinstance(tc.get("args"), dict) else {}
                    recip = str(_decode_tool_arg(args.get("Recipient")) or "").strip()
                    if recip and recip in known_subagents:
                        active_subagents.add(recip)
            continue

        if st_type == "SYSTEM_MESSAGE":
            m_sender = AGY_SYSMSG_SENDER_RE.search(content)
            sender = m_sender.group(1) if m_sender else ""
            if sender and sender in active_tasks:
                is_progress = "Background command is still running after " in content
                if not is_progress:
                    meta = active_tasks[sender]
                    low = content.lower()
                    is_explicit_end = any(
                        tok in low for tok in ("finished with result", "was canceled", "was cancelled")
                    )
                    if not meta.get("is_cron") or is_explicit_end:
                        active_tasks.pop(sender, None)
            if sender:
                for tid, meta in list(active_tasks.items()):
                    if not meta.get("is_timer"):
                        continue
                    cond = meta.get("timer_condition")
                    if cond == "any" or (cond and cond != "never" and cond == sender):
                        active_tasks.pop(tid, None)
            if sender and sender in active_subagents:
                active_subagents.discard(sender)
            if "[Notice] All your subagents" in content:
                active_subagents.clear()
            continue

        if st_type != "GENERIC":
            continue

        # 1. Background task started (only real RUNNING steps without Completed At before start marker)
        if st_status == "RUNNING":
            m_start = AGY_BG_TASK_START_RE.search(content)
            if m_start:
                tid = m_start.group(1).strip()
                m_desc = AGY_BG_TASK_DESC_RE.search(content)
                desc = m_desc.group(1) if m_desc else ""
                meta = _classify_bg_task_from_tool_calls(desc, last_planner_tool_calls)
                if not meta["is_daemon"]:
                    active_tasks[tid] = meta
                continue

        # Command stdout can quote task metadata. In a mixed batch the
        # transcript does not reliably identify which call produced the text.
        if any(tc.get("name") == "run_command" for tc in last_planner_tool_calls):
            continue
        body = _strip_step_headers(content)

        # 2. Native subagent created
        if body.startswith("Created the following subagent:"):
            m_sub = AGY_SUBAGENT_CREATED_RE.search(body)
            if m_sub:
                sub_id = m_sub.group(1).strip()
                if sub_id:
                    active_subagents.add(sub_id)
                    known_subagents.add(sub_id)
            continue

        # 3. Task explicitly killed / already finished / status check
        if m_closed := AGY_TASK_CLOSED_RE.match(body):
            tid = (m_closed.group(1) or m_closed.group(2) or "").strip()
            if tid:
                active_tasks.pop(tid, None)

        m_stat = AGY_TASK_STATUS_RE.match(body)
        if m_stat:
            tid, t_state = m_stat.group(1).strip(), m_stat.group(2).upper()
            if t_state != "RUNNING":
                active_tasks.pop(tid, None)

        # 4. manage_task(Action="list") authoritative snapshot
        if body.startswith("[") and any(
            tc.get("name") == "manage_task"
            and isinstance(tc.get("args"), dict)
            and _decode_tool_arg(tc["args"].get("Action")) == "list"
            for tc in last_planner_tool_calls
        ):
            try:
                parsed = json.loads(body)
                if isinstance(parsed, list) and all(
                    isinstance(item, dict) and "taskId" in item for item in parsed
                ):
                    live_ids = {
                        str(item["taskId"]).strip()
                        for item in parsed
                        if str(item.get("status") or "RUNNING").upper() == "RUNNING"
                    }
                    for tid in list(active_tasks):
                        if tid not in live_ids:
                            active_tasks.pop(tid, None)
            except Exception:  # noqa: BLE001
                pass

        # 5. manage_subagents(kill / kill_all)
        if active_subagents and any(
            tc.get("name") == "manage_subagents" for tc in last_planner_tool_calls
        ):
            low_body = body.lower()
            if "killed all" in low_body or "terminated all" in low_body or "all subagents" in low_body:
                active_subagents.clear()
            else:
                for sub_id in list(active_subagents):
                    if sub_id in body and any(w in low_body for w in ("kill", "terminat", "cancel")):
                        active_subagents.discard(sub_id)

    return {
        "active_background_tasks": len(active_tasks),
        "active_background_task_ids": sorted(active_tasks.keys()),
        "active_native_subagents": len(active_subagents),
        "active_native_subagent_ids": sorted(active_subagents),
    }


def inspect_transcript(
    transcript_path: str,
    *,
    provider: str = "antigravity",
    after_step_index: int | None = None,
    background_threshold: int | None = None,
) -> dict[str, Any] | None:
    if provider == "codex":
        return inspect_codex_transcript(transcript_path)

    p = Path(transcript_path).expanduser()
    if not p.is_file():
        return None

    steps = _read_tail_steps(p, SMALL_TAIL_BYTES)
    planner_idx = _find_last_planner_with_usage(steps)
    if planner_idx is None and p.stat().st_size > SMALL_TAIL_BYTES:
        steps = _read_tail_steps(p, LARGE_TAIL_BYTES)
        planner_idx = _find_last_planner_with_usage(steps)

    if planner_idx is None:
        return None

    planner = steps[planner_idx]
    last_ts = parse_iso_timestamp(planner.get("created_at"))
    if last_ts is None:
        return None

    input_tokens = int(planner.get("input_tokens") or 0)
    cache_read_tokens = int(planner.get("cache_read_tokens") or 0)
    output_tokens = int(planner.get("output_tokens") or 0)
    context_tokens = input_tokens + cache_read_tokens + output_tokens
    step_index = planner.get("step_index")
    int_indices = [st.get("step_index") for st in steps if isinstance(st.get("step_index"), int)]
    max_step_index = max(int_indices) if int_indices else (step_index if isinstance(step_index, int) else None)

    trailing = steps[planner_idx + 1 :]
    has_explicit_user = False
    compacted_after = False
    last_user_content = ""
    for st in trailing:
        st_type = str(st.get("type") or "")
        st_type_u = st_type.upper()
        st_source = str(st.get("source") or "")
        if (
            "COMPACT" in st_type_u
            or st_type_u == "CHECKPOINT"
            or st.get("isCompactSummary") is True
        ):
            compacted_after = True
        if st_type == "USER_INPUT" and st_source == "USER_EXPLICIT":
            has_explicit_user = True
            last_user_content = str(st.get("content") or "")

    # A long tool result can push a still-running task outside the planner tail.
    # Only expand the read when a hook could actually request a checkpoint.
    bg_steps = steps
    if (
        background_threshold is not None and context_tokens >= background_threshold
        and p.stat().st_size > SMALL_TAIL_BYTES
        and (after_step_index is None or not int_indices or min(int_indices) > after_step_index + 1)
    ):
        bg_steps = _read_tail_steps(p, LARGE_TAIL_BYTES)
    bg_work = count_active_background_work(bg_steps, after_step_index=after_step_index)

    return {
        "has_explicit_user_after_planner": has_explicit_user,
        "compacted_after_planner": compacted_after,
        "context_tokens": context_tokens,
        "last_planner_ts": last_ts,
        "last_planner_step_index": step_index,
        "max_step_index": max_step_index,
        "last_planner_content": str(planner.get("content") or ""),
        "last_user_content": last_user_content,
        "active_background_tasks": bg_work["active_background_tasks"],
        "active_background_task_ids": bg_work["active_background_task_ids"],
        "active_native_subagents": bg_work["active_native_subagents"],
        "active_native_subagent_ids": bg_work["active_native_subagent_ids"],
    }


def _query_next_fresh_scheduled_run_ts_conn(
    con: sqlite3.Connection,
    thread_id: str,
    *,
    after_ts: float | None = None,
) -> float | None:
    if not thread_id:
        return None
    try:
        rows = con.execute(
            """
            SELECT next_run_at
            FROM scheduled_tasks
            WHERE thread_id = ?
              AND enabled = 1
              AND thread_mode = 'fresh_session'
              AND next_run_at IS NOT NULL
            """,
            (thread_id,),
        ).fetchall()
    except sqlite3.OperationalError:
        return None
    candidates: list[float] = []
    for (raw_ts,) in rows:
        ts = parse_iso_timestamp(raw_ts)
        if ts is None:
            continue
        if after_ts is not None and ts <= after_ts:
            continue
        candidates.append(ts)
    return min(candidates) if candidates else None


def _sqlite_readonly_uri(db_path: Path) -> str:
    """Build a read-only SQLite file URI compatible with Linux, macOS, and Windows (including UNC)."""
    uri = db_path.expanduser().resolve().as_uri()
    # Standard SQLite rejects `file://server/share/...` (non-empty authority); UNC needs `file:////server/share/...`.
    if uri.startswith("file://") and not uri.startswith("file:///"):
        uri = "file:////" + uri[len("file://"):]
    return uri + "?mode=ro"


def _connect_readonly_sqlite(db_path: Path) -> sqlite3.Connection:
    """Open `db_path` in read-only URI mode safely across Linux, macOS, and Windows."""
    con = sqlite3.connect(_sqlite_readonly_uri(db_path), uri=True)
    con.execute("PRAGMA busy_timeout = 2000")
    return con


def query_next_fresh_scheduled_run_ts(
    db_path: Path,
    thread_id: str,
    *,
    after_ts: float | None = None,
) -> float | None:
    """Return earliest upcoming `next_run_at` timestamp for enabled `fresh_session` tasks on `thread_id`."""
    if not thread_id or not db_path.is_file():
        return None
    con: sqlite3.Connection | None = None
    try:
        con = _connect_readonly_sqlite(db_path)
        return _query_next_fresh_scheduled_run_ts_conn(con, thread_id, after_ts=after_ts)
    except Exception:  # noqa: BLE001
        return None
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def inspect_t3_thread(
    db_path: Path,
    conversation_id: str,
    *,
    now_ts: float | None = None,
    driver: str = "antigravity",
) -> dict[str, Any] | None:
    """Read-only lookup of a T3 provider thread (`antigravity` or `codex`) by native ID.

    Returns dict describing thread eligibility and live state, or None if not found.
    """
    if not conversation_id or not db_path.is_file():
        return None

    now = time.time() if now_ts is None else now_ts
    con: sqlite3.Connection | None = None
    try:
        con = _connect_readonly_sqlite(db_path)

        pt_rows = con.execute(
            """
            SELECT provider_thread_id, thread_id, owner_node_id, first_run_ordinal, last_run_ordinal, payload_json
            FROM orchestration_v2_projection_provider_threads
            WHERE driver = ? AND payload_json LIKE ?
            ORDER BY (last_run_ordinal IS NULL) ASC, updated_at DESC
            LIMIT 8
            """,
            (driver, f"%{conversation_id}%"),
        ).fetchall()

        matched_pt = None
        for pt_id, tid, owner_node_id, first_ord, last_ord, pj in pt_rows:
            try:
                pt_obj = json.loads(pj)
            except Exception:  # noqa: BLE001
                continue
            native_ref = pt_obj.get("nativeThreadRef") or {}
            if native_ref.get("nativeId") == conversation_id:
                matched_pt = (pt_id, tid, owner_node_id, first_ord, last_ord, pt_obj)
                break

        if matched_pt is None:
            return None

        provider_thread_id, thread_id, _owner_node_id, matched_first_ord, last_run_ordinal, _pt_obj = matched_pt

        t_row = con.execute(
            """
            SELECT default_provider, active_provider_thread_id, archived_at, deleted_at, payload_json
            FROM orchestration_v2_projection_threads
            WHERE thread_id = ?
            """,
            (thread_id,),
        ).fetchone()
        if t_row is None:
            return None

        default_provider, active_pt_id, archived_at, deleted_at, t_pj = t_row
        t_obj = json.loads(t_pj) if t_pj else {}
        lineage = t_obj.get("lineage") or {}
        is_subagent = lineage.get("relationshipToParent") == "subagent"
        is_settled = t_obj.get("settledAt") is not None or t_obj.get("settledOverride") == "settled"
        snoozed_until_ts = parse_iso_timestamp(t_obj.get("snoozedUntil"))
        is_snoozed = snoozed_until_ts is not None and snoozed_until_ts > now

        all_pt_rows = con.execute(
            """
            SELECT provider_thread_id, owner_node_id, first_run_ordinal, last_run_ordinal
            FROM orchestration_v2_projection_provider_threads
            WHERE thread_id = ?
            """,
            (thread_id,),
        ).fetchall()

        run_rows = con.execute(
            """
            SELECT run_id, ordinal, status, provider_thread_id, requested_at, completed_at, payload_json
            FROM orchestration_v2_projection_runs
            WHERE thread_id = ?
            ORDER BY ordinal DESC
            """,
            (thread_id,),
        ).fetchall()

        user_msg_rows = con.execute(
            """
            SELECT message_id, run_id, created_at, search_text, payload_json
            FROM orchestration_v2_projection_messages
            WHERE thread_id = ? AND role = 'user'
            ORDER BY created_at ASC
            """,
            (thread_id,),
        ).fetchall()

        def _parse_user_msg(row: tuple[Any, ...]) -> dict[str, Any]:
            msg_id, r_id, created_at, search_text, pj = row
            obj: dict[str, Any] = {}
            if pj:
                try:
                    parsed = json.loads(pj)
                    if isinstance(parsed, dict):
                        obj = parsed
                except Exception:  # noqa: BLE001
                    pass
            text = str(search_text or obj.get("text") or "").strip()
            # T3 can persist a server-dispatched CCG command as createdBy=user.
            ccg_compact = (
                obj.get("creationSource") == "server"
                and text == "/compact"
                and not obj.get("attachments")
                and re.fullmatch(rf"ccg-idle-compact:{re.escape(thread_id)}:[0-9a-f]{{12}}", str(msg_id))
                is not None
            )
            trigger = "user"
            if obj.get("scheduledTaskId"):
                trigger = "scheduled_task"
            elif obj.get("delegatedCompletion") is not None:
                trigger = "delegated_completion"
            elif obj.get("notification") is not None:
                trigger = "notification"
            elif ccg_compact or obj.get("idleCompaction") is not None or (
                obj.get("createdBy") == "agent"
                and obj.get("creationSource") == "server"
                and text.lower() == "/compact"
                and not obj.get("attachments")
            ):
                trigger = "idle_compaction"
            elif (
                obj.get("creationSource") == "server"
                and not obj.get("attachments")
                and re.fullmatch(rf"ccg-auto-resume:{re.escape(thread_id)}:[0-9a-f]{{12}}", str(msg_id))
            ):
                trigger = "auto_resume"
            elif obj.get("createdBy") not in (None, "", "user"):
                trigger = "automated"
            return {
                "message_id": msg_id,
                "run_id": r_id,
                "created_at": created_at,
                "text": text,
                "scheduled_task_id": obj.get("scheduledTaskId"),
                "trigger": trigger,
                "is_automated": trigger != "user",
            }

        user_msgs = [_parse_user_msg(r) for r in user_msg_rows]
        msg_by_id: dict[str, dict[str, Any]] = {}
        first_msg_by_run: dict[str, dict[str, Any]] = {}
        last_msg_by_run: dict[str, dict[str, Any]] = {}
        msgs_by_run: dict[str, list[dict[str, Any]]] = {}
        for m in user_msgs:
            if m["message_id"]:
                msg_by_id[str(m["message_id"])] = m
            if m["run_id"]:
                rid = str(m["run_id"])
                if rid not in first_msg_by_run:
                    first_msg_by_run[rid] = m
                last_msg_by_run[rid] = m
                msgs_by_run.setdefault(rid, []).append(m)

        runs_parsed: list[dict[str, Any]] = []
        runs_by_pt: dict[str, list[dict[str, Any]]] = {}
        for run_id, ordinal, status, r_pt_id, r_req_at, r_comp_at, r_pj in run_rows:
            r_obj: dict[str, Any] = {}
            if r_pj:
                try:
                    parsed = json.loads(r_pj)
                    if isinstance(parsed, dict):
                        r_obj = parsed
                except Exception:  # noqa: BLE001
                    pass
            rid_str = str(run_id)
            run_msgs = list(msgs_by_run.get(rid_str, []))
            u_msg = first_msg_by_run.get(rid_str)
            if r_obj.get("userMessageId"):
                linked_msg = msg_by_id.get(str(r_obj["userMessageId"]))
                if linked_msg is not None:
                    if u_msg is None:
                        u_msg = linked_msg
                    if all(m.get("message_id") != linked_msg.get("message_id") for m in run_msgs):
                        run_msgs.insert(0, linked_msg)
            fresh_context = r_obj.get("freshContext") is True
            is_sched_fresh = fresh_context and bool(u_msg and u_msg.get("scheduled_task_id"))
            cancelled_before_start = (
                status in ("cancelled", "interrupted", "failed")
                and not r_obj.get("startedAt")
            )
            effective_user_msg = last_msg_by_run.get(rid_str) or u_msg
            has_human_msg = any(not m["is_automated"] for m in run_msgs)
            human_msg_ts_list = [
                ts
                for m in run_msgs
                if not m["is_automated"]
                for ts in (parse_iso_timestamp(m.get("created_at")),)
                if ts is not None
            ]
            human_msg_created_ts = max(human_msg_ts_list) if human_msg_ts_list else None
            completed_at_ts = parse_iso_timestamp(
                r_comp_at
                or r_obj.get("completedAt")
                or r_obj.get("startedAt")
                or r_req_at
                or r_obj.get("requestedAt")
                or (effective_user_msg.get("created_at") if effective_user_msg else None)
            )
            human_activity_candidates = [
                ts for ts in (completed_at_ts, human_msg_created_ts) if ts is not None
            ]
            human_activity_ts = (
                max(human_activity_candidates) if human_activity_candidates else None
            )
            entry = {
                "run_id": run_id,
                "ordinal": ordinal,
                "status": status,
                "provider_thread_id": r_pt_id,
                "fresh_context": fresh_context,
                "is_scheduled_fresh": is_sched_fresh,
                "cancelled_before_start": cancelled_before_start,
                "withdrawn_queue": (
                    status == "cancelled" and "startedAt" in r_obj and r_obj["startedAt"] is None
                ),
                "completed_at_ts": completed_at_ts,
                "message_id": r_obj.get("userMessageId") or (u_msg or {}).get("message_id"),
                "has_any_msg": bool(run_msgs),
                "has_human_msg": has_human_msg,
                "human_activity_ts": human_activity_ts,
                "user_msg": effective_user_msg,
            }
            runs_parsed.append(entry)
            if r_pt_id:
                runs_by_pt.setdefault(str(r_pt_id), []).append(entry)

        # Mirror T3's contextBoundaryOrdinal + conversationProviderThread semantics:
        # fresh-session scheduled runs start side conversations while the thread's
        # primary conversation continues past them.
        context_boundary = 0
        for r in runs_parsed:
            if (
                r["fresh_context"]
                and r["status"] != "queued"
                and not r["cancelled_before_start"]
                and not r["is_scheduled_fresh"]
                and isinstance(r["ordinal"], int)
                and r["ordinal"] > context_boundary
            ):
                context_boundary = r["ordinal"]

        def _started_by_scheduled_fresh_run(pt_id: str, first_ord: Any) -> bool:
            pt_run_list = runs_by_pt.get(pt_id) or []
            if not pt_run_list:
                return False
            if first_ord is not None:
                for r in pt_run_list:
                    if r["ordinal"] == first_ord:
                        return bool(r["is_scheduled_fresh"])
            earliest = pt_run_list[-1]
            return bool(earliest["is_scheduled_fresh"])

        def _predates_boundary(first_ord: Any) -> bool:
            return context_boundary > 0 and (first_ord is None or first_ord < context_boundary)

        pt_meta_by_id = {
            pt_id: (owner_node_id, first_ord, last_ord)
            for pt_id, owner_node_id, first_ord, last_ord in all_pt_rows
        }
        is_scheduled_fresh_session = _started_by_scheduled_fresh_run(
            provider_thread_id, matched_first_ord
        )

        conversation_pt_id = active_pt_id
        if active_pt_id and active_pt_id in pt_meta_by_id:
            _a_owner, a_first, _a_last = pt_meta_by_id[active_pt_id]
            if _started_by_scheduled_fresh_run(active_pt_id, a_first) or _predates_boundary(a_first):
                candidates = [
                    (last_ord or 0, pt_id)
                    for pt_id, owner_node_id, first_ord, last_ord in all_pt_rows
                    if owner_node_id is None
                    and last_ord is not None
                    and not _predates_boundary(first_ord)
                    and not _started_by_scheduled_fresh_run(pt_id, first_ord)
                ]
                if candidates:
                    candidates.sort(key=lambda x: x[0], reverse=True)
                    conversation_pt_id = candidates[0][1]

        is_conversation_provider_thread = (
            conversation_pt_id == provider_thread_id and not is_scheduled_fresh_session
        )

        has_active_run = any(r["status"] in ACTIVE_RUN_STATUSES for r in runs_parsed)
        has_active_provider_run = any(
            r["status"] in ACTIVE_RUN_STATUSES
            for r in runs_by_pt.get(provider_thread_id, [])
        )
        has_active_side_run = any(
            r["status"] in ACTIVE_RUN_STATUSES and r["provider_thread_id"] != provider_thread_id
            for r in runs_parsed
        )
        # A follow-up can leave the queue before T3 binds it to a provider.
        queued_message_ids = [
            r["message_id"] for r in runs_parsed
            if not r["is_scheduled_fresh"] and (
                r["status"] == "queued"
                or (not r["provider_thread_id"] and r["status"] in ACTIVE_RUN_STATUSES)
            )
        ]
        latest_run = runs_parsed[0] if runs_parsed else None
        latest_run_ordinal = latest_run["ordinal"] if latest_run else None
        latest_run_status = latest_run["status"] if latest_run else None

        pt_runs = runs_by_pt.get(provider_thread_id, [])
        # Codex can assign a higher ordinal to a queued follow-up withdrawn
        # before the current turn finishes. It never entered the model context.
        # Keep raw thread history and all busy/queue checks above intact.
        if driver == "codex":
            pt_runs = [r for r in pt_runs if not r["withdrawn_queue"]]
        latest_pt_run = pt_runs[0] if pt_runs else None
        latest_provider_run_ordinal = (
            latest_pt_run["ordinal"] if latest_pt_run else last_run_ordinal
        )
        latest_provider_run_status = latest_pt_run["status"] if latest_pt_run else None

        pending_req_count = con.execute(
            """
            SELECT COUNT(*) FROM orchestration_v2_projection_runtime_requests
            WHERE thread_id = ? AND status = 'pending'
            """,
            (thread_id,),
        ).fetchone()[0]

        # Older projections omit IDs. Keep their original wait behavior.
        has_delegate_ids = driver == "antigravity" and any(
            row[1] == "subagent_id"
            for row in con.execute("PRAGMA table_info(orchestration_v2_projection_subagents)")
        )
        subagent_rows = con.execute(
            f"""
            SELECT status, origin, completion_delivery_state, run_id, {"subagent_id" if has_delegate_ids else "NULL"}
            FROM orchestration_v2_projection_subagents
            WHERE thread_id = ?
              AND (
                status IN ('pending', 'running', 'waiting')
                OR (
                  origin = 'app_owned'
                  AND completion_delivery_state IN ('pending', 'claimed')
                )
              )
            """,
            (thread_id,),
        ).fetchall()
        run_pt_by_run_id = {
            str(r["run_id"]): r["provider_thread_id"]
            for r in runs_parsed
            if r.get("run_id") and r.get("provider_thread_id")
        }
        running_app_owned_count = 0
        running_provider_native_count = 0
        running_provider_native_provider_count = 0
        pending_delivery_subagent_count = 0
        claimed_delivery_subagent_count = 0
        claimed_delivery_provider_count = 0
        running_app_owned_provider_count = 0
        pending_delivery_provider_count = 0
        active_provider_subagent_count = 0
        active_side_subagent_count = 0
        running_delegate_ids = []
        for st_val, orig_val, deliv_val, sub_run_id, sub_id in subagent_rows:
            parent_pt_id = run_pt_by_run_id.get(str(sub_run_id)) if sub_run_id else None
            is_side = bool(parent_pt_id and parent_pt_id != provider_thread_id)
            is_active = False
            if st_val in ACTIVE_SUBAGENT_STATUSES:
                is_active = True
                if orig_val == "app_owned" and parent_pt_id == provider_thread_id and sub_id:
                    running_delegate_ids.append(str(sub_id))
                if orig_val == "provider_native":
                    running_provider_native_count += 1
                    if not is_side:
                        running_provider_native_provider_count += 1
                else:
                    running_app_owned_count += 1
                    if not is_side:
                        running_app_owned_provider_count += 1
            elif orig_val == "app_owned" and deliv_val == "pending":
                is_active = True
                pending_delivery_subagent_count += 1
                if not is_side:
                    pending_delivery_provider_count += 1
            elif orig_val == "app_owned" and deliv_val == "claimed":
                is_active = True
                claimed_delivery_subagent_count += 1
                if not is_side:
                    claimed_delivery_provider_count += 1
            if is_active:
                if is_side:
                    active_side_subagent_count += 1
                else:
                    active_provider_subagent_count += 1

        running_subagent_count = running_app_owned_count + running_provider_native_count
        active_subagent_count = (
            running_subagent_count
            + pending_delivery_subagent_count
            + claimed_delivery_subagent_count
        )

        latest_user_text = user_msgs[-1]["text"] if user_msgs else ""
        latest_pt_user_msg = None
        for r in pt_runs:
            if r["user_msg"] is not None:
                latest_pt_user_msg = r["user_msg"]
                break
        if latest_pt_user_msg is None and user_msgs:
            latest_pt_user_msg = user_msgs[-1]

        latest_provider_user_text = latest_pt_user_msg["text"] if latest_pt_user_msg else ""
        latest_provider_user_trigger = (
            latest_pt_user_msg["trigger"] if latest_pt_user_msg else "user"
        )
        # A completed run is treated as purely automated only when every user
        # message attached to that run is automated (no human input in the run).
        latest_provider_run_is_automated = bool(
            latest_pt_run is not None
            and latest_pt_run["has_any_msg"]
            and not latest_pt_run["has_human_msg"]
        )
        # Only treat the current invocation as an automated T3 wakeup when the
        # active/latest run on this provider thread itself was triggered by a
        # scheduled task, delegated completion, or notification.
        latest_provider_user_is_automated = bool(
            latest_pt_run is not None
            and latest_pt_run["status"] in ACTIVE_RUN_STATUSES
            and latest_pt_run["user_msg"] is not None
            and latest_pt_run["user_msg"]["is_automated"]
        )
        last_human_provider_run_ts: float | None = None
        for r in pt_runs:
            if r.get("has_human_msg") and r.get("human_activity_ts") is not None:
                last_human_provider_run_ts = r["human_activity_ts"]
                break

        next_fresh_scheduled_run_ts = _query_next_fresh_scheduled_run_ts_conn(
            con, thread_id, after_ts=now - 60.0
        )

        pending_merge_back_transfers = 0
        try:
            mb_row = con.execute(
                """
                SELECT COUNT(*) FROM orchestration_v2_projection_context_transfers
                WHERE target_thread_id = ? AND type = 'merge_back' AND status = 'pending'
                """,
                (thread_id,),
            ).fetchone()
            if mb_row is not None:
                pending_merge_back_transfers = int(mb_row[0] or 0)
        except sqlite3.OperationalError:
            pending_merge_back_transfers = 0

        return {
            "thread_id": thread_id,
            "provider_thread_id": provider_thread_id,
            "is_active_provider_thread": active_pt_id == provider_thread_id,
            "is_conversation_provider_thread": is_conversation_provider_thread,
            "is_scheduled_fresh_session": is_scheduled_fresh_session,
            "next_fresh_scheduled_run_ts": next_fresh_scheduled_run_ts,
            "default_provider": default_provider,
            "archived": archived_at is not None,
            "deleted": deleted_at is not None,
            "settled": is_settled,
            "snoozed": is_snoozed,
            "is_subagent": is_subagent,
            "has_active_run": has_active_run,
            "has_active_provider_run": has_active_provider_run,
            "has_active_side_run": has_active_side_run,
            "queued_message_ids": queued_message_ids,
            "has_queued_run": bool(queued_message_ids),
            "latest_run_ordinal": latest_run_ordinal,
            "latest_run_status": latest_run_status,
            "last_provider_run_ordinal": last_run_ordinal,
            "latest_provider_run_ordinal": latest_provider_run_ordinal,
            "latest_provider_run_status": latest_provider_run_status,
            "pending_runtime_requests": int(pending_req_count),
            "pending_merge_back_transfers": int(pending_merge_back_transfers),
            "running_subagents": int(running_subagent_count),
            "running_app_owned_subagents": int(running_app_owned_count),
            "running_app_owned_provider_subagents": int(running_app_owned_provider_count),
            "running_provider_native_subagents": int(running_provider_native_count),
            "running_provider_native_provider_subagents": int(running_provider_native_provider_count),
            "pending_delivery_subagents": int(pending_delivery_subagent_count),
            "pending_delivery_provider_subagents": int(pending_delivery_provider_count),
            "claimed_delivery_subagents": int(claimed_delivery_subagent_count),
            "claimed_delivery_provider_subagents": claimed_delivery_provider_count,
            "active_subagents": int(active_subagent_count),
            "running_delegate_ids": running_delegate_ids,
            "active_provider_subagents": int(active_provider_subagent_count),
            "active_side_subagents": int(active_side_subagent_count),
            "latest_user_text": latest_user_text.strip(),
            "latest_provider_user_text": latest_provider_user_text.strip(),
            "latest_provider_user_trigger": latest_provider_user_trigger,
            "latest_provider_message_id": (
                latest_pt_run["user_msg"]["message_id"]
                if latest_pt_run and latest_pt_run["user_msg"] else None
            ),
            "latest_provider_run_is_automated": latest_provider_run_is_automated,
            "latest_provider_user_is_automated": latest_provider_user_is_automated,
            "last_human_provider_run_ts": last_human_provider_run_ts,
        }
    except Exception:  # noqa: BLE001
        return None
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def prompt_fingerprint(text: str) -> str:
    norm = " ".join(text.split())
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]


def format_tokens(tokens: int) -> str:
    if tokens >= 1000:
        return f"{tokens / 1000:.0f}k"
    return str(tokens)


def format_duration(seconds: float) -> str:
    total_mins = max(1, int(seconds // 60))
    hours, mins = divmod(total_mins, 60)
    if hours > 0:
        return f"{hours}h{mins:02d}m"
    return f"{mins}m"
