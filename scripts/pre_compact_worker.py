#!/usr/bin/env python3
"""Detached single-shot pre-compaction waiter for cold-cache-guard (v2.2.0).

Sleeps until `armed_at + pre_compact_idle_minutes * 60` (polling its arm token
every 15s so it exits early if the user replies), then performs strict live
safety checks against both `transcriptPath` and T3's `statev2.sqlite` before
dispatching a silent `/compact` (`createdBy="agent"`, `creationSource="server"`,
omitting `idleCompaction` so T3 v0.1.17+ does not silently drop non-Claude threads)
via T3's official local WebSocket RPC (or `t3 thread send` if `silent_auto_pre_compact`
is explicitly disabled).
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import ipaddress
import json
import os
import re
import socket
import ssl
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from common import (
    CONFIG_PATH,
    append_log,
    build_cli_command,
    can_compact_with_delegates,
    clear_armed_timer,
    clear_intra_turn_pending,
    effective_arm_min_tokens,
    effective_pre_compact_schedule,
    effective_subagent_defer_min_tokens,
    inspect_compaction_progress,
    inspect_t3_thread,
    inspect_transcript,
    is_exempt_command,
    load_config,
    load_provider_config,
    query_next_fresh_scheduled_run_ts,
    resolve_t3_bin,
    resolve_t3_state_db,
    subprocess_no_window_kwargs,
    timer_file_path,
    update_intra_turn_state,
)

POLL_INTERVAL_SECONDS = 15.0
COMPACT_WAIT_POLL_SECONDS = 2.0
INTRA_TURN_SQLITE_RACE_GRACE_SECONDS = 20.0
SUBAGENT_SETTLE_SECONDS = 15.0
T3_SEND_TIMEOUT_SECONDS = 60
T3_AUTH_CLI_TIMEOUT_SECONDS = 15
T3_AUTH_REVOKE_TIMEOUT_SECONDS = 10
ORCHESTRATION_PROTOCOL_VERSION = "2"
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
AUTOMATED_TURN_SETTLE_SECONDS = 30.0
SLEEP_JUMP_THRESHOLD_SECONDS = 120.0
RETRYABLE_BUSY_REASONS = frozenset({"side_run_busy", "side_subagent_busy"})
BEARER_PATTERN_RE = re.compile(r'(?i)(?:Authorization\s*:\s*)?Bearer\s+[^\s"\'&},;]+')
SECRET_KV_PATTERN_RE = re.compile(
    r'(?i)(?:"(?:wsTicket|ticket|access_?token|refresh_?token|token|authorization|secret)"'
    r'|\b(?:wsTicket|ticket|access_?token|refresh_?token|token|authorization|secret)\b)'
    r'\s*[=:]\s*(?:"[^"]*"|\'[^\']*\'|[^\s"\'&},;]+)'
)


@dataclass(frozen=True)
class SilentDispatchResult:
    rc: int
    err: str
    pre_dispatch: bool
    revoke_err: str = ""


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            "redirects_disabled",
            headers,
            fp,
        )


def _derive_t3_dirs(db_path: Path) -> tuple[Path, Path]:
    """Return `(base_dir, userdata_dir)` from `t3_state_db` path."""
    userdata_dir = db_path.parent
    base_dir = userdata_dir.parent if userdata_dir.name.lower() == "userdata" else userdata_dir
    return base_dir, userdata_dir


def _validate_loopback_origin(origin: str) -> urllib.parse.ParseResult:
    parsed = urllib.parse.urlparse(origin)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError(f"invalid_t3_origin:{parsed.scheme}")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("origin_userinfo_disallowed")
    if parsed.path not in ("", "/") or parsed.params or parsed.query or parsed.fragment:
        raise ValueError("origin_extra_components_disallowed")
    host = parsed.hostname.lower()
    if host != "localhost":
        try:
            ip = ipaddress.ip_address(host)
        except ValueError as exc:
            raise ValueError("non_loopback_origin") from exc
        if not ip.is_loopback:
            raise ValueError("non_loopback_origin")
    return parsed


def _sanitize_error(msg: str, secrets: tuple[str, ...] = ()) -> str:
    cleaned = str(msg or "")
    for secret in secrets:
        if secret:
            cleaned = cleaned.replace(secret, "<redacted>")
            quoted = urllib.parse.quote(secret, safe="")
            if quoted and quoted != secret:
                cleaned = cleaned.replace(quoted, "<redacted>")
    cleaned = BEARER_PATTERN_RE.sub("<redacted>", cleaned)
    cleaned = SECRET_KV_PATTERN_RE.sub("<redacted>", cleaned)
    cleaned = " ".join(cleaned.split())
    return cleaned[:240]


def _remaining_timeout(deadline: float) -> float:
    rem = deadline - time.monotonic()
    if rem <= 0:
        raise TimeoutError("silent_ws_timeout")
    return rem


def _ws_send_frame(sock: socket.socket, opcode: int, payload: bytes, deadline: float) -> None:
    sock.settimeout(_remaining_timeout(deadline))
    mask = os.urandom(4)
    header = bytearray([0x80 | (opcode & 0x0F)])
    n = len(payload)
    if n < 126:
        header.append(0x80 | n)
    elif n < 65536:
        header.append(0x80 | 126)
        header.extend(struct.pack("!H", n))
    else:
        header.append(0x80 | 127)
        header.extend(struct.pack("!Q", n))
    header.extend(mask)
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    sock.sendall(bytes(header) + masked)


def _ws_rpc_call(
    origin: str,
    ws_ticket: str,
    rpc_req: dict[str, Any],
    *,
    timeout_s: float = T3_SEND_TIMEOUT_SECONDS,
    on_before_send: Any = None,
) -> dict[str, Any]:
    """Send a single Effect RPC `layerJson` request over T3's local `/ws` endpoint."""
    parsed = _validate_loopback_origin(origin)

    host = parsed.hostname or ""
    default_port = 443 if parsed.scheme == "https" else 80
    port = parsed.port or default_port
    host_hdr = f"[{host}]" if ":" in host else host
    if port != default_port:
        host_hdr = f"{host_hdr}:{port}"

    ws_path = (
        f"/ws?orchestrationProtocol={ORCHESTRATION_PROTOCOL_VERSION}"
        f"&wsTicket={urllib.parse.quote(ws_ticket, safe='')}"
    )
    ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
    expected_accept = base64.b64encode(
        hashlib.sha1((ws_key + WS_GUID).encode("ascii")).digest()
    ).decode("ascii")

    deadline = time.monotonic() + max(1.0, float(timeout_s))
    raw_sock = socket.create_connection((host, port), timeout=_remaining_timeout(deadline))
    sock: socket.socket = raw_sock
    try:
        if parsed.scheme == "https":
            ctx = ssl.create_default_context()
            sock = ctx.wrap_socket(raw_sock, server_hostname=host)
        sock.settimeout(_remaining_timeout(deadline))
        handshake = (
            f"GET {ws_path} HTTP/1.1\r\n"
            f"Host: {host_hdr}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {ws_key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n"
            f"\r\n"
        ).encode("ascii")
        sock.sendall(handshake)

        buf = b""
        while b"\r\n\r\n" not in buf:
            sock.settimeout(_remaining_timeout(deadline))
            chunk = sock.recv(4096)
            if not chunk:
                raise RuntimeError("ws_handshake_eof")
            buf += chunk
            if len(buf) > 65536:
                raise RuntimeError("ws_handshake_headers_too_large")

        hdr_bytes, leftover = buf.split(b"\r\n\r\n", 1)
        header_lines = hdr_bytes.decode("iso-8859-1", errors="replace").split("\r\n")
        status_line = header_lines[0] if header_lines else ""
        if " 101 " not in status_line:
            raise RuntimeError(f"ws_upgrade_failed:{status_line}")

        resp_headers: dict[str, str] = {}
        for line in header_lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                resp_headers[k.strip().lower()] = v.strip()
        if resp_headers.get("sec-websocket-accept") != expected_accept:
            raise RuntimeError("ws_accept_mismatch")

        def recv_exact(n: int) -> bytes:
            nonlocal leftover
            while len(leftover) < n:
                sock.settimeout(_remaining_timeout(deadline))
                chunk = sock.recv(4096)
                if not chunk:
                    raise RuntimeError("ws_eof")
                leftover += chunk
            out, leftover = leftover[:n], leftover[n:]
            return out

        def recv_frame() -> tuple[bool, int, bytes]:
            b1, b2 = recv_exact(2)
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", recv_exact(8))[0]
            if length > 16 * 1024 * 1024:
                raise RuntimeError(f"ws_frame_too_large:{length}")
            mask = recv_exact(4) if masked else None
            payload = recv_exact(length)
            if mask:
                payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
            return fin, opcode, payload

        req_id = str(rpc_req["id"])
        if callable(on_before_send):
            on_before_send()
        _ws_send_frame(sock, 0x1, json.dumps(rpc_req, separators=(",", ":")).encode("utf-8"), deadline)

        max_ws_msg_bytes = 16 * 1024 * 1024
        frag_chunks: list[bytes] = []
        frag_total_bytes = 0
        frag_opcode: int | None = None
        while True:
            fin, opcode, payload = recv_frame()
            if opcode == 0x9:  # Ping
                _ws_send_frame(sock, 0xA, payload, deadline)
                continue
            if opcode == 0xA:  # Pong
                continue
            if opcode == 0x8:  # Close
                raise RuntimeError("ws_closed_before_exit")
            if opcode in (0x1, 0x2):
                if fin:
                    msg_bytes = payload
                    msg_opcode = opcode
                else:
                    frag_opcode = opcode
                    frag_chunks = [payload]
                    frag_total_bytes = len(payload)
                    continue
            elif opcode == 0x0:
                if frag_opcode is None:
                    continue
                frag_total_bytes += len(payload)
                if frag_total_bytes > max_ws_msg_bytes:
                    raise RuntimeError(f"ws_message_too_large:{frag_total_bytes}")
                frag_chunks.append(payload)
                if not fin:
                    continue
                msg_bytes = b"".join(frag_chunks)
                msg_opcode = frag_opcode
                frag_chunks = []
                frag_total_bytes = 0
                frag_opcode = None
            else:
                continue

            if msg_opcode != 0x1:
                continue

            decoded = json.loads(msg_bytes.decode("utf-8"))
            items = decoded if isinstance(decoded, list) else [decoded]
            for item in items:
                if not isinstance(item, dict):
                    continue
                tag = item.get("_tag")
                if tag == "Ping":
                    _ws_send_frame(sock, 0x1, b'{"_tag":"Pong"}', deadline)
                elif tag == "Exit" and str(item.get("requestId")) == req_id:
                    try:
                        _ws_send_frame(sock, 0x8, b"", min(deadline, time.monotonic() + 1.0))
                    except Exception:  # noqa: BLE001
                        pass
                    return item
    finally:
        try:
            sock.close()
        except Exception:  # noqa: BLE001
            pass


def _dispatch_t3_ws_message(
    t3_bin: Path,
    db_path: Path,
    thread_id: str,
    *,
    command_id: str,
    message_id: str,
    text: str,
    session_label: str,
    idle_compaction: str | None = None,
    before_send: Callable[[], None] | None = None,
    timeout_s: float = T3_SEND_TIMEOUT_SECONDS,
) -> SilentDispatchResult:
    """Dispatch a `message.dispatch` command via T3's official local WebSocket RPC."""
    base_dir, userdata_dir = _derive_t3_dirs(db_path)
    runtime_path = userdata_dir / "server-runtime.json"
    if not runtime_path.is_file():
        return SilentDispatchResult(1, "server_runtime_missing", pre_dispatch=True)
    try:
        runtime = json.loads(runtime_path.read_text(encoding="utf-8"))
        origin = str(runtime.get("origin") or "").strip().rstrip("/")
    except Exception as exc:  # noqa: BLE001
        return SilentDispatchResult(1, _sanitize_error(f"server_runtime_unreadable:{exc}"), pre_dispatch=True)
    if not origin:
        return SilentDispatchResult(1, "server_runtime_origin_missing", pre_dispatch=True)
    try:
        _validate_loopback_origin(origin)
    except ValueError as exc:
        return SilentDispatchResult(1, _sanitize_error(str(exc)), pre_dispatch=True)

    deadline = time.monotonic() + max(5.0, float(timeout_s))
    session_id = ""
    token = ""
    ticket = ""
    pre_dispatch = True
    rc = 1
    err = ""
    revoke_err = ""
    try:
        issue_proc = subprocess.run(
            build_cli_command(
                t3_bin,
                [
                    "auth",
                    "session",
                    "issue",
                    "--base-dir",
                    str(base_dir),
                    "--scope",
                    "orchestration:operate",
                    "--ttl",
                    "5m",
                    "--label",
                    session_label,
                    "--json",
                ],
            ),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=min(_remaining_timeout(deadline), T3_AUTH_CLI_TIMEOUT_SECONDS),
            **subprocess_no_window_kwargs(),
        )
        if issue_proc.returncode != 0:
            return SilentDispatchResult(
                1,
                f"auth_session_issue_failed:rc={issue_proc.returncode}",
                pre_dispatch=True,
            )
        issued = json.loads(issue_proc.stdout)
        session_id = str(issued.get("sessionId") or "").strip()
        token = str(issued.get("token") or "").strip()
        if not session_id or not token:
            err = "auth_session_issue_incomplete"
        else:
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({}),
                _NoRedirectHandler(),
            )
            ticket_req = urllib.request.Request(
                f"{origin}/api/auth/websocket-ticket/rpc",
                data=b"{}",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/json",
                },
                method="POST",
            )
            with opener.open(ticket_req, timeout=min(_remaining_timeout(deadline), 15.0)) as resp:
                try:
                    raw_ticket = resp.read(65537)
                except TypeError:
                    raw_ticket = resp.read()
                if len(raw_ticket) > 65536:
                    raise RuntimeError("ws_ticket_response_too_large")
                ticket_obj = json.loads(raw_ticket.decode("utf-8"))
            ticket = str(ticket_obj.get("ticket") or "").strip()
            if not ticket:
                err = "ws_ticket_missing"
            else:
                payload: dict[str, Any] = {
                    "type": "message.dispatch",
                    "commandId": command_id,
                    "messageId": message_id,
                    "threadId": thread_id,
                    "text": text,
                    "attachments": [],
                    "createdBy": "agent",
                    "creationSource": "server",
                    "dispatchMode": {"type": "start_immediately"},
                }
                if idle_compaction is not None:
                    payload["idleCompaction"] = idle_compaction
                rpc_req = {
                    "_tag": "Request",
                    "id": "1",
                    "tag": "orchestration.dispatchCommand",
                    "payload": payload,
                    "headers": [],
                }

                def _mark_dispatched() -> None:
                    nonlocal pre_dispatch
                    if before_send is not None:
                        before_send()
                    pre_dispatch = False

                rpc_resp = _ws_rpc_call(
                    origin,
                    ticket,
                    rpc_req,
                    timeout_s=_remaining_timeout(deadline),
                    on_before_send=_mark_dispatched,
                )
                exit_obj = rpc_resp.get("exit")
                if isinstance(exit_obj, dict) and exit_obj.get("_tag") == "Success":
                    rc, err = 0, ""
                else:
                    rc = 1
                    if not isinstance(exit_obj, dict):
                        exit_tag = "invalid"
                    elif exit_obj.get("_tag") == "Failure":
                        exit_tag = "Failure"
                    else:
                        exit_tag = "unknown"
                    err = f"rpc_dispatch_failed:exit={exit_tag}"
    except Exception as exc:  # noqa: BLE001
        rc = 1
        err = _sanitize_error(f"silent_ws_error:{exc}", (token, ticket))
    finally:
        if session_id:
            try:
                rev_proc = subprocess.run(
                    build_cli_command(
                        t3_bin,
                        [
                            "auth",
                            "session",
                            "revoke",
                            "--base-dir",
                            str(base_dir),
                            session_id,
                        ],
                    ),
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=T3_AUTH_REVOKE_TIMEOUT_SECONDS,
                    **subprocess_no_window_kwargs(),
                )
                if rev_proc.returncode != 0:
                    revoke_err = f"revoke_rc={rev_proc.returncode}"
            except Exception as exc:  # noqa: BLE001
                revoke_err = _sanitize_error(f"revoke_exc:{exc}", (token, ticket))

    return SilentDispatchResult(rc=rc, err=err, pre_dispatch=pre_dispatch, revoke_err=revoke_err)


def dispatch_silent_compact(
    t3_bin: Path,
    db_path: Path,
    thread_id: str,
    arm_token: str,
    *,
    timeout_s: float = T3_SEND_TIMEOUT_SECONDS,
) -> SilentDispatchResult:
    """Dispatch a silent `/compact` (`createdBy='agent'`, `creationSource='server'`).

    Note: `idleCompaction` is intentionally omitted (None). T3 Code v0.1.17+
    silently drops `message.dispatch` with `idleCompaction='beforeCacheExpires'`
    when `idleCompactionWindow()` returns null (hard-coded to `claudeAgent` only),
    emitting only `thread.metadata-updated` while still returning RPC Success.
    T3's `isIdleCompactionMessage` / `idleCompactionOf` still treat
    `createdBy='agent'` + `creationSource='server'` + `/compact` as silent idle
    compaction across all providers (Antigravity, Codex, Claude).
    """
    token_slug = (arm_token or "now")[:12]
    return _dispatch_t3_ws_message(
        t3_bin,
        db_path,
        thread_id,
        command_id=f"ccg:idle-compact:{thread_id}:{token_slug}",
        message_id=f"ccg-idle-compact:{thread_id}:{token_slug}",
        text="/compact",
        session_label="cold-cache-guard-compact",
        idle_compaction=None,
        timeout_s=timeout_s,
    )


def dispatch_auto_resume(
    t3_bin: Path,
    db_path: Path,
    thread_id: str,
    arm_token: str,
    resume_prompt: str,
    *,
    before_send: Callable[[], None],
    timeout_s: float = T3_SEND_TIMEOUT_SECONDS,
) -> SilentDispatchResult:
    """Dispatch automated continuation turn after intra-turn auto-compaction finishes."""
    token_slug = (arm_token or "now")[:12]
    return _dispatch_t3_ws_message(
        t3_bin,
        db_path,
        thread_id,
        command_id=f"ccg:auto-resume:{thread_id}:{token_slug}",
        message_id=f"ccg-auto-resume:{thread_id}:{token_slug}",
        text=resume_prompt,
        session_label="cold-cache-guard-resume",
        before_send=before_send,
        idle_compaction=None,
        timeout_s=timeout_s,
    )


def wait_for_compaction_complete(
    spec: dict[str, Any],
    db_path: Path,
    cfg: dict[str, Any],
    *,
    timeout_s: float | None = None,
    poll_interval_s: float = COMPACT_WAIT_POLL_SECONDS,
) -> tuple[bool, str]:
    """Poll transcript + T3 SQLite until `/compact` finishes cleanly, or abort on human takeover."""
    max_wait = (
        float(cfg.get("intra_turn_compact_wait_timeout_seconds", 180))
        if timeout_s is None
        else float(timeout_s)
    )
    deadline = time.monotonic() + max(0.0, max_wait)
    conv_id = str(spec.get("conversation_id") or "")
    transcript_path = str(spec.get("transcript_path") or "")
    anchor_step = spec.get("last_planner_step_index")
    expected_pt_ord = spec.get("expected_provider_run_ordinal", spec.get("expected_run_ordinal"))

    expected_id = f"ccg-idle-compact:{spec['thread_id']}:{spec['arm_token'][:12]}"
    while True:
        progress = inspect_compaction_progress(transcript_path, anchor_step, cfg)
        if progress["human_interrupted"]:
            return False, "human_interrupted_transcript"

        t3_info = inspect_t3_thread(db_path, conv_id)
        if t3_info is None:
            return False, "t3_thread_not_found"
        if t3_info["archived"] or t3_info["deleted"] or t3_info["settled"] or t3_info["snoozed"]:
            return False, "thread_closed_or_snoozed"
        if t3_info["thread_id"] != spec.get("thread_id") or not t3_info["is_conversation_provider_thread"]:
            return False, "provider_thread_inactive"
        if any(mid != expected_id for mid in t3_info["queued_message_ids"]):
            return False, "queued_run"
        if t3_info["pending_runtime_requests"] > 0:
            return False, "pending_runtime_request"
        if t3_info.get("pending_merge_back_transfers", 0) > 0:
            return False, "pending_merge_back_transfer"

        actual_pt_ord = t3_info.get("latest_provider_run_ordinal", t3_info["latest_run_ordinal"])
        new_run_appeared = (
            expected_pt_ord is None
            or (isinstance(actual_pt_ord, int) and actual_pt_ord > int(expected_pt_ord))
        )
        # The run can be visible before its message projection. Never infer
        # ownership from an older message while waiting for this row.
        message_id = t3_info["latest_provider_message_id"]
        if new_run_appeared and message_id:
            if not t3_info["latest_provider_run_is_automated"]:
                return False, "human_interrupted_run"
            if t3_info["latest_provider_user_trigger"] != "idle_compaction":
                return False, "unexpected_run"
            if message_id != expected_id:
                return False, "unexpected_compaction"

        if (
            progress["compacted"]
            and new_run_appeared
            and message_id == expected_id
            # Let delivery settle. A new wakeup run supersedes this resume.
            and not t3_info.get("pending_delivery_provider_subagents")
            and not t3_info.get("claimed_delivery_provider_subagents")
            and not t3_info.get("has_active_provider_run", t3_info["has_active_run"])
            and t3_info.get("latest_provider_run_status", t3_info["latest_run_status"]) == "completed"
        ):
            return True, "compacted"

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, "compact_wait_timeout"
        time.sleep(min(poll_interval_s, remaining))


def dispatch_cli_compact(
    t3_bin: Path,
    db_path: Path,
    thread_id: str,
    *,
    timeout_s: float = T3_SEND_TIMEOUT_SECONDS,
) -> tuple[int, str]:
    base_dir, _userdata_dir = _derive_t3_dirs(db_path)
    cmd = build_cli_command(
        t3_bin,
        ["thread", "send", "--base-dir", str(base_dir), thread_id, "/compact"],
    )
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            **subprocess_no_window_kwargs(),
        )
        if proc.returncode != 0:
            return proc.returncode, f"cli_send_failed:rc={proc.returncode}"
        return 0, ""
    except Exception as exc:  # noqa: BLE001
        return 1, _sanitize_error(str(exc))


def _earliest_early_wake_ts(spec: dict[str, Any], min_early_idle_s: int) -> float:
    """Earliest wall timestamp when pre-scheduled early compaction is allowed.

    For human turns, wait `min_early_idle_s` after `last_planner_ts` so we never
    compact while the user is still reading/typing.
    For unattended automated wakeups (e.g. `delegated_completion`), measure the
    human idle window from `last_human_activity_ts` instead, plus a strict
    `AUTOMATED_TURN_SETTLE_SECONDS` settle buffer after `armed_at`.
    """
    last_planner_ts = float(spec.get("last_planner_ts") or 0)
    armed_at = float(spec.get("armed_at") or last_planner_ts)
    last_human_ts = spec.get("last_human_activity_ts")
    if spec.get("latest_provider_run_is_automated") and isinstance(last_human_ts, (int, float)):
        return max(
            armed_at + AUTOMATED_TURN_SETTLE_SECONDS,
            float(last_human_ts) + min_early_idle_s,
        )
    return last_planner_ts + min_early_idle_s


def _early_idle_ready(spec: dict[str, Any], now: float, min_early_idle_s: int) -> bool:
    last_planner_ts = float(spec.get("last_planner_ts") or 0)
    armed_at = float(spec.get("armed_at") or last_planner_ts)
    last_human_ts = spec.get("last_human_activity_ts")
    if spec.get("latest_provider_run_is_automated") and isinstance(last_human_ts, (int, float)):
        return (
            now >= armed_at + AUTOMATED_TURN_SETTLE_SECONDS
            and now >= float(last_human_ts) + min_early_idle_s - 5
        )
    return now >= last_planner_ts + min_early_idle_s - 5


def read_arm_spec(conv_id: str, data_dir: Path | None = None) -> dict[str, Any] | None:
    p = timer_file_path(conv_id, data_dir=data_dir)
    if not p.is_file():
        return None
    try:
        obj = json.loads(p.read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else None
    except Exception:  # noqa: BLE001
        return None


def verify_ready_to_compact(
    spec: dict[str, Any],
    *,
    now_ts: float | None = None,
    config_path: Path = CONFIG_PATH,
    db_path: Path | None = None,
    data_dir: Path | None = None,
    allow_busy_defer_window: bool = False,
) -> tuple[bool, str]:
    """Return `(True, "ok")` only when every safety guard passes."""
    provider = str(spec.get("provider") or "antigravity")
    cfg = load_provider_config(config_path, provider=provider)
    if not cfg["enabled"] or not cfg["auto_pre_compact_enabled"]:
        return False, "disabled"

    conv_id = str(spec.get("conversation_id") or "")
    token = str(spec.get("arm_token") or "")
    current = read_arm_spec(conv_id, data_dir=data_dir)
    if current is None or current.get("arm_token") != token:
        return False, "superseded_or_cancelled"

    now = time.time() if now_ts is None else now_ts
    last_planner_ts = float(spec.get("last_planner_ts") or 0)
    armed_at = float(spec.get("armed_at") or last_planner_ts)
    idle_seconds = now - last_planner_ts
    spec_tokens = int(spec.get("context_tokens") or 0)
    override_idle_s = spec.get("override_idle_seconds")
    has_override_idle = isinstance(override_idle_s, (int, float)) and float(override_idle_s) > 0
    is_auto_resume = bool(spec.get("auto_resume"))
    min_idle_s, tier = effective_pre_compact_schedule(cfg, spec_tokens)
    due_slack_s = min(5.0, min_idle_s / 3.0)
    normal_max_idle_s = cfg["max_pre_compact_idle_minutes"] * 60
    max_idle_s = (
        cfg["max_busy_defer_idle_minutes"] * 60
        if allow_busy_defer_window
        else normal_max_idle_s
    )
    lead_s = int(cfg.get("scheduled_pre_compact_lead_seconds", 120))
    min_early_idle_s = min(
        min_idle_s,
        int(cfg.get("scheduled_pre_compact_min_idle_minutes", 5)) * 60,
    )
    if has_override_idle:
        override_f = float(override_idle_s)
        override_slack = min(1.0, override_f / 2.0)
        normal_due = (now - armed_at) >= override_f - override_slack
        early_idle_ok = False
    else:
        normal_due = idle_seconds >= min_idle_s - due_slack_s
        early_idle_ok = lead_s > 0 and _early_idle_ready(spec, now, min_early_idle_s)
    if not normal_due and not early_idle_ok:
        return False, f"too_early:{idle_seconds:.0f}s"
    if idle_seconds > max_idle_s:
        # e.g. laptop slept past the warm cache window; abort so we never do
        # an unsolicited cold-cache compaction.
        return False, f"cache_likely_already_cold:{idle_seconds:.0f}s"

    t_info = inspect_transcript(str(spec.get("transcript_path") or ""), provider=provider)
    if t_info is None:
        return False, "transcript_unavailable"
    if t_info["compacted_after_planner"]:
        return False, "already_compacted"
    if t_info["has_explicit_user_after_planner"]:
        return False, "new_user_input_present"
    if t_info["last_planner_step_index"] != spec.get("last_planner_step_index"):
        return False, "transcript_advanced"
    min_token_threshold = (
        min(effective_arm_min_tokens(cfg), int(cfg["intra_turn_soft_tokens"]))
        if is_auto_resume
        else effective_arm_min_tokens(cfg)
    )
    if t_info["context_tokens"] < min_token_threshold:
        return False, f"below_token_threshold:{t_info['context_tokens']}"
    if not has_override_idle:
        live_min_idle_s, tier = effective_pre_compact_schedule(cfg, t_info["context_tokens"])
        live_due_slack_s = min(5.0, live_min_idle_s / 3.0)
        normal_due = idle_seconds >= live_min_idle_s - live_due_slack_s
        min_early_idle_s = min(
            live_min_idle_s,
            int(cfg.get("scheduled_pre_compact_min_idle_minutes", 5)) * 60,
        )
        early_idle_ok = lead_s > 0 and _early_idle_ready(spec, now, min_early_idle_s)
        if not normal_due and not early_idle_ok:
            return False, f"too_early:{idle_seconds:.0f}s"

    resolved_db = resolve_t3_state_db(
        cfg,
        transcript_path=spec.get("transcript_path"),
        data_dir=data_dir,
        spec_db=spec.get("t3_state_db"),
        db_path=db_path,
    )
    if resolved_db is None:
        return False, "t3_instance_conflict"
    t3_info = inspect_t3_thread(resolved_db, conv_id, now_ts=now, driver=provider)
    if t3_info is None:
        return False, "t3_thread_not_found"
    if t3_info["thread_id"] != spec.get("thread_id"):
        return False, "thread_id_mismatch"
    if t3_info.get("is_scheduled_fresh_session"):
        return False, "scheduled_fresh_session"
    if not t3_info.get("is_conversation_provider_thread", t3_info["is_active_provider_thread"]):
        return False, "provider_thread_inactive"
    if t3_info["archived"] or t3_info["deleted"] or t3_info["settled"] or t3_info["snoozed"]:
        return False, "thread_closed_or_snoozed"
    if t3_info["is_subagent"]:
        return False, "subagent_thread"
    if t3_info.get("has_queued_run") or t3_info.get("has_active_provider_run", t3_info["has_active_run"]):
        return False, "thread_busy"
    latest_pt_status = t3_info.get("latest_provider_run_status", t3_info["latest_run_status"])
    if latest_pt_status != "completed":
        return False, f"latest_run_status:{latest_pt_status}"
    expected_pt_ord = spec.get("expected_provider_run_ordinal", spec.get("expected_run_ordinal"))
    actual_pt_ord = t3_info.get("latest_provider_run_ordinal", t3_info["latest_run_ordinal"])
    if expected_pt_ord is not None and actual_pt_ord != expected_pt_ord:
        return False, f"new_run_started:{actual_pt_ord}"
    if t3_info["pending_runtime_requests"] > 0:
        return False, "pending_runtime_request"
    if t3_info.get("pending_merge_back_transfers", 0) > 0:
        return False, "pending_merge_back_transfer"
    if t3_info.get("active_provider_subagents", t3_info["active_subagents"]) > 0 and not (
        can_compact_with_delegates(cfg, t3_info, t_info["context_tokens"], provider=provider)
        and not t3_info.get("claimed_delivery_provider_subagents")
        and not t3_info.get("running_provider_native_provider_subagents")
    ):
        return False, "active_subagents"
    latest_pt_user = t3_info.get("latest_provider_user_text", t3_info["latest_user_text"])
    if latest_pt_user and is_exempt_command(latest_pt_user, cfg):
        return False, "latest_msg_exempt"
    if resolve_t3_bin(cfg) is None:
        return False, "t3_bin_missing"

    next_sched_ts = t3_info.get("next_fresh_scheduled_run_ts")
    early_due = (
        not normal_due
        and early_idle_ok
        and isinstance(next_sched_ts, (int, float))
        and float(next_sched_ts) > armed_at
        and now >= float(next_sched_ts) - lead_s - 5
    )
    if not normal_due and not early_due:
        return False, f"too_early:{idle_seconds:.0f}s"

    # Transient thread-level busy states caused by an unrelated side run
    # (e.g. a `fresh_session` scheduled task sharing the same T3 thread):
    # retry within `[pre_compact_idle_minutes, max_busy_defer_idle_minutes]`
    # instead of immediately abandoning pre-compaction of the primary session.
    if t3_info.get("has_active_side_run"):
        return False, "side_run_busy"
    if t3_info.get("active_side_subagents", 0) > 0:
        return False, "side_subagent_busy"

    if has_override_idle and spec.get("trigger_override") == "intra_turn_checkpoint":
        return True, "ok_intra_turn_checkpoint"
    if early_due:
        return True, "ok_before_scheduled_fresh_run"
    if allow_busy_defer_window and idle_seconds > normal_max_idle_s:
        return True, "ok_after_side_busy"
    if tier == "critical_context":
        return True, "ok_critical_context"
    if tier == "high_context":
        return True, "ok_high_context"
    return True, "ok"


def run_worker(
    conv_id: str,
    token: str,
    *,
    config_path: Path = CONFIG_PATH,
    data_dir: Path | None = None,
    dry_run: bool = False,
) -> int:
    spec = read_arm_spec(conv_id, data_dir=data_dir)
    if spec is None or spec.get("arm_token") != token:
        return 0

    provider = str(spec.get("provider") or "antigravity")
    cfg = load_provider_config(config_path, provider=provider)
    armed_at = float(spec.get("armed_at") or time.time())
    last_planner_ts = float(spec.get("last_planner_ts") or armed_at)
    spec_tokens = int(spec.get("context_tokens") or 0)
    override_idle_s = spec.get("override_idle_seconds")
    has_override_idle = isinstance(override_idle_s, (int, float)) and float(override_idle_s) > 0
    effective_idle_s, _tier = effective_pre_compact_schedule(cfg, spec_tokens)
    target_ts = armed_at + (float(override_idle_s) if has_override_idle else effective_idle_s)
    poll_step_s = (
        min(1.0, max(0.25, float(override_idle_s) / 3.0))
        if has_override_idle
        else POLL_INTERVAL_SECONDS
    )
    lead_s = int(cfg.get("scheduled_pre_compact_lead_seconds", 120))
    min_early_idle_s = min(
        effective_idle_s,
        int(cfg.get("scheduled_pre_compact_min_idle_minutes", 5)) * 60,
    )
    resolved_db = resolve_t3_state_db(
        cfg,
        transcript_path=spec.get("transcript_path"),
        data_dir=data_dir,
        spec_db=spec.get("t3_state_db"),
    )
    if resolved_db is None:
        clear_armed_timer(conv_id, data_dir=data_dir, expected_token=token)
        append_log(
            f"skip thread={spec.get('thread_id')} conv={conv_id} reason=t3_instance_conflict",
            data_dir=data_dir,
        )
        return 0
    thread_id = str(spec.get("thread_id") or "")
    defer_subagents_allowed = (
        bool(cfg.get("defer_on_running_subagents", False))
        and spec_tokens >= effective_subagent_defer_min_tokens(cfg)
    )

    last_deferred_reason: str | None = None
    deferred_by_side_busy = False
    deferred_by_subagent_busy = bool(
        spec.get("armed_with_running_subagents") and defer_subagents_allowed
    )
    subagent_was_observed_busy = deferred_by_subagent_busy
    subagent_cleared_at: float | None = None
    sleep_jump_detected = False
    last_poll_wall_ts: float | None = None
    last_sleep_for = POLL_INTERVAL_SECONDS
    trigger = "idle"
    while True:
        latest = read_arm_spec(conv_id, data_dir=data_dir)
        if latest is None or latest.get("arm_token") != token:
            return 0

        now: float | None = None
        if not dry_run:
            now = time.time()
            # If the system clock jumped far past our last short poll (e.g. host
            # sleep/hibernate), permanently revoke busy-defer grace for this
            # timer so strict `max_pre_compact_idle_minutes` applies.
            if (
                last_poll_wall_ts is not None
                and (now - last_poll_wall_ts) > max(POLL_INTERVAL_SECONDS, last_sleep_for) + SLEEP_JUMP_THRESHOLD_SECONDS
            ):
                sleep_jump_detected = True
                deferred_by_side_busy = False
                deferred_by_subagent_busy = False
            last_poll_wall_ts = now

            normal_due = now >= target_ts
            next_sched_ts: float | None = None
            early_due = False
            if not normal_due and lead_s > 0 and _early_idle_ready(spec, now, min_early_idle_s):
                next_sched_ts = query_next_fresh_scheduled_run_ts(
                    resolved_db,
                    thread_id,
                    after_ts=max(armed_at, now - 60.0),
                )
                if next_sched_ts is not None and now >= next_sched_ts - lead_s:
                    early_due = True

            if not normal_due and not early_due:
                next_wake = target_ts
                if not has_override_idle and lead_s > 0:
                    early_ready_at = _earliest_early_wake_ts(spec, min_early_idle_s)
                    if next_sched_ts is not None:
                        early_target = max(early_ready_at, next_sched_ts - lead_s)
                        if early_target < next_wake:
                            next_wake = early_target
                    elif now < early_ready_at < next_wake:
                        next_wake = early_ready_at
                sleep_for = min(poll_step_s, max(0.25, next_wake - now))
                last_sleep_for = sleep_for
                time.sleep(sleep_for)
                continue

        verify_kwargs: dict[str, Any] = {
            "config_path": config_path,
            "data_dir": data_dir,
            "db_path": resolved_db,
        }
        if now is not None:
            verify_kwargs["now_ts"] = now
        if (deferred_by_side_busy or deferred_by_subagent_busy) and not sleep_jump_detected:
            verify_kwargs["allow_busy_defer_window"] = True
        ready, reason = verify_ready_to_compact(spec, **verify_kwargs)
        if not dry_run and now is not None:
            # Re-check clock after DB/transcript inspection so a host suspend
            # occurring between poll timestamp and verification cannot sneak
            # through under busy-defer grace.
            post_now = time.time()
            if (post_now - now) > SLEEP_JUMP_THRESHOLD_SECONDS:
                sleep_jump_detected = True
                deferred_by_side_busy = False
                deferred_by_subagent_busy = False
                last_poll_wall_ts = post_now
                last_sleep_for = 0.0
                continue
        if ready:
            if not dry_run and subagent_was_observed_busy and now is not None:
                if subagent_cleared_at is None:
                    subagent_cleared_at = now
                    sleep_for = min(POLL_INTERVAL_SECONDS, SUBAGENT_SETTLE_SECONDS)
                    last_sleep_for = sleep_for
                    time.sleep(sleep_for)
                    continue
                if (now - subagent_cleared_at) < SUBAGENT_SETTLE_SECONDS - 0.5:
                    sleep_for = min(
                        POLL_INTERVAL_SECONDS,
                        max(0.5, SUBAGENT_SETTLE_SECONDS - (now - subagent_cleared_at)),
                    )
                    last_sleep_for = sleep_for
                    time.sleep(sleep_for)
                    continue
            if reason == "ok_intra_turn_checkpoint":
                trigger = "intra_turn_checkpoint"
            elif reason == "ok_before_scheduled_fresh_run":
                trigger = "before_scheduled_fresh_run"
            elif deferred_by_subagent_busy:
                trigger = "after_subagent_busy"
            elif reason == "ok_after_side_busy":
                trigger = "after_side_busy"
            elif reason == "ok_critical_context":
                trigger = "critical_context"
            elif reason == "ok_high_context":
                trigger = "high_context"
            else:
                trigger = "idle"
            break
        subagent_cleared_at = None
        is_retryable_subagent = defer_subagents_allowed and reason == "active_subagents"
        is_intra_turn_settle_race = (
            has_override_idle
            and now is not None
            and (now - armed_at) < INTRA_TURN_SQLITE_RACE_GRACE_SECONDS
            and (
                reason in ("thread_busy", "active_subagents")
                or reason.startswith("latest_run_status:running")
                or reason.startswith("latest_run_status:starting")
                or reason.startswith("latest_run_status:waiting")
                or reason.startswith("latest_run_status:preparing")
            )
        )
        if not dry_run and (
            is_intra_turn_settle_race
            or reason in RETRYABLE_BUSY_REASONS
            or is_retryable_subagent
            or reason.startswith("too_early:")
        ):
            if is_intra_turn_settle_race:
                last_sleep_for = 1.0
                time.sleep(1.0)
                continue
            if is_retryable_subagent:
                subagent_was_observed_busy = True
                if not sleep_jump_detected:
                    deferred_by_subagent_busy = True
                if last_deferred_reason != reason:
                    append_log(
                        f"defer thread={spec.get('thread_id')} conv={conv_id} reason={reason}",
                        data_dir=data_dir,
                    )
                    last_deferred_reason = reason
            elif reason in RETRYABLE_BUSY_REASONS:
                if not sleep_jump_detected:
                    deferred_by_side_busy = True
                if last_deferred_reason != reason:
                    append_log(
                        f"defer thread={spec.get('thread_id')} conv={conv_id} reason={reason}",
                        data_dir=data_dir,
                    )
                    last_deferred_reason = reason
            last_sleep_for = POLL_INTERVAL_SECONDS
            time.sleep(POLL_INTERVAL_SECONDS)
            continue
        # Clean up our own token file if it is still ours.
        clear_armed_timer(conv_id, data_dir=data_dir, expected_token=token)
        if spec.get("auto_resume"):
            clear_intra_turn_pending(conv_id, data_dir=data_dir, expected_token=token)
        append_log(
            f"skip thread={spec.get('thread_id')} conv={conv_id} reason={reason}",
            data_dir=data_dir,
        )
        return 0

    # Disarm atomically only if our token is still active so it can never fire
    # twice or dispatch after a replacement timer superseded us.
    if not clear_armed_timer(conv_id, data_dir=data_dir, expected_token=token):
        return 0

    provider = str(spec.get("provider") or "antigravity")
    cfg = load_provider_config(config_path, provider=provider)
    t3_bin = resolve_t3_bin(cfg)
    if t3_bin is None:
        append_log(
            f"send_failed thread={spec.get('thread_id')} conv={conv_id} err=t3_bin_missing",
            data_dir=data_dir,
        )
        return 1
    thread_id = str(spec["thread_id"])
    # Reuse the exact `resolved_db` pinned during polling & verification (no re-resolution drift).
    # An armed checkpoint needs a correlated WS dispatch even if settings
    # changed while the timer was sleeping. CLI remains available for idle use.
    silent_mode = bool(spec.get("auto_resume") or cfg.get("silent_auto_pre_compact", True))
    if dry_run:
        if silent_mode:
            print(
                f"DRY_RUN: would send silent server-agent /compact to thread {thread_id}"
            )
        else:
            print(f"DRY_RUN: would run `{t3_bin} thread send {thread_id} /compact`")
        return 0

    if silent_mode:
        res = dispatch_silent_compact(
            t3_bin,
            resolved_db,
            thread_id,
            token,
            timeout_s=T3_SEND_TIMEOUT_SECONDS,
        )
        if res.revoke_err:
            append_log(
                f"revoke_failed thread={thread_id} conv={conv_id} err={res.revoke_err}",
                data_dir=data_dir,
            )
        if res.rc == 0:
            append_log(
                f"sent /compact thread={thread_id} conv={conv_id} tokens={spec.get('context_tokens')} "
                f"trigger={trigger} mode=silent_ws rc=0 err=",
                data_dir=data_dir,
            )
            if spec.get("auto_resume"):
                return _handle_auto_resume(
                    spec,
                    Path(t3_bin),
                    resolved_db,
                    cfg,
                    data_dir=data_dir,
                )
            return 0
        if not spec.get("auto_resume") and cfg.get("silent_send_fallback_cli") and res.pre_dispatch:
            append_log(
                f"silent_fallback thread={thread_id} conv={conv_id} err={res.err}",
                data_dir=data_dir,
            )
            cli_rc, cli_err = dispatch_cli_compact(
                t3_bin,
                resolved_db,
                thread_id,
                timeout_s=T3_SEND_TIMEOUT_SECONDS,
            )
            append_log(
                f"sent /compact thread={thread_id} conv={conv_id} tokens={spec.get('context_tokens')} "
                f"trigger={trigger} mode=cli_fallback rc={cli_rc} err={cli_err}",
                data_dir=data_dir,
            )
            return cli_rc
        append_log(
            f"send_failed thread={thread_id} conv={conv_id} tokens={spec.get('context_tokens')} "
            f"trigger={trigger} mode=silent_ws pre_dispatch={res.pre_dispatch} rc={res.rc} err={res.err}",
            data_dir=data_dir,
        )
        if spec.get("auto_resume"):
            clear_intra_turn_pending(conv_id, data_dir=data_dir, expected_token=token)
        return res.rc

    cli_rc, cli_err = dispatch_cli_compact(
        t3_bin,
        resolved_db,
        thread_id,
        timeout_s=T3_SEND_TIMEOUT_SECONDS,
    )
    append_log(
        f"sent /compact thread={thread_id} conv={conv_id} tokens={spec.get('context_tokens')} "
        f"trigger={trigger} mode=cli rc={cli_rc} err={cli_err}",
        data_dir=data_dir,
    )
    return cli_rc


def _handle_auto_resume(
    spec: dict[str, Any],
    t3_bin: Path,
    resolved_db: Path,
    cfg: dict[str, Any],
    *,
    data_dir: Path | None = None,
) -> int:
    """Wait for `/compact` to finish cleanly, then dispatch continuation turn."""
    conv_id = str(spec["conversation_id"])
    thread_id = str(spec["thread_id"])
    token = str(spec["arm_token"])
    ok, wait_reason = wait_for_compaction_complete(spec, resolved_db, cfg)
    if not ok:
        clear_intra_turn_pending(conv_id, data_dir=data_dir, expected_token=token)
        append_log(
            f"auto_resume_aborted thread={thread_id} conv={conv_id} reason={wait_reason}",
            data_dir=data_dir,
        )
        return 0

    resume_prompt = str(
        spec.get("resume_prompt") or cfg.get("intra_turn_resume_prompt") or ""
    ).strip()
    if not resume_prompt:
        clear_intra_turn_pending(conv_id, data_dir=data_dir, expected_token=token)
        return 0

    def recheck_resume() -> None:
        # Revalidate after auth and WS setup, immediately before writing the frame.
        ready, reason = wait_for_compaction_complete(spec, resolved_db, cfg, timeout_s=0)
        if not ready:
            raise RuntimeError(f"resume_superseded:{reason}")

    res = dispatch_auto_resume(
        t3_bin,
        resolved_db,
        thread_id,
        token,
        resume_prompt,
        before_send=recheck_resume,
        timeout_s=T3_SEND_TIMEOUT_SECONDS,
    )
    if res.revoke_err:
        append_log(
            f"revoke_failed thread={thread_id} conv={conv_id} err={res.revoke_err}",
            data_dir=data_dir,
        )

    now = time.time()
    window_s = int(cfg["intra_turn_cycle_window_seconds"])

    def _record_done(st: dict[str, Any]) -> dict[str, Any]:
        if st.get("armed_token", token) != token or st.get("status") == "checkpoint_requested":
            return st
        st["status"] = "idle"
        st.pop("requested_at", None)
        st.pop("requested_tokens", None)
        st.pop("requested_step_index", None)
        st.pop("hard_denies", None)
        st.pop("armed_token", None)
        st.pop("drain_requested", None)
        raw_cycles = st.get("completed_cycles")
        cycles = [
            float(ts)
            for ts in (raw_cycles if isinstance(raw_cycles, list) else [])
            if isinstance(ts, (int, float)) and 0 <= (now - float(ts)) <= window_s
        ]
        if res.rc == 0:
            cycles.append(now)
            st["last_completed_at"] = now
            st["last_completed_step_index"] = spec.get("last_planner_step_index")
        st["completed_cycles"] = cycles
        return st

    update_intra_turn_state(conv_id, _record_done, data_dir=data_dir)
    append_log(
        f"auto_resume thread={thread_id} conv={conv_id} rc={res.rc} err={res.err}",
        data_dir=data_dir,
    )
    return res.rc


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--conv-id", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--config", default=str(CONFIG_PATH))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    return run_worker(
        args.conv_id,
        args.token,
        config_path=Path(args.config),
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    sys.exit(main())
