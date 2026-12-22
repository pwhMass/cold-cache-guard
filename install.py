#!/usr/bin/env python3
"""Cross-platform installer and doctor for cold-cache-guard (Linux / macOS / Windows)."""

from __future__ import annotations

import argparse
import json
import os
import platform
import queue
import re
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

try:
    import tomllib
except ImportError:  # pragma: no cover - Python 3.10 fallback
    tomllib = None  # type: ignore[assignment]

REPO_ROOT = Path(__file__).resolve().parent
PLUGIN_NAME = "cold-cache-guard"
INSTALL_FILES = ("plugin.json", "hooks.json", "guard_config.json", "README.md")
MANAGED_TOP_FILES = ("plugin.json", "hooks.json", "README.md")
CODEX_HOOK_SCRIPTS = {
    "UserPromptSubmit": "codex_user_prompt_submit_hook.py",
    "Stop": "codex_stop_hook.py",
}
CODEX_EVENT_NAME_MAP = {
    "UserPromptSubmit": "userPromptSubmit",
    "Stop": "stop",
}
CODEX_HOOK_STATUS_MESSAGE = "Cold Cache Guard"


def _discover_t3_homes() -> list[Path]:
    homes: list[Path] = []
    seen: set[Path] = set()

    def _add(p: Path) -> None:
        resolved = p.expanduser()
        if resolved not in seen and resolved.exists():
            seen.add(resolved)
            homes.append(resolved)

    env_home = (os.environ.get("T3CODE_HOME") or "").strip()
    if env_home:
        _add(Path(env_home))

    home = Path.home()
    _add(home / ".t3")

    if sys.platform == "darwin":
        _add(home / "Library" / "Application Support" / "T3 Code")
        _add(home / "Library" / "Application Support" / "t3-code")
    elif os.name == "nt":
        app_data = os.environ.get("APPDATA")
        local_app_data = os.environ.get("LOCALAPPDATA")
        if app_data:
            _add(Path(app_data) / "T3 Code")
            _add(Path(app_data) / "t3-code")
        if local_app_data:
            _add(Path(local_app_data) / "T3 Code")
            _add(Path(local_app_data) / "t3-code")

    return homes


def discover_plugin_dirs(
    *,
    extra_targets: list[str] = (),
    include_gemini: bool = True,
) -> list[Path]:
    targets: list[Path] = []
    seen: set[Path] = set()

    def _add(p: Path) -> None:
        norm = p.expanduser().resolve(strict=False)
        if norm not in seen:
            seen.add(norm)
            targets.append(norm)

    for raw in extra_targets:
        _add(Path(raw))

    for t3_home in _discover_t3_homes():
        ag_root = t3_home / "userdata" / "providers" / "antigravity"
        if ag_root.is_dir():
            for child in sorted(ag_root.iterdir()):
                if child.is_dir():
                    _add(child / "config" / "plugins")

    if include_gemini:
        gemini_cfg = Path.home() / ".gemini" / "config"
        if gemini_cfg.is_dir() or not targets:
            _add(gemini_cfg / "plugins")

    return targets


def _resolve_python_exe(raw_python: str) -> str:
    """Resolve user-supplied or current Python interpreter to an absolute executable path."""
    cleaned = raw_python.strip()
    if not cleaned:
        return str(Path(sys.executable).resolve(strict=False))
    found = shutil.which(cleaned)
    if found:
        return str(Path(found).resolve(strict=False))
    p = Path(cleaned).expanduser().resolve(strict=False)
    if not p.is_file():
        raise RuntimeError(f"Python executable not found: {raw_python}")
    return str(p)


def _format_python_command(python_exe: str, script_rel: str) -> str:
    if os.name == "nt":
        exe = f'"{python_exe}"' if (" " in python_exe and not (python_exe.startswith('"') and python_exe.endswith('"'))) else python_exe
        return f"{exe} {script_rel}"
    return f"{shlex.quote(python_exe)} {script_rel}"


def _write_hooks_json(dst_hooks: Path, python_exe: str | None) -> None:
    raw = json.loads((REPO_ROOT / "hooks.json").read_text(encoding="utf-8"))
    if python_exe:
        def _rewrite(obj: object) -> object:
            if isinstance(obj, dict):
                out = {}
                for k, v in obj.items():
                    if k == "command" and isinstance(v, str) and v.startswith("python3 "):
                        out[k] = _format_python_command(python_exe, v[len("python3 "):].strip())
                    else:
                        out[k] = _rewrite(v)
                return out
            if isinstance(obj, list):
                return [_rewrite(x) for x in obj]
            return obj

        raw = _rewrite(raw)
    dst_hooks.write_text(json.dumps(raw, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _preflight_targets(targets: list[Path], *, mode: str, backup: bool) -> list[str]:
    """Validate all targets BEFORE mutating any filesystem path (prevents partial migration)."""
    conflicts: list[str] = []
    for plugins_dir in targets:
        dest = plugins_dir / PLUGIN_NAME
        if mode == "symlink" and dest.exists() and not dest.is_symlink():
            if not backup:
                conflicts.append(
                    f"Existing directory blocks symlink install: {dest} "
                    "(pass --backup to back up and replace, or use --mode copy)"
                )
    return conflicts


def _backup_existing_dir(dest: Path) -> Path:
    stamp = time.strftime("%Y%m%d-%H%M%S")
    candidate = dest.with_name(f"{dest.name}.bak.{stamp}")
    suffix = 1
    while candidate.exists() or candidate.is_symlink():
        candidate = dest.with_name(f"{dest.name}.bak.{stamp}.{suffix}")
        suffix += 1
    dest.rename(candidate)
    return candidate


def _install_one(
    plugins_dir: Path,
    *,
    mode: str,
    python_exe: str | None,
    overwrite_config: bool,
    backup: bool,
) -> str:
    plugins_dir.mkdir(parents=True, exist_ok=True)
    dest = plugins_dir / PLUGIN_NAME

    if mode == "symlink":
        backup_note = ""
        if dest.is_symlink():
            if dest.resolve(strict=False) == REPO_ROOT:
                return f"already linked -> {dest}"
            dest.unlink()
        elif dest.exists():
            if not backup:
                raise RuntimeError(f"Target already exists and is not a symlink: {dest}")
            backed_up = _backup_existing_dir(dest)
            backup_note = f" (backed up previous dir to {backed_up})"
        dest.symlink_to(REPO_ROOT, target_is_directory=True)
        return f"symlinked -> {dest}{backup_note}"

    # copy mode: preserve effective guard_config.json BEFORE unlinking any existing symlink
    preserved_config_bytes: bytes | None = None
    if not overwrite_config:
        existing_cfg = dest / "guard_config.json"
        if existing_cfg.is_file():
            try:
                preserved_config_bytes = existing_cfg.read_bytes()
            except OSError:
                preserved_config_bytes = None

    if dest.is_symlink():
        dest.unlink()
    dest.mkdir(parents=True, exist_ok=True)

    for fname in INSTALL_FILES:
        src = REPO_ROOT / fname
        dst = dest / fname
        if fname == "guard_config.json":
            if preserved_config_bytes is not None:
                dst.write_bytes(preserved_config_bytes)
                continue
            if dst.exists() and not overwrite_config:
                continue
        if fname == "hooks.json":
            _write_hooks_json(dst, python_exe)
        else:
            shutil.copy2(src, dst)

    dst_scripts = dest / "scripts"
    dst_scripts.mkdir(parents=True, exist_ok=True)
    for py_file in (REPO_ROOT / "scripts").glob("*.py"):
        if py_file.name.startswith("test_"):
            continue
        shutil.copy2(py_file, dst_scripts / py_file.name)
    return f"copied -> {dest}"


def _uninstall_one(plugins_dir: Path, *, purge: bool) -> str:
    dest = plugins_dir / PLUGIN_NAME
    if dest.is_symlink():
        dest.unlink()
        return f"removed symlink {dest}"
    if not dest.is_dir():
        return f"not installed at {dest}"
    if purge:
        shutil.rmtree(dest)
        return f"purged directory {dest}"

    # Safe uninstall: remove plugin code files while preserving user guard_config.json & .state/
    for fname in MANAGED_TOP_FILES:
        p = dest / fname
        if p.is_file():
            p.unlink()
    scripts_dir = dest / "scripts"
    if scripts_dir.is_dir():
        for py_file in (REPO_ROOT / "scripts").glob("*.py"):
            if py_file.name.startswith("test_"):
                continue
            installed_py = scripts_dir / py_file.name
            if installed_py.is_file():
                installed_py.unlink()
        pycache = scripts_dir / "__pycache__"
        if pycache.is_dir():
            shutil.rmtree(pycache, ignore_errors=True)
        try:
            scripts_dir.rmdir()
        except OSError:
            pass
    try:
        dest.rmdir()
        return f"removed directory {dest}"
    except OSError:
        return f"removed plugin code in {dest} (preserved user config/state; pass --purge to delete all)"


def _check_hooks_runnable(dest: Path) -> tuple[bool, str]:
    hooks_path = dest / "hooks.json"
    if not hooks_path.is_file():
        return False, "hooks.json missing"
    try:
        data = json.loads(hooks_path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        return False, f"hooks.json unreadable ({exc})"

    commands: list[str] = []

    def _collect(obj: object) -> None:
        if isinstance(obj, dict):
            cmd = obj.get("command")
            if isinstance(cmd, str) and cmd.strip():
                commands.append(cmd.strip())
            for v in obj.values():
                _collect(v)
        elif isinstance(obj, list):
            for item in obj:
                _collect(item)

    _collect(data)
    if not commands:
        return False, "no hook commands found"

    for cmd in commands:
        try:
            parts = shlex.split(cmd, posix=(os.name != "nt"))
        except ValueError as exc:
            return False, f"invalid hook command syntax: {exc}"
        if not parts:
            return False, "empty hook command"
        exe = parts[0].strip('"')
        exe_ok = Path(exe).is_file() or shutil.which(exe) is not None
        if not exe_ok:
            return False, f"hook runner not found: {exe}"
        if len(parts) >= 2:
            script_target = (dest / parts[1].strip('"')).resolve(strict=False)
            if not script_target.is_file():
                return False, f"hook script missing: {parts[1]}"
    return True, f"{len(commands)} hooks OK"


def resolve_codex_home(raw: str = "") -> Path:
    cleaned = raw.strip()
    if cleaned:
        return Path(cleaned).expanduser().resolve(strict=False)
    env_home = (os.environ.get("CODEX_HOME") or "").strip()
    if env_home:
        return Path(env_home).expanduser().resolve(strict=False)
    return (Path.home() / ".codex").resolve(strict=False)


def _resolve_codex_bin() -> str | None:
    found = shutil.which("codex")
    if found:
        return found
    for cand in (
        Path.home() / ".local" / "bin" / "codex",
        Path("/opt/homebrew/bin/codex"),
        Path("/usr/local/bin/codex"),
    ):
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    return None


def _is_likely_python_runner(token: str) -> bool:
    cleaned = token.strip('"')
    name = Path(cleaned).name.lower()
    if name.endswith(".exe"):
        name = name[:-4]
    return "python" in name or name == "py" or cleaned == sys.executable


def _extract_command_script_path(cmd: str, *, allow_any_runner: bool = False) -> Path | None:
    if not cmd.strip():
        return None
    try:
        parts = shlex.split(cmd, posix=(os.name != "nt"))
    except ValueError:
        return None
    if len(parts) != 2:
        return None
    if not allow_any_runner and not _is_likely_python_runner(parts[0]):
        return None
    return Path(parts[1].strip('"')).expanduser().resolve(strict=False)


def _managed_codex_script_paths(event_name: str, codex_home: Path) -> set[Path]:
    script_name = CODEX_HOOK_SCRIPTS.get(event_name)
    if not script_name:
        return set()
    return {
        (REPO_ROOT / "scripts" / script_name).resolve(strict=False),
        (codex_home / PLUGIN_NAME / "scripts" / script_name).resolve(strict=False),
    }


def _is_owned_codex_hook(
    event_name: str,
    hook_obj: object,
    *,
    codex_home: Path,
    expected_command: str | None = None,
) -> bool:
    """Strictly verify hook ownership for a specific Codex event (never match by label or cross-event)."""
    if event_name not in CODEX_HOOK_SCRIPTS or not isinstance(hook_obj, dict):
        return False
    cmd = str(hook_obj.get("command") or "").strip()
    if not cmd:
        return False
    if expected_command is not None:
        return cmd == expected_command
    has_our_status = str(hook_obj.get("statusMessage") or "").strip() == CODEX_HOOK_STATUS_MESSAGE
    script_path = _extract_command_script_path(cmd, allow_any_runner=has_our_status)
    if script_path is None:
        return False
    return script_path in _managed_codex_script_paths(event_name, codex_home)


def _codex_hook_entries(scripts_root: Path, python_exe: str | None) -> dict[str, dict[str, Any]]:
    runner = python_exe or ("python" if os.name == "nt" else "python3")
    entries: dict[str, dict[str, Any]] = {}
    for event_name, script_name in CODEX_HOOK_SCRIPTS.items():
        script_path = (scripts_root / "scripts" / script_name).resolve(strict=False)
        script_arg = (
            f'"{script_path}"'
            if os.name == "nt" and " " in str(script_path)
            else (str(script_path) if os.name == "nt" else shlex.quote(str(script_path)))
        )
        entries[event_name] = {
            "type": "command",
            "command": _format_python_command(runner, script_arg),
            "timeout": 10,
            "statusMessage": CODEX_HOOK_STATUS_MESSAGE,
        }
    return entries


def _merge_codex_hooks_json(
    codex_home: Path,
    entries: dict[str, dict[str, Any]],
) -> Path:
    codex_home.mkdir(parents=True, exist_ok=True)
    hooks_path = codex_home / "hooks.json"
    data: dict[str, Any] = {}
    if hooks_path.is_file():
        loaded = json.loads(hooks_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            data = loaded
    hooks_map = data.get("hooks")
    if not isinstance(hooks_map, dict):
        hooks_map = {}
        data["hooks"] = hooks_map

    for event_name, entry in entries.items():
        groups = hooks_map.get(event_name)
        if not isinstance(groups, list):
            groups = []
            hooks_map[event_name] = groups

        replaced = False
        for grp in groups:
            if not isinstance(grp, dict) or not isinstance(grp.get("hooks"), list):
                continue
            for idx, existing in enumerate(grp["hooks"]):
                if _is_owned_codex_hook(event_name, existing, codex_home=codex_home):
                    grp["hooks"][idx] = entry
                    replaced = True
                    break
            if replaced:
                break
        if not replaced:
            groups.append({"hooks": [entry]})

    _write_atomic_preserving_mode(hooks_path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    return hooks_path


def _win_create_kill_job(proc: subprocess.Popen[Any]) -> Any:
    """Attach a Windows Popen process to a Job Object that kills the entire tree on close."""
    if os.name != "nt":
        return None
    try:
        import ctypes
        from ctypes import wintypes

        class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_int64),
                ("PerJobUserTimeLimit", ctypes.c_int64),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class _IO_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("ReadOperationCount", ctypes.c_uint64),
                ("WriteOperationCount", ctypes.c_uint64),
                ("OtherOperationCount", ctypes.c_uint64),
                ("ReadTransferCount", ctypes.c_uint64),
                ("WriteTransferCount", ctypes.c_uint64),
                ("OtherTransferCount", ctypes.c_uint64),
            ]

        class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
                ("IoInfo", _IO_COUNTERS),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
        kernel32.CreateJobObjectW.restype = wintypes.HANDLE
        kernel32.SetInformationJobObject.argtypes = [
            wintypes.HANDLE,
            ctypes.c_int,
            ctypes.c_void_p,
            wintypes.DWORD,
        ]
        kernel32.SetInformationJobObject.restype = wintypes.BOOL
        kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL

        job = kernel32.CreateJobObjectW(None, None)
        if not job:
            return None
        info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE (0x2000)
        info.BasicLimitInformation.LimitFlags = 0x00002000
        # JobObjectExtendedLimitInformation = 9
        if not kernel32.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
            kernel32.CloseHandle(job)
            return None
        proc_handle = getattr(proc, "_handle", None)
        if proc_handle is None or not kernel32.AssignProcessToJobObject(job, wintypes.HANDLE(int(proc_handle))):
            kernel32.CloseHandle(job)
            return None
        return job
    except Exception:  # noqa: BLE001
        return None


def _win_terminate_and_close_job(job: Any) -> bool:
    """Terminate all processes in a Windows Job Object and close its handle."""
    if os.name != "nt" or not job:
        return False
    try:
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
        kernel32.TerminateJobObject.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        ok = bool(kernel32.TerminateJobObject(job, 1))
        kernel32.CloseHandle(job)
        return ok
    except Exception:  # noqa: BLE001
        return False


def _win_resume_process(proc: subprocess.Popen[Any]) -> bool:
    """Resume a Windows process started with CREATE_SUSPENDED via NtResumeProcess."""
    if os.name != "nt":
        return True
    try:
        import ctypes
        from ctypes import wintypes

        proc_handle = getattr(proc, "_handle", None)
        if proc_handle is None:
            return False
        ntdll = ctypes.WinDLL("ntdll")
        ntdll.NtResumeProcess.argtypes = [wintypes.HANDLE]
        ntdll.NtResumeProcess.restype = ctypes.c_long
        status = ntdll.NtResumeProcess(wintypes.HANDLE(int(proc_handle)))
        return status == 0
    except Exception:  # noqa: BLE001
        return False


def _query_codex_hooks_list(
    codex_home: Path,
    codex_bin: str | None = None,
    *,
    timeout_s: float = 8.0,
) -> tuple[list[dict[str, Any]], str]:
    """Query `codex app-server` `hooks/list` with strict wall-clock bounded reads."""
    exe = codex_bin or _resolve_codex_bin()
    if not exe:
        return [], "codex_binary_not_found"
    env = os.environ.copy()
    env["CODEX_HOME"] = str(codex_home)
    popen_kwargs: dict[str, Any] = {
        "stdin": subprocess.PIPE,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.DEVNULL,
        "text": True,
        "env": env,
    }
    if os.name != "nt":
        popen_kwargs["start_new_session"] = True
    else:
        # Start suspended so the process is assigned to the kill-on-close Job Object
        # before it can execute a single instruction or spawn any child processes.
        popen_kwargs["creationflags"] = 0x00000004  # CREATE_SUSPENDED
    try:
        proc = subprocess.Popen([exe, "app-server"], **popen_kwargs)
    except Exception as exc:  # noqa: BLE001
        return [], f"spawn_failed:{exc}"
    win_job = _win_create_kill_job(proc) if os.name == "nt" else None
    if os.name == "nt":
        if not win_job:
            try:
                proc.kill()
            except Exception:  # noqa: BLE001
                pass
            for stream in (proc.stdin, proc.stdout):
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:  # noqa: BLE001
                        pass
            try:
                proc.wait(timeout=0.5)
            except Exception:  # noqa: BLE001
                pass
            return [], "spawn_job_assign_failed"
        if not _win_resume_process(proc):
            _win_terminate_and_close_job(win_job)
            try:
                proc.kill()
            except Exception:  # noqa: BLE001
                pass
            for stream in (proc.stdin, proc.stdout):
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:  # noqa: BLE001
                        pass
            try:
                proc.wait(timeout=0.5)
            except Exception:  # noqa: BLE001
                pass
            return [], "spawn_resume_failed"

    line_q: queue.Queue[str | None] = queue.Queue()

    def _reader() -> None:
        assert proc.stdout is not None
        try:
            for line in proc.stdout:
                line_q.put(line)
        except Exception:  # noqa: BLE001
            pass
        finally:
            line_q.put(None)

    t = threading.Thread(target=_reader, daemon=True)
    t.start()

    def _read_until_id(target_id: int, deadline: float) -> tuple[dict[str, Any] | None, str]:
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                return None, "rpc_timeout"
            try:
                line = line_q.get(timeout=rem)
            except queue.Empty:
                return None, "rpc_timeout"
            if line is None:
                return None, "rpc_eof"
            try:
                obj = json.loads(line)
            except Exception:  # noqa: BLE001
                continue
            if isinstance(obj, dict) and obj.get("id") == target_id:
                if "error" in obj and obj["error"] is not None:
                    return None, f"rpc_error:{obj['error']}"
                return obj, ""

    try:
        assert proc.stdin is not None
        deadline = time.monotonic() + max(0.05, float(timeout_s))
        proc.stdin.write(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"clientInfo": {"name": "cold-cache-guard-installer", "version": "1.0"}},
                }
            )
            + "\n"
        )
        proc.stdin.flush()
        init_obj, err = _read_until_id(1, deadline)
        if init_obj is None:
            return [], f"init_{err}"

        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "initialized", "params": {}}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "hooks/list", "params": {}}) + "\n")
        proc.stdin.flush()
        list_obj, err = _read_until_id(2, deadline)
        if list_obj is None:
            return [], f"hooks_list_{err}"

        result = list_obj.get("result") or {}
        out: list[dict[str, Any]] = []
        for group in result.get("data") or []:
            if isinstance(group, dict) and isinstance(group.get("hooks"), list):
                for h in group["hooks"]:
                    if isinstance(h, dict):
                        out.append(h)
        return out, ""
    except Exception as exc:  # noqa: BLE001
        return [], f"rpc_exception:{exc}"
    finally:
        if os.name != "nt":
            # Signal the entire process group so launcher-spawned descendants are also cleaned up.
            rem = deadline - time.monotonic() if "deadline" in locals() else 0.0
            if proc.poll() is None and rem > 0.1:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except OSError:
                    try:
                        proc.terminate()
                    except OSError:
                        pass
                try:
                    proc.wait(timeout=min(rem, 0.2))
                except Exception:  # noqa: BLE001
                    pass
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except OSError:
                if proc.poll() is None:
                    try:
                        proc.kill()
                    except OSError:
                        pass
            if proc.poll() is None:
                try:
                    proc.wait(timeout=0.5)
                except Exception:  # noqa: BLE001
                    pass
        else:
            # On Windows, codex is often a .cmd shim spawning a child process that inherits stdout.
            # Prefer terminating the Job Object so all descendants are killed atomically even if
            # the launcher already exited or taskkill fails; fall back to taskkill + proc.kill().
            killed_tree = _win_terminate_and_close_job(win_job) if win_job else False
            if not killed_tree:
                try:
                    tk = subprocess.run(
                        ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=2,
                        check=False,
                    )
                    killed_tree = tk.returncode == 0
                except Exception:  # noqa: BLE001
                    killed_tree = False
            if not killed_tree and proc.poll() is None:
                try:
                    proc.kill()
                except Exception:  # noqa: BLE001
                    pass
            if proc.poll() is None:
                try:
                    proc.wait(timeout=0.5)
                except Exception:  # noqa: BLE001
                    pass
        if proc.stdin is not None:
            try:
                proc.stdin.close()
            except Exception:  # noqa: BLE001
                pass
        t.join(timeout=0.5)
        if proc.stdout is not None and not t.is_alive():
            try:
                proc.stdout.close()
            except Exception:  # noqa: BLE001
                pass


def _advance_toml_multiline_state(line: str, ml_delim: str | None) -> str | None:
    """Advance TOML multiline string state (`\"\"\"` or `'''`) across a single line."""
    i = 0
    n = len(line)
    in_double = False
    in_single = False
    while i < n:
        if ml_delim == '"""':
            if line[i] == "\\":
                i += 2
                continue
            if line.startswith('"""', i):
                k = i
                while k < n and line[k] == '"':
                    k += 1
                if k - i > 5:
                    raise ValueError("Invalid TOML multiline basic string: >5 consecutive quotes")
                ml_delim = None
                i = k
                continue
            i += 1
        elif ml_delim == "'''":
            if line.startswith("'''", i):
                k = i
                while k < n and line[k] == "'":
                    k += 1
                if k - i > 5:
                    raise ValueError("Invalid TOML multiline literal string: >5 consecutive quotes")
                ml_delim = None
                i = k
                continue
            i += 1
        elif in_double:
            if line[i] == "\\":
                i += 2
                continue
            if line[i] == '"':
                in_double = False
            i += 1
        elif in_single:
            if line[i] == "'":
                in_single = False
            i += 1
        else:
            if line[i] == "#":
                break
            if line.startswith('"""', i):
                ml_delim = '"""'
                i += 3
                continue
            if line.startswith("'''", i):
                ml_delim = "'''"
                i += 3
                continue
            if line[i] == '"':
                in_double = True
            elif line[i] == "'":
                in_single = True
            i += 1
    return ml_delim


def _unescape_toml_basic_string(raw: str) -> str:
    """Unescape a TOML basic string without corrupting non-ASCII UTF-8 characters."""
    out: list[str] = []
    i = 0
    n = len(raw)
    simple = {"b": "\b", "t": "\t", "n": "\n", "f": "\f", "r": "\r", '"': '"', "\\": "\\"}
    while i < n:
        ch = raw[i]
        if ch != "\\" or i + 1 >= n:
            out.append(ch)
            i += 1
            continue
        nxt = raw[i + 1]
        if nxt in simple:
            out.append(simple[nxt])
            i += 2
        elif nxt == "u" and i + 6 <= n:
            out.append(chr(int(raw[i + 2 : i + 6], 16)))
            i += 6
        elif nxt == "U" and i + 10 <= n:
            out.append(chr(int(raw[i + 2 : i + 10], 16)))
            i += 10
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _strip_toml_comment(line: str) -> str:
    """Strip a trailing `# ...` TOML comment while respecting single/double quoted strings."""
    in_double = False
    in_single = False
    escaped = False
    for i, ch in enumerate(line):
        if in_double:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
        elif in_single:
            if ch == "'":
                in_single = False
        else:
            if ch == '"':
                in_double = True
            elif ch == "'":
                in_single = True
            elif ch == "#":
                return line[:i]
    return line


def _is_toml_table_header(line: str) -> bool:
    code = _strip_toml_comment(line).strip()
    return len(code) >= 3 and code.startswith("[") and code.endswith("]")


def _parse_toml_header_segments(code: str) -> list[str] | None:
    """Parse a standard TOML `[a.b."c"]` table header into its unescaped key segments."""
    if not (code.startswith("[") and code.endswith("]") and not code.startswith("[[")):
        return None
    inner = code[1:-1]
    segs: list[str] = []
    i = 0
    n = len(inner)
    while True:
        while i < n and inner[i] in " \t":
            i += 1
        if i >= n:
            return None
        ch = inner[i]
        if ch == '"':
            i += 1
            start = i
            escaped = False
            while i < n:
                c = inner[i]
                if escaped:
                    escaped = False
                elif c == "\\":
                    escaped = True
                elif c == '"':
                    break
                i += 1
            if i >= n or inner[i] != '"':
                return None
            segs.append(_unescape_toml_basic_string(inner[start:i]))
            i += 1
        elif ch == "'":
            i += 1
            start = i
            while i < n and inner[i] != "'":
                i += 1
            if i >= n:
                return None
            segs.append(inner[start:i])
            i += 1
        else:
            start = i
            while i < n and (inner[i].isalnum() or inner[i] in "_-"):
                i += 1
            if i == start:
                return None
            segs.append(inner[start:i])
        while i < n and inner[i] in " \t":
            i += 1
        if i >= n:
            return segs
        if inner[i] != ".":
            return None
        i += 1


def _parse_hooks_state_table_key(line: str) -> str | None:
    """If `line` is a `[hooks.state."<key>"]` (or quoted/spaced) TOML header, return `<key>`."""
    code = _strip_toml_comment(line).strip()
    if not (code.startswith("[") and code.endswith("]") and not code.startswith("[[")):
        return None
    if tomllib is not None:
        try:
            parsed = tomllib.loads(f"{code}\n")
        except Exception:  # noqa: BLE001
            return None
        hooks = parsed.get("hooks")
        if isinstance(hooks, dict):
            state = hooks.get("state")
            if isinstance(state, dict) and len(state) == 1:
                return next(iter(state.keys()))
        return None
    segs = _parse_toml_header_segments(code)
    if segs is not None and len(segs) == 3 and segs[0] == "hooks" and segs[1] == "state":
        return segs[2]
    return None


def _toml_escape_key(key: str) -> str:
    return key.replace("\\", "\\\\").replace('"', '\\"')


def _split_toml_table_ranges(lines: list[str]) -> list[tuple[int, int, str | None]]:
    """Return `(start, end, hooks_state_key_or_None)` for each TOML table block in `lines`."""
    headers: list[tuple[int, str | None]] = []
    ml_delim: str | None = None
    for i, line in enumerate(lines):
        if ml_delim is None and _is_toml_table_header(line):
            headers.append((i, _parse_hooks_state_table_key(line)))
        ml_delim = _advance_toml_multiline_state(line, ml_delim)
    ranges: list[tuple[int, int, str | None]] = []
    for idx, (start, hs_key) in enumerate(headers):
        end = headers[idx + 1][0] if idx + 1 < len(headers) else len(lines)
        ranges.append((start, end, hs_key))
    return ranges


def _is_hooks_state_root_table(line: str) -> bool:
    code = _strip_toml_comment(line).strip()
    if tomllib is not None and code.startswith("[") and code.endswith("]") and not code.startswith("[["):
        try:
            parsed = tomllib.loads(f"{code}\n")
        except Exception:  # noqa: BLE001
            return False
        hooks = parsed.get("hooks")
        if isinstance(hooks, dict) and set(hooks.keys()) == {"state"} and hooks["state"] == {}:
            return True
        return False
    segs = _parse_toml_header_segments(code)
    return segs == ["hooks", "state"]


def _parse_dotted_hooks_state_entry(line: str) -> tuple[str, str, str, str] | None:
    """Parse `"key".enabled = ...` or `"key".trusted_hash = ...` inside `[hooks.state]`.

    Returns `(key, field_name, rhs_code, trailing_comment)` or `None`.
    """
    code_full = _strip_toml_comment(line)
    trailing = line[len(code_full) :]
    if not trailing.endswith("\n"):
        trailing += "\n"
    code = code_full.strip()
    if not code:
        return None
    m = re.match(r'^"((?:[^"\\]|\\.)*)"\s*\.\s*(enabled|"enabled"|\'enabled\'|trusted_hash|"trusted_hash"|\'trusted_hash\')\s*=\s*(.+)$', code)
    if m:
        field = m.group(2).strip("\"'")
        return _unescape_toml_basic_string(m.group(1)), field, m.group(3).strip(), trailing
    m2 = re.match(r"^'([^']*)'\s*\.\s*(enabled|\"enabled\"|'enabled'|trusted_hash|\"trusted_hash\"|'trusted_hash')\s*=\s*(.+)$", code)
    if m2:
        field = m2.group(2).strip("\"'")
        return m2.group(1), field, m2.group(3).strip(), trailing
    return None


def _parse_inline_hooks_state_entry(line: str) -> tuple[str, str, str] | None:
    """Parse `"key" = { ... }` or `'key' = { ... }` inside `[hooks.state]`.

    Returns `(key, rhs_code, trailing_comment)` or `None`.
    """
    code_full = _strip_toml_comment(line)
    trailing = line[len(code_full) :]
    if not trailing.endswith("\n"):
        trailing += "\n"
    code = code_full.strip()
    if not code:
        return None
    m = re.match(r'^"((?:[^"\\]|\\.)*)"\s*=\s*(.+)$', code)
    if m:
        return _unescape_toml_basic_string(m.group(1)), m.group(2).strip(), trailing
    m2 = re.match(r"^'([^']*)'\s*=\s*(.+)$", code)
    if m2:
        return m2.group(1), m2.group(2).strip(), trailing
    return None


def _upsert_inline_table_trust(rhs_code: str, current_hash: str) -> str:
    """Update or insert `trusted_hash` inside a TOML inline table `{ ... }` while preserving `enabled`."""
    stripped = rhs_code.strip()
    if not (stripped.startswith("{") and stripped.endswith("}")):
        return f'{{ enabled = true, trusted_hash = "{current_hash}" }}'
    inner = stripped[1:-1].strip()
    hash_pat = re.compile(r"""((?:trusted_hash|"trusted_hash"|'trusted_hash')\s*=\s*)(?:"(?:[^"\\]|\\.)*"|'[^']*')""")
    if hash_pat.search(inner):
        new_inner = hash_pat.sub(lambda m: f'{m.group(1)}"{current_hash}"', inner, count=1)
    else:
        sep = ", " if inner else ""
        new_inner = f'{inner}{sep}trusted_hash = "{current_hash}"'
    enabled_pat = re.compile(r"""(?:^|,\s*)(?:enabled|"enabled"|'enabled')\s*=""")
    if not enabled_pat.search(new_inner):
        sep = ", " if new_inner else ""
        new_inner = f"enabled = true{sep}{new_inner}"
    return f"{{ {new_inner} }}"


def _write_atomic_preserving_mode_bytes(path: Path, data: bytes) -> None:
    orig_mode: int | None = None
    if path.exists():
        try:
            orig_mode = stat.S_IMODE(path.stat().st_mode)
        except OSError:
            orig_mode = None
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    if os.name != "nt":
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            if orig_mode is not None:
                os.chmod(tmp, orig_mode)
        except Exception:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise
    else:
        tmp.write_bytes(data)
    os.replace(tmp, path)


def _write_atomic_preserving_mode(path: Path, text: str) -> None:
    _write_atomic_preserving_mode_bytes(path, text.encode("utf-8"))


def _validate_toml_fallback(text: str) -> None:
    """Best-effort TOML validation when `tomllib` is unavailable (Python 3.10 fallback)."""
    ml_delim: str | None = None
    seen_hooks_state_keys: set[str] = set()
    seen_dotted_fields: dict[str, set[str]] = {}
    in_hooks_state_root = False
    bracket_depth = 0
    for line in text.splitlines():
        if ml_delim is None:
            code = _strip_toml_comment(line).strip()
            if code:
                if bracket_depth == 0 and code.startswith("["):
                    if not code.endswith("]"):
                        raise ValueError(f"Invalid TOML table header: {code}")
                    in_hooks_state_root = _is_hooks_state_root_table(line)
                    hs_key = _parse_hooks_state_table_key(line)
                    if hs_key is not None:
                        if hs_key in seen_hooks_state_keys or hs_key in seen_dotted_fields:
                            raise ValueError(f"Duplicate hooks.state key: {hs_key}")
                        seen_hooks_state_keys.add(hs_key)
                elif bracket_depth == 0:
                    if "=" not in code:
                        raise ValueError(f"Invalid TOML assignment: {code}")
                    if in_hooks_state_root:
                        entry = _parse_inline_hooks_state_entry(line)
                        if entry is not None:
                            if entry[0] in seen_hooks_state_keys or entry[0] in seen_dotted_fields:
                                raise ValueError(f"Duplicate hooks.state key: {entry[0]}")
                            seen_hooks_state_keys.add(entry[0])
                        else:
                            dotted = _parse_dotted_hooks_state_entry(line)
                            if dotted is not None:
                                dk, df, _, _ = dotted
                                if dk in seen_hooks_state_keys or df in seen_dotted_fields.get(dk, set()):
                                    raise ValueError(f"Duplicate hooks.state dotted key: {dk}.{df}")
                                seen_dotted_fields.setdefault(dk, set()).add(df)
        # Advance multiline string state AND bracket depth together so a `]` after closing
        # `"""` / `'''` on the same line properly closes the enclosing array.
        i = 0
        n = len(line)
        in_d = False
        in_s = False
        while i < n:
            if ml_delim == '"""':
                if line[i] == "\\":
                    i += 2
                    continue
                if line.startswith('"""', i):
                    k = i
                    while k < n and line[k] == '"':
                        k += 1
                    if k - i > 5:
                        raise ValueError("Invalid TOML multiline basic string: >5 consecutive quotes")
                    ml_delim = None
                    i = k
                    continue
                i += 1
            elif ml_delim == "'''":
                if line.startswith("'''", i):
                    k = i
                    while k < n and line[k] == "'":
                        k += 1
                    if k - i > 5:
                        raise ValueError("Invalid TOML multiline literal string: >5 consecutive quotes")
                    ml_delim = None
                    i = k
                    continue
                i += 1
            elif in_d:
                if line[i] == "\\":
                    i += 2
                    continue
                if line[i] == '"':
                    in_d = False
                i += 1
            elif in_s:
                if line[i] == "'":
                    in_s = False
                i += 1
            else:
                if line[i] == "#":
                    break
                if line.startswith('"""', i):
                    ml_delim = '"""'
                    i += 3
                    continue
                if line.startswith("'''", i):
                    ml_delim = "'''"
                    i += 3
                    continue
                if line[i] == '"':
                    in_d = True
                elif line[i] == "'":
                    in_s = True
                elif line[i] in "[{":
                    bracket_depth += 1
                elif line[i] in "]}":
                    bracket_depth = max(0, bracket_depth - 1)
                i += 1
    if ml_delim is not None:
        raise ValueError(f"Unclosed TOML multiline string ({ml_delim})")
    if bracket_depth != 0:
        raise ValueError("Unclosed TOML array or inline table")


def _write_validated_toml(cfg_path: Path, text: str) -> None:
    if tomllib is not None:
        tomllib.loads(text)
    else:
        _validate_toml_fallback(text)
    _write_atomic_preserving_mode(cfg_path, text)


def _upsert_codex_hook_trust(
    codex_home: Path,
    trusted_pairs: list[tuple[str, str]],
) -> Path:
    """TOML-aware upsert of `[hooks.state."<key>"]` trust entries, preserving existing `enabled` & comments."""
    cfg_path = codex_home / "config.toml"
    content = cfg_path.read_text(encoding="utf-8") if cfg_path.is_file() else ""
    lines = content.splitlines(keepends=True)

    enabled_key_re = re.compile(r"""^(?:enabled|"enabled"|'enabled')\s*=""")
    hash_key_re = re.compile(r"""^(?:trusted_hash|"trusted_hash"|'trusted_hash')\s*=""")

    for key, current_hash in trusted_pairs:
        matched_range: tuple[int, int] | None = None
        inline_match: tuple[int, str, str] | None = None
        dotted_matches: list[tuple[int, str, str]] = []
        dotted_table_end: int | None = None
        for start, end, hs_key in _split_toml_table_ranges(lines):
            if hs_key == key:
                matched_range = (start, end)
                break
            if hs_key is None and _is_hooks_state_root_table(lines[start]):
                ml_delim_scan: str | None = None
                for j in range(start + 1, end):
                    if ml_delim_scan is None:
                        entry = _parse_inline_hooks_state_entry(lines[j])
                        if entry is not None and entry[0] == key:
                            inline_match = (j, entry[1], entry[2])
                            break
                        dotted = _parse_dotted_hooks_state_entry(lines[j])
                        if dotted is not None and dotted[0] == key:
                            dotted_matches.append((j, dotted[1], dotted[3]))
                            dotted_table_end = end
                    ml_delim_scan = _advance_toml_multiline_state(lines[j], ml_delim_scan)
                if inline_match is not None or dotted_matches:
                    break

        if inline_match is not None:
            line_idx, rhs_code, trailing = inline_match
            new_rhs = _upsert_inline_table_trust(rhs_code, current_hash)
            sep = " " if trailing.startswith("#") else ""
            lines[line_idx] = f'"{_toml_escape_key(key)}" = {new_rhs}{sep}{trailing}'
        elif dotted_matches:
            has_enabled = any(f == "enabled" for _, f, _ in dotted_matches)
            replaced_hash = False
            for line_idx, field, trailing in dotted_matches:
                if field == "trusted_hash":
                    sep = " " if trailing.startswith("#") else ""
                    lines[line_idx] = f'"{_toml_escape_key(key)}".trusted_hash = "{current_hash}"{sep}{trailing}'
                    replaced_hash = True
            insert_at = dotted_matches[-1][0] + 1
            if insert_at > 0 and not lines[insert_at - 1].endswith("\n"):
                lines[insert_at - 1] = lines[insert_at - 1] + "\n"
            if not has_enabled:
                lines.insert(insert_at, f'"{_toml_escape_key(key)}".enabled = true\n')
                insert_at += 1
            if not replaced_hash:
                lines.insert(insert_at, f'"{_toml_escape_key(key)}".trusted_hash = "{current_hash}"\n')
        elif matched_range is not None:
            start, end = matched_range
            block = list(lines[start:end])
            has_enabled = False
            replaced_hash = False
            ml_delim: str | None = None
            for j in range(1, len(block)):
                if ml_delim is None:
                    code = _strip_toml_comment(block[j]).strip()
                    if enabled_key_re.match(code):
                        has_enabled = True
                    elif hash_key_re.match(code):
                        comment_pos = len(_strip_toml_comment(block[j]))
                        trailing_comment = block[j][comment_pos:] if comment_pos < len(block[j]) else "\n"
                        if not trailing_comment.endswith("\n"):
                            trailing_comment += "\n"
                        sep = " " if trailing_comment.startswith("#") else ""
                        block[j] = f'trusted_hash = "{current_hash}"{sep}{trailing_comment}'
                        replaced_hash = True
                ml_delim = _advance_toml_multiline_state(block[j], ml_delim)
            insert_at = len(block)
            while insert_at > 1 and not block[insert_at - 1].strip():
                insert_at -= 1
            if insert_at > 0 and not block[insert_at - 1].endswith("\n"):
                block[insert_at - 1] = block[insert_at - 1] + "\n"
            if not has_enabled:
                block.insert(insert_at, "enabled = true\n")
                insert_at += 1
            if not replaced_hash:
                block.insert(insert_at, f'trusted_hash = "{current_hash}"\n')
            lines[start:end] = block
        else:
            header = f'[hooks.state."{_toml_escape_key(key)}"]'
            new_block = [
                f"{header}\n",
                "enabled = true\n",
                f'trusted_hash = "{current_hash}"\n',
            ]
            if lines and not lines[-1].endswith("\n"):
                lines[-1] = lines[-1] + "\n"
            if lines and lines[-1].strip():
                lines.append("\n")
            lines.extend(new_block)

    _write_validated_toml(cfg_path, "".join(lines))
    return cfg_path


def _update_codex_hook_trust_after_uninstall(
    codex_home: Path,
    removed_keys: set[str],
    key_migrations: dict[str, str],
) -> None:
    """Remove deleted hook trust blocks and migrate shifted keys for remaining hooks (e.g. Orca)."""
    cfg_path = codex_home / "config.toml"
    if not cfg_path.is_file() or (not removed_keys and not key_migrations):
        return
    lines = cfg_path.read_text(encoding="utf-8").splitlines(keepends=True)
    ranges = _split_toml_table_ranges(lines)
    if not ranges:
        return

    out: list[str] = []
    cursor = 0
    for start, end, hs_key in ranges:
        if start > cursor:
            out.extend(lines[cursor:start])
        if hs_key is not None and hs_key in removed_keys:
            pass  # drop removed CCG hook trust block
        elif hs_key is not None and hs_key in key_migrations:
            new_key = key_migrations[hs_key]
            block = list(lines[start:end])
            # Preserve any trailing comment on the header line.
            comment_pos = len(_strip_toml_comment(block[0]))
            trailing = block[0][comment_pos:] if comment_pos < len(block[0]) else "\n"
            if not trailing.endswith("\n"):
                trailing += "\n"
            sep = " " if trailing.startswith("#") else ""
            block[0] = f'[hooks.state."{_toml_escape_key(new_key)}"]{sep}{trailing}'
            out.extend(block)
        elif hs_key is None and _is_hooks_state_root_table(lines[start]):
            # Handle inline-table and dotted-key entries under `[hooks.state]`.
            out.append(lines[start])
            ml_delim: str | None = None
            for j in range(start + 1, end):
                line = lines[j]
                if ml_delim is None:
                    entry = _parse_inline_hooks_state_entry(line)
                    if entry is not None:
                        entry_key, rhs_code, trailing = entry
                        if entry_key in removed_keys:
                            ml_delim = _advance_toml_multiline_state(line, ml_delim)
                            continue
                        if entry_key in key_migrations:
                            new_key = key_migrations[entry_key]
                            sep = " " if trailing.startswith("#") else ""
                            out.append(f'"{_toml_escape_key(new_key)}" = {rhs_code}{sep}{trailing}')
                            ml_delim = _advance_toml_multiline_state(line, ml_delim)
                            continue
                    else:
                        dotted = _parse_dotted_hooks_state_entry(line)
                        if dotted is not None:
                            entry_key, field, rhs_code, trailing = dotted
                            if entry_key in removed_keys:
                                ml_delim = _advance_toml_multiline_state(line, ml_delim)
                                continue
                            if entry_key in key_migrations:
                                new_key = key_migrations[entry_key]
                                sep = " " if trailing.startswith("#") else ""
                                out.append(f'"{_toml_escape_key(new_key)}".{field} = {rhs_code}{sep}{trailing}')
                                ml_delim = _advance_toml_multiline_state(line, ml_delim)
                                continue
                out.append(line)
                ml_delim = _advance_toml_multiline_state(line, ml_delim)
        else:
            out.extend(lines[start:end])
        cursor = end
    if cursor < len(lines):
        out.extend(lines[cursor:])

    _write_validated_toml(cfg_path, "".join(out))


def _match_owned_hooks_list_items(
    hook_items: list[dict[str, Any]],
    hooks_path: Path,
    expected_commands: dict[str, str],
) -> dict[str, dict[str, Any]]:
    """Return `{event_name: hook_item}` matching exact sourcePath, eventName, and command."""
    hooks_path_norm = str(hooks_path.resolve(strict=False))
    matched: dict[str, dict[str, Any]] = {}
    for event_name, expected_cmd in expected_commands.items():
        expected_wire_event = CODEX_EVENT_NAME_MAP[event_name]
        for item in hook_items:
            src_path = str(Path(str(item.get("sourcePath") or "")).resolve(strict=False))
            if src_path != hooks_path_norm:
                continue
            if str(item.get("eventName") or "") != expected_wire_event:
                continue
            if str(item.get("command") or "").strip() == expected_cmd:
                matched[event_name] = item
                break
    return matched


def _install_codex(
    codex_home: Path,
    *,
    mode: str,
    python_exe: str | None,
    overwrite_config: bool,
) -> str:
    codex_home.mkdir(parents=True, exist_ok=True)
    if mode == "copy":
        dest = codex_home / PLUGIN_NAME
        dest.mkdir(parents=True, exist_ok=True)
        for fname in ("guard_config.json", "README.md"):
            src = REPO_ROOT / fname
            dst = dest / fname
            if fname == "guard_config.json" and dst.exists() and not overwrite_config:
                continue
            shutil.copy2(src, dst)
        dst_scripts = dest / "scripts"
        dst_scripts.mkdir(parents=True, exist_ok=True)
        for py_file in (REPO_ROOT / "scripts").glob("*.py"):
            if py_file.name.startswith("test_"):
                continue
            shutil.copy2(py_file, dst_scripts / py_file.name)
        scripts_root = dest
    else:
        scripts_root = REPO_ROOT

    entries = _codex_hook_entries(scripts_root, python_exe)
    hooks_path = _merge_codex_hooks_json(codex_home, entries)

    # Register official Codex hook trust hashes via `codex app-server` hooks/list.
    hook_items, rpc_err = _query_codex_hooks_list(codex_home)
    expected_cmds = {ev: str(e["command"]).strip() for ev, e in entries.items()}
    matched = _match_owned_hooks_list_items(hook_items, hooks_path, expected_cmds)
    trusted_pairs: list[tuple[str, str]] = []
    for event_name in CODEX_HOOK_SCRIPTS:
        item = matched.get(event_name)
        if item is None:
            continue
        key = str(item.get("key") or "").strip()
        chash = str(item.get("currentHash") or "").strip()
        if key and chash:
            trusted_pairs.append((key, chash))

    if len(trusted_pairs) == len(entries):
        _upsert_codex_hook_trust(codex_home, trusted_pairs)
        trust_note = f"trusted {len(trusted_pairs)}/{len(entries)} hooks in config.toml"
    elif trusted_pairs:
        _upsert_codex_hook_trust(codex_home, trusted_pairs)
        trust_note = f"WARNING: trusted only {len(trusted_pairs)}/{len(entries)} hooks ({rpc_err or 'partial match'})"
    else:
        trust_note = (
            f"WARNING: could not auto-trust via codex app-server ({rpc_err or 'no matching hooks'})"
        )
    return f"codex installed ({mode}) -> {hooks_path} ({trust_note})"


def _is_link_or_junction(p: Path) -> bool:
    """Return True if `p` is a POSIX symlink or Windows symlink/junction/reparse point."""
    try:
        st = os.lstat(p)
    except OSError:
        return False
    if stat.S_ISLNK(st.st_mode):
        return True
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x0400)
    attrs = getattr(st, "st_file_attributes", 0)
    return bool(os.name == "nt" and (attrs & reparse))


def _invalidate_codex_timers(codex_home: Path, *, purge: bool) -> int:
    raw_default_state_dir = codex_home / ".cold-cache-guard-state"
    state_dirs: list[Path] = []
    seen_resolved: set[Path] = set()
    if not _is_link_or_junction(raw_default_state_dir):
        state_dirs.append(raw_default_state_dir)
        seen_resolved.add(raw_default_state_dir.resolve(strict=False))
    plugin_data_raw = (os.environ.get("PLUGIN_DATA") or "").strip()
    if plugin_data_raw:
        raw_pd = Path(plugin_data_raw).expanduser()
        if not _is_link_or_junction(raw_pd):
            pd_resolved = raw_pd.resolve(strict=False)
            if pd_resolved not in seen_resolved:
                state_dirs.append(raw_pd)
                seen_resolved.add(pd_resolved)

    removed = 0
    for state_dir in state_dirs:
        if _is_link_or_junction(state_dir) or not state_dir.is_dir():
            continue
        timers_dir = state_dir / "timers"
        if _is_link_or_junction(timers_dir) or not timers_dir.is_dir():
            continue
        for tf in timers_dir.glob("*.json"):
            if _is_link_or_junction(tf) or not tf.is_file():
                continue
            try:
                spec = json.loads(tf.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001
                continue
            # Only delete Codex timers; never delete Antigravity timers even if
            # PLUGIN_DATA points to the default Codex state directory.
            if isinstance(spec, dict) and spec.get("provider") == "codex":
                try:
                    tf.unlink()
                    removed += 1
                except OSError:
                    pass
    if purge:
        # Remove Codex-owned bypass state in BOTH default state dir and custom PLUGIN_DATA,
        # without ever touching Antigravity's `bypass_state.json` in a shared PLUGIN_DATA dir.
        for state_dir in state_dirs:
            if _is_link_or_junction(state_dir) or not state_dir.is_dir():
                continue
            for fname in ("codex_bypass_state.json", "codex_bypass_state.json.lock"):
                fp = state_dir / fname
                if fp.is_file() and not _is_link_or_junction(fp):
                    try:
                        fp.unlink()
                    except OSError:
                        pass
        if not _is_link_or_junction(raw_default_state_dir) and raw_default_state_dir.is_dir():
            # Only prune empty timer/state directories; never delete surviving non-Codex timers.
            timers_dir = raw_default_state_dir / "timers"
            if timers_dir.is_dir() and not _is_link_or_junction(timers_dir):
                try:
                    if not any(timers_dir.iterdir()):
                        timers_dir.rmdir()
                except OSError:
                    pass
            for fname in (
                "guard_state.json",
                "guard_state.json.lock",
            ):
                fp = raw_default_state_dir / fname
                if fp.is_file() and not _is_link_or_junction(fp):
                    try:
                        fp.unlink()
                    except OSError:
                        pass
            try:
                if not any(raw_default_state_dir.iterdir()):
                    raw_default_state_dir.rmdir()
            except OSError:
                pass
    return removed


def _uninstall_codex(codex_home: Path, *, purge: bool) -> str:
    hooks_path = codex_home / "hooks.json"
    removed_keys: set[str] = set()
    key_migrations: dict[str, str] = {}

    if hooks_path.is_file():
        hooks_path_norm = str(hooks_path.resolve(strict=False))
        orig_hooks_bytes = hooks_path.read_bytes()
        try:
            data = json.loads(orig_hooks_bytes.decode("utf-8"))
        except Exception:  # noqa: BLE001
            data = {}
        hooks_map = data.get("hooks") if isinstance(data, dict) else None
        changed = False
        expected_removed_count = 0
        expected_surviving_in_modified_events = 0
        modified_wire_events: set[str] = set()
        if isinstance(hooks_map, dict):
            for event_name in list(CODEX_HOOK_SCRIPTS.keys()):
                groups = hooks_map.get(event_name)
                if not isinstance(groups, list):
                    continue
                new_groups = []
                event_removed_any = False
                for grp in groups:
                    if isinstance(grp, dict) and isinstance(grp.get("hooks"), list):
                        kept = [
                            h
                            for h in grp["hooks"]
                            if not _is_owned_codex_hook(event_name, h, codex_home=codex_home)
                        ]
                        removed_here = len(grp["hooks"]) - len(kept)
                        if removed_here > 0:
                            changed = True
                            event_removed_any = True
                            expected_removed_count += removed_here
                        if kept:
                            grp = dict(grp)
                            grp["hooks"] = kept
                            new_groups.append(grp)
                    else:
                        new_groups.append(grp)
                if event_removed_any and new_groups:
                    modified_wire_events.add(CODEX_EVENT_NAME_MAP[event_name])
                    for grp in new_groups:
                        if isinstance(grp, dict) and isinstance(grp.get("hooks"), list):
                            expected_surviving_in_modified_events += len(grp["hooks"])
                if new_groups:
                    hooks_map[event_name] = new_groups
                elif event_name in hooks_map:
                    del hooks_map[event_name]
                    changed = True

        surviving_in_modified_events = expected_surviving_in_modified_events > 0
        before_items, before_err = _query_codex_hooks_list(codex_home)
        if changed and surviving_in_modified_events and before_err:
            raise RuntimeError(
                f"codex uninstall aborted before editing {hooks_path}: "
                f"cannot snapshot surviving third-party hooks ({before_err})"
            )

        before_other_by_sig: dict[tuple[str, str, str], list[str]] = {}
        before_surviving_in_modified = 0
        wire_to_event = {v: k for k, v in CODEX_EVENT_NAME_MAP.items()}
        for item in before_items:
            src_path = str(Path(str(item.get("sourcePath") or "")).resolve(strict=False))
            if src_path != hooks_path_norm:
                continue
            wire_ev = str(item.get("eventName") or "")
            ev_name = wire_to_event.get(wire_ev, "")
            key = str(item.get("key") or "").strip()
            if ev_name and _is_owned_codex_hook(ev_name, item, codex_home=codex_home):
                if key:
                    removed_keys.add(key)
            elif key:
                sig = (wire_ev, str(item.get("command") or ""), str(item.get("currentHash") or ""))
                before_other_by_sig.setdefault(sig, []).append(key)
                if wire_ev in modified_wire_events:
                    before_surviving_in_modified += 1

        if changed and surviving_in_modified_events and (
            before_surviving_in_modified < expected_surviving_in_modified_events
            or len(removed_keys) < expected_removed_count
        ):
            raise RuntimeError(
                f"codex uninstall aborted before editing {hooks_path}: "
                f"incomplete pre-edit snapshot (managed={len(removed_keys)}/{expected_removed_count}, "
                f"surviving={before_surviving_in_modified}/{expected_surviving_in_modified_events})"
            )

        if changed:
            _write_atomic_preserving_mode(hooks_path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")
            # Detect any index shifts for surviving third-party hooks (e.g., Orca) so their
            # trust keys in config.toml are migrated seamlessly. Roll back byte-for-byte if verification fails.
            after_items, after_err = _query_codex_hooks_list(codex_home)
            if surviving_in_modified_events and after_err:
                _write_atomic_preserving_mode_bytes(hooks_path, orig_hooks_bytes)
                raise RuntimeError(
                    f"codex uninstall rolled back {hooks_path}: "
                    f"cannot verify surviving third-party hooks after edit ({after_err})"
                )
            matched_surviving_in_modified = 0
            for item in after_items:
                src_path = str(Path(str(item.get("sourcePath") or "")).resolve(strict=False))
                if src_path != hooks_path_norm:
                    continue
                wire_ev = str(item.get("eventName") or "")
                new_key = str(item.get("key") or "").strip()
                sig = (
                    wire_ev,
                    str(item.get("command") or ""),
                    str(item.get("currentHash") or ""),
                )
                old_list = before_other_by_sig.get(sig)
                if old_list and new_key:
                    old_key = old_list.pop(0)
                    if wire_ev in modified_wire_events:
                        matched_surviving_in_modified += 1
                    if old_key != new_key:
                        key_migrations[old_key] = new_key
            if surviving_in_modified_events and matched_surviving_in_modified < expected_surviving_in_modified_events:
                _write_atomic_preserving_mode_bytes(hooks_path, orig_hooks_bytes)
                raise RuntimeError(
                    f"codex uninstall rolled back {hooks_path}: "
                    f"incomplete post-edit snapshot ({matched_surviving_in_modified}/{expected_surviving_in_modified_events} surviving hooks)"
                )

    try:
        _update_codex_hook_trust_after_uninstall(codex_home, removed_keys, key_migrations)
    except Exception:
        if hooks_path.is_file() and "changed" in locals() and changed:
            _write_atomic_preserving_mode_bytes(hooks_path, orig_hooks_bytes)
        raise
    cleared_timers = _invalidate_codex_timers(codex_home, purge=purge)

    dest = codex_home / PLUGIN_NAME
    if dest.is_dir() and not _is_link_or_junction(dest):
        scripts_dir = dest / "scripts"
        if scripts_dir.is_dir() and not _is_link_or_junction(scripts_dir):
            for src_py in (REPO_ROOT / "scripts").glob("*.py"):
                if src_py.name.startswith("test_"):
                    continue
                fp = scripts_dir / src_py.name
                if fp.is_file() or fp.is_symlink():
                    try:
                        fp.unlink()
                    except OSError:
                        pass
            pycache = scripts_dir / "__pycache__"
            if pycache.is_dir() and not _is_link_or_junction(pycache):
                shutil.rmtree(pycache, ignore_errors=True)
            try:
                if not any(scripts_dir.iterdir()):
                    scripts_dir.rmdir()
            except OSError:
                pass
        if purge:
            for fname in ("guard_config.json", "README.md"):
                fp = dest / fname
                if fp.is_file() and not _is_link_or_junction(fp):
                    try:
                        fp.unlink()
                    except OSError:
                        pass
            try:
                if not any(dest.iterdir()):
                    dest.rmdir()
            except OSError:
                pass

    return (
        f"codex uninstalled from {codex_home} "
        f"(removed {len(removed_keys)} trust entries, migrated {len(key_migrations)}, "
        f"cleared {cleared_timers} armed timers)"
    )


def _check_codex(codex_home: Path) -> tuple[bool, str]:
    hooks_path = codex_home / "hooks.json"
    if not hooks_path.is_file():
        return False, f"{hooks_path} missing"
    try:
        data = json.loads(hooks_path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        return False, f"hooks.json unreadable ({exc})"
    hooks_map = data.get("hooks") if isinstance(data, dict) else {}
    found_cmds: dict[str, str] = {}
    for event_name in CODEX_HOOK_SCRIPTS:
        groups = hooks_map.get(event_name) if isinstance(hooks_map, dict) else []
        if not isinstance(groups, list):
            continue
        for grp in groups:
            if not isinstance(grp, dict) or not isinstance(grp.get("hooks"), list):
                continue
            for h in grp["hooks"]:
                if _is_owned_codex_hook(event_name, h, codex_home=codex_home):
                    cmd = str(h.get("command") or "").strip()
                    parts = shlex.split(cmd, posix=(os.name != "nt"))
                    if len(parts) < 2 or not Path(parts[1].strip('"')).is_file():
                        return False, f"{event_name} script missing: {cmd}"
                    exe = parts[0].strip('"')
                    if not (Path(exe).is_file() or shutil.which(exe) is not None):
                        return False, f"{event_name} runner not found: {exe}"
                    found_cmds[event_name] = cmd
                    break
            if event_name in found_cmds:
                break
    if len(found_cmds) < len(CODEX_HOOK_SCRIPTS):
        missing = sorted(set(CODEX_HOOK_SCRIPTS.keys()) - set(found_cmds.keys()))
        return False, f"missing hooks: {', '.join(missing)}"

    items, rpc_err = _query_codex_hooks_list(codex_home)
    if rpc_err:
        return False, f"codex app-server hooks/list failed: {rpc_err}"
    matched = _match_owned_hooks_list_items(items, hooks_path, found_cmds)
    if len(matched) < len(CODEX_HOOK_SCRIPTS):
        missing_rpc = sorted(set(CODEX_HOOK_SCRIPTS.keys()) - set(matched.keys()))
        return False, f"hooks not registered in codex hooks/list: {', '.join(missing_rpc)}"
    untrusted = [
        f"{ev}={it.get('trustStatus')}/enabled={it.get('enabled')}"
        for ev, it in matched.items()
        if it.get("trustStatus") != "trusted" or it.get("enabled") is not True
    ]
    if untrusted:
        return False, f"hooks untrusted/disabled: {', '.join(untrusted)}"
    return True, f"{len(matched)}/{len(CODEX_HOOK_SCRIPTS)} hooks OK & trusted"


def run_check(
    *,
    extra_targets: list[str] = (),
    include_gemini: bool = True,
    check_codex: bool = False,
    codex_only: bool = False,
    codex_home: Path | None = None,
) -> int:
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import common  # noqa: PLC0415

    t3_homes = _discover_t3_homes()
    targets = [] if codex_only else discover_plugin_dirs(extra_targets=extra_targets, include_gemini=include_gemini)

    print(f"OS / Python : {platform.system()} {platform.release()} / Python {platform.python_version()} ({sys.executable})")
    print(f"T3 homes    : {', '.join(str(p) for p in t3_homes) or 'none detected'}")
    for h in t3_homes:
        db = h / "userdata" / "statev2.sqlite"
        rt = h / "userdata" / "server-runtime.json"
        print(f"  - {h}: statev2.sqlite={'OK' if db.is_file() else 'missing'}, server-runtime.json={'OK' if rt.is_file() else 'missing'}")

    all_ok = True
    any_installed = False
    if not codex_only:
        print("Plugin dirs :")
        for d in targets:
            dest = d / PLUGIN_NAME
            if dest.is_symlink():
                status = f"symlink -> {dest.resolve(strict=False)}"
                installed = dest.is_dir()
            elif dest.is_dir():
                status = "installed (directory)"
                installed = True
            else:
                status = "not installed"
                installed = False

            if not installed:
                print(f"  - {dest}: {status}")
                continue

            any_installed = True
            cfg_path = dest / "guard_config.json"
            cfg = common.load_config(cfg_path)
            t3_bin = common.resolve_t3_bin(cfg)
            hooks_ok, hooks_msg = _check_hooks_runnable(dest)
            if not t3_bin or not hooks_ok:
                all_ok = False
            print(
                f"  - {dest}: {status} | hooks={hooks_msg} | t3={t3_bin or 'NOT FOUND'}"
            )

    if check_codex or codex_only or (codex_home is not None and (codex_home / "hooks.json").is_file()):
        ch = codex_home or resolve_codex_home()
        codex_ok, codex_msg = _check_codex(ch)
        print(f"Codex hooks : {ch / 'hooks.json'} | {codex_msg}")
        if not codex_ok:
            all_ok = False

    if not any_installed and not check_codex and not codex_only:
        cfg = common.load_config(REPO_ROOT / "guard_config.json")
        t3_bin = common.resolve_t3_bin(cfg)
        print(f"t3 CLI      : {t3_bin or 'NOT FOUND (set t3_bin in guard_config.json or T3_BIN env var)'}")
        return 0 if t3_bin else 1

    return 0 if all_ok else 1


def main() -> int:
    default_mode = "copy" if os.name == "nt" else "symlink"
    parser = argparse.ArgumentParser(
        description="Install, diagnose, or uninstall cold-cache-guard for Antigravity / T3 Code."
    )
    parser.add_argument(
        "--mode",
        choices=("symlink", "copy"),
        default=default_mode,
        help=f"Install mode (default: {default_mode}). Copy mode pins the Python executable in hooks.json.",
    )
    parser.add_argument(
        "--target",
        action="append",
        default=[],
        help="Additional plugins directory to install into (can be passed multiple times).",
    )
    parser.add_argument(
        "--no-gemini",
        action="store_true",
        help="Skip ~/.gemini/config/plugins and only target T3 Code Antigravity provider dirs.",
    )
    parser.add_argument(
        "--python",
        default="",
        help="Explicit Python executable for hooks.json (copy mode). Defaults to current sys.executable on Windows/macOS.",
    )
    parser.add_argument(
        "--overwrite-config",
        action="store_true",
        help="Overwrite existing guard_config.json in copy mode.",
    )
    parser.add_argument(
        "--backup",
        action="store_true",
        help="Back up existing non-symlink plugin directories before symlink install.",
    )
    parser.add_argument(
        "--codex",
        action="store_true",
        help="Also install/check/uninstall Codex hooks in $CODEX_HOME/hooks.json & config.toml.",
    )
    parser.add_argument(
        "--codex-only",
        action="store_true",
        help="Only install/check/uninstall Codex hooks (skip Antigravity plugin dirs).",
    )
    parser.add_argument(
        "--codex-home",
        default="",
        help="Explicit CODEX_HOME directory (defaults to $CODEX_HOME or ~/.codex).",
    )
    parser.add_argument("--check", action="store_true", help="Run environment & installation diagnostics only.")
    parser.add_argument("--uninstall", action="store_true", help="Uninstall cold-cache-guard from discovered plugin dirs.")
    parser.add_argument(
        "--purge",
        action="store_true",
        help="With --uninstall, also delete user guard_config.json and .state/ inside directory installs.",
    )
    args = parser.parse_args()

    want_codex = bool(args.codex or args.codex_only or args.codex_home.strip())
    codex_home = resolve_codex_home(args.codex_home) if want_codex else None

    if args.check:
        return run_check(
            extra_targets=args.target,
            include_gemini=not args.no_gemini,
            check_codex=want_codex,
            codex_only=bool(args.codex_only),
            codex_home=codex_home,
        )

    targets = (
        []
        if args.codex_only
        else discover_plugin_dirs(
            extra_targets=args.target,
            include_gemini=not args.no_gemini,
        )
    )
    if not targets and not want_codex:
        print("No Antigravity or T3 Code plugin directories found. Pass --target <plugins_dir>.", file=sys.stderr)
        return 1

    if args.uninstall:
        for d in targets:
            print(_uninstall_one(d, purge=args.purge))
        if want_codex and codex_home is not None:
            try:
                print(_uninstall_codex(codex_home, purge=args.purge))
            except RuntimeError as exc:
                print(f"ERROR: {exc}", file=sys.stderr)
                return 1
        return 0

    conflicts = _preflight_targets(targets, mode=args.mode, backup=args.backup)
    if conflicts:
        for msg in conflicts:
            print(f"ERROR: {msg}", file=sys.stderr)
        return 1

    python_exe: str | None = None
    if args.python.strip():
        python_exe = _resolve_python_exe(args.python)
    elif args.mode == "copy" and (os.name == "nt" or sys.platform == "darwin"):
        python_exe = _resolve_python_exe("")

    for d in targets:
        msg = _install_one(
            d,
            mode=args.mode,
            python_exe=python_exe,
            overwrite_config=args.overwrite_config,
            backup=args.backup,
        )
        print(msg)

    if want_codex and codex_home is not None:
        print(
            _install_codex(
                codex_home,
                mode=args.mode,
                python_exe=python_exe,
                overwrite_config=args.overwrite_config,
            )
        )

    print("\nDone! Run `python3 install.py --check` (or `python install.py --check` on Windows) to verify.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
