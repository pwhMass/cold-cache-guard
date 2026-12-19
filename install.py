#!/usr/bin/env python3
"""Cross-platform installer and doctor for cold-cache-guard (Linux / macOS / Windows)."""

from __future__ import annotations

import argparse
import json
import os
import platform
import shlex
import shutil
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent
PLUGIN_NAME = "cold-cache-guard"
INSTALL_FILES = ("plugin.json", "hooks.json", "guard_config.json", "README.md")
MANAGED_TOP_FILES = ("plugin.json", "hooks.json", "README.md")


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


def run_check(*, extra_targets: list[str] = (), include_gemini: bool = True) -> int:
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import common  # noqa: PLC0415

    t3_homes = _discover_t3_homes()
    targets = discover_plugin_dirs(extra_targets=extra_targets, include_gemini=include_gemini)

    print(f"OS / Python : {platform.system()} {platform.release()} / Python {platform.python_version()} ({sys.executable})")
    print(f"T3 homes    : {', '.join(str(p) for p in t3_homes) or 'none detected'}")
    for h in t3_homes:
        db = h / "userdata" / "statev2.sqlite"
        rt = h / "userdata" / "server-runtime.json"
        print(f"  - {h}: statev2.sqlite={'OK' if db.is_file() else 'missing'}, server-runtime.json={'OK' if rt.is_file() else 'missing'}")

    all_ok = True
    any_installed = False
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

    if not any_installed:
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
    parser.add_argument("--check", action="store_true", help="Run environment & installation diagnostics only.")
    parser.add_argument("--uninstall", action="store_true", help="Uninstall cold-cache-guard from discovered plugin dirs.")
    parser.add_argument(
        "--purge",
        action="store_true",
        help="With --uninstall, also delete user guard_config.json and .state/ inside directory installs.",
    )
    args = parser.parse_args()

    if args.check:
        return run_check(extra_targets=args.target, include_gemini=not args.no_gemini)

    targets = discover_plugin_dirs(
        extra_targets=args.target,
        include_gemini=not args.no_gemini,
    )
    if not targets:
        print("No Antigravity or T3 Code plugin directories found. Pass --target <plugins_dir>.", file=sys.stderr)
        return 1

    if args.uninstall:
        for d in targets:
            print(_uninstall_one(d, purge=args.purge))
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

    print("\nDone! Run `python3 install.py --check` (or `python install.py --check` on Windows) to verify.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
