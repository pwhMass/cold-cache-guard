#!/usr/bin/env python3
"""Cross-platform installer and doctor for cold-cache-guard (Linux / macOS / Windows)."""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent
PLUGIN_NAME = "cold-cache-guard"
INSTALL_FILES = ("plugin.json", "hooks.json", "guard_config.json", "README.md")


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


def _format_python_command(python_exe: str, script_rel: str) -> str:
    exe = python_exe
    if " " in exe and not (exe.startswith('"') and exe.endswith('"')):
        exe = f'"{exe}"'
    return f"{exe} {script_rel}"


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


def _install_one(
    plugins_dir: Path,
    *,
    mode: str,
    python_exe: str | None,
    overwrite_config: bool,
) -> str:
    plugins_dir.mkdir(parents=True, exist_ok=True)
    dest = plugins_dir / PLUGIN_NAME

    if mode == "symlink":
        if dest.is_symlink():
            if dest.resolve(strict=False) == REPO_ROOT:
                return f"already linked -> {dest}"
            dest.unlink()
        elif dest.exists():
            raise RuntimeError(
                f"Target already exists and is not a symlink: {dest}. "
                "Remove it manually or pass --mode copy."
            )
        dest.symlink_to(REPO_ROOT, target_is_directory=True)
        return f"symlinked -> {dest}"

    # copy mode
    if dest.is_symlink():
        dest.unlink()
    dest.mkdir(parents=True, exist_ok=True)
    for fname in INSTALL_FILES:
        src = REPO_ROOT / fname
        dst = dest / fname
        if fname == "guard_config.json" and dst.exists() and not overwrite_config:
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


def _uninstall_one(plugins_dir: Path) -> str:
    dest = plugins_dir / PLUGIN_NAME
    if dest.is_symlink():
        dest.unlink()
        return f"removed symlink {dest}"
    if dest.is_dir():
        shutil.rmtree(dest)
        return f"removed directory {dest}"
    return f"not installed at {dest}"


def run_check() -> int:
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import common  # noqa: PLC0415

    cfg = common.load_config(REPO_ROOT / "guard_config.json")
    t3_bin = common.resolve_t3_bin(cfg)
    t3_homes = _discover_t3_homes()
    targets = discover_plugin_dirs()

    print(f"OS / Python : {platform.system()} {platform.release()} / Python {platform.python_version()} ({sys.executable})")
    print(f"t3 CLI      : {t3_bin or 'NOT FOUND (set t3_bin in guard_config.json or T3_BIN env var)'}")
    print(f"T3 homes    : {', '.join(str(p) for p in t3_homes) or 'none detected'}")
    for h in t3_homes:
        db = h / "userdata" / "statev2.sqlite"
        rt = h / "userdata" / "server-runtime.json"
        print(f"  - {h}: statev2.sqlite={'OK' if db.is_file() else 'missing'}, server-runtime.json={'OK' if rt.is_file() else 'missing'}")
    print("Plugin dirs :")
    for d in targets:
        dest = d / PLUGIN_NAME
        if dest.is_symlink():
            status = f"symlink -> {dest.resolve(strict=False)}"
        elif dest.is_dir():
            status = "installed (directory)"
        else:
            status = "not installed"
        print(f"  - {dest}: {status}")
    return 0 if t3_bin else 1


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
        help="Skip ~/.gemini/config/plugins and only install into T3 Code Antigravity provider dirs.",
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
    parser.add_argument("--check", action="store_true", help="Run environment & installation diagnostics only.")
    parser.add_argument("--uninstall", action="store_true", help="Uninstall cold-cache-guard from discovered plugin dirs.")
    args = parser.parse_args()

    if args.check:
        return run_check()

    targets = discover_plugin_dirs(
        extra_targets=args.target,
        include_gemini=not args.no_gemini,
    )
    if not targets:
        print("No Antigravity or T3 Code plugin directories found. Pass --target <plugins_dir>.", file=sys.stderr)
        return 1

    if args.uninstall:
        for d in targets:
            print(_uninstall_one(d))
        return 0

    python_exe: str | None = args.python.strip() or None
    if not python_exe and args.mode == "copy" and (os.name == "nt" or sys.platform == "darwin"):
        python_exe = sys.executable

    for d in targets:
        msg = _install_one(
            d,
            mode=args.mode,
            python_exe=python_exe,
            overwrite_config=args.overwrite_config,
        )
        print(msg)

    print("\nDone! Run `python3 install.py --check` (or `python install.py --check` on Windows) to verify.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
