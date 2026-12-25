#!/usr/bin/env python3
"""Stage Sluice Core C++ (and optional opt-in module) sources for self-contained PyPI sdist builds.

Usage:
    python3 stage_sdist.py                     # Stage Core + ipc/control/telemetry into _sluice_src/
    python3 stage_sdist.py --modules ipc       # Stage Core + modules/ipc only
    python3 stage_sdist.py --modules none      # Stage Core only (minimum sdist size)
    python3 stage_sdist.py --check             # Verify staged _sluice_src/ matches repo SHA-256
    python3 stage_sdist.py --clean             # Remove staged _sluice_src/ directory

When bindings/python/_sluice_src/CMakeLists.txt exists, bindings/python/CMakeLists.txt
automatically resolves SLUICE_ROOT to _sluice_src so `pip install sluice-runtime --no-binary :all:`
or `python -m build --sdist` builds cleanly from the standalone tarball without the monorepo.
"""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path
import shutil
import sys
from typing import Iterable

ALLOWED_MODULES = ("ipc", "control", "telemetry")

CORE_TOP_FILES = (
    "CMakeLists.txt",
    "LICENSE",
    "modules/CMakeLists.txt",
)

CORE_DIRS = (
    "cmake",
    "include",
    "src",
)

EXCLUDED_DIR_NAMES = frozenset({
    "__pycache__",
    ".git",
    ".mypy_cache",
    "build",
    "tests",
    "benchmarks",
    "formal",
    "examples",
})

EXCLUDED_SUFFIXES = frozenset({
    ".pyc",
    ".pyo",
    ".so",
    ".dylib",
    ".dll",
    ".a",
    ".lib",
    ".o",
    ".obj",
    ".whl",
})


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _should_skip(rel_path: Path) -> bool:
    for part in rel_path.parts:
        if part in EXCLUDED_DIR_NAMES or part.startswith("build"):
            return True
    if rel_path.suffix in EXCLUDED_SUFFIXES:
        return True
    return False


def _collect_repo_files(repo_root: Path, modules: Iterable[str]) -> list[Path]:
    rel_files: list[Path] = []

    for fname in CORE_TOP_FILES:
        src = repo_root / fname
        if not src.is_file():
            raise FileNotFoundError(f"Required core file missing: {src}")
        rel_files.append(Path(fname))

    for dirname in CORE_DIRS:
        base = repo_root / dirname
        if not base.is_dir():
            raise FileNotFoundError(f"Required core directory missing: {base}")
        for p in sorted(base.rglob("*")):
            if not p.is_file():
                continue
            rel = p.relative_to(repo_root)
            if not _should_skip(rel):
                rel_files.append(rel)

    for mod in modules:
        mod_root = repo_root / "modules" / mod
        if not mod_root.is_dir():
            raise FileNotFoundError(f"Requested opt-in module missing: {mod_root}")
        cm = mod_root / "CMakeLists.txt"
        if cm.is_file():
            rel_files.append(cm.relative_to(repo_root))
        for sub in ("include", "src", "cmake"):
            sub_dir = mod_root / sub
            if not sub_dir.is_dir():
                continue
            for p in sorted(sub_dir.rglob("*")):
                if not p.is_file():
                    continue
                rel = p.relative_to(repo_root)
                if not _should_skip(rel):
                    rel_files.append(rel)

    return sorted(set(rel_files))


def stage_tree(repo_root: Path, dest_dir: Path, modules: list[str]) -> int:
    rel_files = _collect_repo_files(repo_root, modules)
    if dest_dir.exists():
        shutil.rmtree(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)

    manifest_lines: list[str] = []
    for rel in rel_files:
        src = repo_root / rel
        dst = dest_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        digest = _sha256_file(dst)
        manifest_lines.append(f"{digest}  {rel.as_posix()}\n")

    manifest_path = dest_dir / "MANIFEST.sha256"
    manifest_path.write_text("".join(manifest_lines), encoding="utf-8")
    return len(rel_files)


def check_tree(repo_root: Path, dest_dir: Path, modules: list[str]) -> bool:
    if not dest_dir.is_dir():
        print(f"ERROR: Staged directory does not exist: {dest_dir}", file=sys.stderr)
        return False
    manifest_path = dest_dir / "MANIFEST.sha256"
    if not manifest_path.is_file():
        print(f"ERROR: Missing manifest: {manifest_path}", file=sys.stderr)
        return False

    expected = _collect_repo_files(repo_root, modules)
    expected_set = {p.as_posix() for p in expected}

    actual_files = {
        p.relative_to(dest_dir).as_posix()
        for p in dest_dir.rglob("*")
        if p.is_file() and p.name != "MANIFEST.sha256"
    }
    if actual_files != expected_set:
        missing = sorted(expected_set - actual_files)
        extra = sorted(actual_files - expected_set)
        if missing:
            print(f"ERROR: Missing staged files ({len(missing)}): {missing[:5]}", file=sys.stderr)
        if extra:
            print(f"ERROR: Unexpected staged files ({len(extra)}): {extra[:5]}", file=sys.stderr)
        return False

    for rel in expected:
        repo_hash = _sha256_file(repo_root / rel)
        staged_hash = _sha256_file(dest_dir / rel)
        if repo_hash != staged_hash:
            print(f"ERROR: Content drift detected in {rel.as_posix()}", file=sys.stderr)
            return False

    return True


def _parse_modules(raw: str) -> list[str]:
    val = raw.strip().lower()
    if val in ("", "none"):
        return []
    mods = [m.strip() for m in val.split(",") if m.strip()]
    invalid = [m for m in mods if m not in ALLOWED_MODULES]
    if invalid:
        raise ValueError(f"Unsupported modules: {invalid}; allowed: {ALLOWED_MODULES}")
    return sorted(set(mods))


def main(argv: list[str] | None = None) -> int:
    script_dir = Path(__file__).resolve().parent
    default_repo_root = script_dir.parent.parent
    default_dest = script_dir / "_sluice_src"

    parser = argparse.ArgumentParser(
        description="Stage Sluice Core C++ sources into bindings/python/_sluice_src for PyPI sdist."
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=default_repo_root,
        help="Path to the Sluice repository root (default: ../.. from bindings/python).",
    )
    parser.add_argument(
        "--dest",
        type=Path,
        default=default_dest,
        help="Destination staging directory (default: bindings/python/_sluice_src).",
    )
    parser.add_argument(
        "--modules",
        type=str,
        default="ipc,control,telemetry",
        help="Comma-separated opt-in modules to include (ipc,control,telemetry) or 'none'.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify staged tree against repository without modifying files.",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Remove the staged directory and exit.",
    )
    args = parser.parse_args(argv)

    if args.clean:
        if args.dest.exists():
            shutil.rmtree(args.dest)
            print(f"Cleaned staged sdist tree: {args.dest}")
        else:
            print(f"Nothing to clean: {args.dest}")
        return 0

    modules = _parse_modules(args.modules)
    repo_root = args.repo_root.resolve()
    dest_dir = args.dest.resolve()

    if args.check:
        ok = check_tree(repo_root, dest_dir, modules)
        if ok:
            print(f"OK: Staged sdist tree verified ({dest_dir}, modules={modules})")
            return 0
        return 1

    count = stage_tree(repo_root, dest_dir, modules)
    print(f"Staged {count} files into {dest_dir} (modules={modules})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
