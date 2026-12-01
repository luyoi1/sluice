#!/usr/bin/env python3
"""
Repository sensitive-term hygiene scanner shared by local Gate 5 and CI.
Enumerates files via `git ls-files -z` (never skipping build-* directories)
and fails closed on any read error or term match in path or content.
"""

import argparse
import os
import pathlib
import subprocess
import sys


FORBIDDEN_TERMS = tuple(
    bytes.fromhex(h).decode("ascii")
    for h in (
        "636f6d706466",
        "6b64616e",
        "646f63756d656e746169",
        "70646669756d",
        "7265646d696e65",
    )
)


def list_repo_paths(root: pathlib.Path) -> list[str]:
    tracked = subprocess.check_output(
        ["git", "-C", str(root), "ls-files", "-z"],
        stderr=subprocess.PIPE,
    ).split(b"\0")
    untracked = subprocess.check_output(
        ["git", "-C", str(root), "ls-files", "--others", "--exclude-standard", "-z"],
        stderr=subprocess.PIPE,
    ).split(b"\0")
    paths = sorted(
        {p.decode("utf-8", errors="strict") for p in (tracked + untracked) if p}
    )
    return paths


def scan_repo(root: pathlib.Path) -> int:
    try:
        paths = list_repo_paths(root)
    except (subprocess.CalledProcessError, UnicodeDecodeError) as exc:
        print(f"ERROR: failed to enumerate repository files: {exc}", file=sys.stderr)
        return 1

    if not paths:
        print("ERROR: git ls-files returned 0 files", file=sys.stderr)
        return 1

    hits: list[tuple[str, str]] = []
    for rel_path in paths:
        lower_path = rel_path.lower()
        for term in FORBIDDEN_TERMS:
            if term in lower_path:
                hits.append((rel_path, f"path:{term}"))

        full_path = root / rel_path
        if os.path.islink(full_path):
            link_target = os.readlink(full_path).lower()
            for term in FORBIDDEN_TERMS:
                if term in link_target:
                    hits.append((rel_path, f"symlink:{term}"))
            continue

        try:
            with open(full_path, "rb") as f:
                raw = f.read()
        except OSError as exc:
            print(f"ERROR: failed to read {rel_path}: {exc}", file=sys.stderr)
            return 1

        text = raw.decode("utf-8", errors="ignore").lower()
        for term in FORBIDDEN_TERMS:
            if term in text:
                hits.append((rel_path, f"content:{term}"))

    if hits:
        for rel_path, kind in hits:
            print(f"FORBIDDEN TERM HIT: {rel_path} ({kind})", file=sys.stderr)
        return 1

    print(f"Hygiene scan passed across {len(paths)} files: 0 hits.")
    return 0


def main() -> int:
    default_root = pathlib.Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description="Scan repository for forbidden terms.")
    parser.add_argument("--root", type=pathlib.Path, default=default_root)
    args = parser.parse_args()
    return scan_repo(args.root.resolve())


if __name__ == "__main__":
    sys.exit(main())
