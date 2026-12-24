#!/usr/bin/env python3
"""Stage (or clean) core Sluice C++ sources into bindings/rust/sluice-sys/vendor/sluice
prior to `cargo package -p sluice-sys` / `cargo publish -p sluice-sys`.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import shutil

REPO_ROOT = Path(__file__).resolve().parents[3]
VENDOR_DIR = REPO_ROOT / "bindings" / "rust" / "sluice-sys" / "vendor"
STAGE_ROOT = VENDOR_DIR / "sluice"

FILES = [
    "CMakeLists.txt",
    "LICENSE",
    "modules/CMakeLists.txt",
]
DIRS = [
    "cmake",
    "include",
    "src",
]


def clean() -> None:
    if VENDOR_DIR.exists():
        shutil.rmtree(VENDOR_DIR)


def stage() -> None:
    clean()
    STAGE_ROOT.mkdir(parents=True, exist_ok=True)
    for rel in FILES:
        src = REPO_ROOT / rel
        dst = STAGE_ROOT / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    for rel in DIRS:
        shutil.copytree(REPO_ROOT / rel, STAGE_ROOT / rel)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--clean", action="store_true", help="Remove staged vendor/sluice directory")
    args = ap.parse_args()
    if args.clean:
        clean()
    else:
        stage()


if __name__ == "__main__":
    main()
