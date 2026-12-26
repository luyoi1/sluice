#!/usr/bin/env python3
"""Offline full-ecosystem packaging & ABI verification suite for luyoi1/sluice.

Pure Python 3 stdlib (zero external dependencies, zero network access).
Dynamically reads the canonical project version from CMakeLists.txt so it works
across patch/minor version bumps (e.g. 1.4.1 -> 1.5.0).

Checks supported via --all or --check <csv>:
  rust     : Stage vendored C++ sources in an isolated temp copy, run
             `cargo package --offline --locked --no-verify` for all 4 crates
             (sluice-ipc, sluice-sys, sluice, sluice-tower), and inspect the
             resulting .crate tarballs (LICENSE, README.md, expected sources).
  python   : Stage sdist via stage_sdist.py (+ --check), build wheel via
             `pip wheel --no-build-isolation --no-deps ./bindings/python`,
             install offline into a clean venv, and verify all 4 extensions
             and IPC ABI 1.2 (0x00010200).
  nix      : Validate root flake.nix & packaging/nix/flake.nix syntax balance,
             src = self;, version sync, and all 6 module CMake flags (plus
             `nix flake check --no-build` when nix is installed).
  conan    : Run `conan inspect packaging/conan/conanfile.py --format=json`
             offline and verify name, version, and all 7 with_* options.
  vcpkg    : Cross-check packaging/vcpkg/vcpkg.json and portfile.cmake for
             version sync and exact bidirectional 7-feature <-> CMake mapping.
  homebrew : Run `ruby -c packaging/homebrew/sluice.rb` and assert versioned
             tarball URL, all 6 module CMake flags, and SLC_ABI_VERSION_1_10 +
             SLC_IPC_ABI_VERSION_1_2 smoke assertions.
  abi      : Run tests/scripts/check_abidiff.sh --dual-gate on --core-lib and
             --ipc on --ipc-lib.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from typing import Iterable


REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

ALL_CHECKS = ("rust", "python", "nix", "conan", "vcpkg", "homebrew", "abi")

EXPECTED_MODULES = (
    "TELEMETRY",
    "MICRO",
    "NET",
    "CORO_EXT",
    "CONTROL",
    "IPC",
)

EXPECTED_VCPKG_FEATURES = {
    "asio": "SLUICE_ENABLE_ASIO",
    "micro": "SLUICE_BUILD_MODULE_MICRO",
    "net": "SLUICE_BUILD_MODULE_NET",
    "telemetry": "SLUICE_BUILD_MODULE_TELEMETRY",
    "coro-ext": "SLUICE_BUILD_MODULE_CORO_EXT",
    "control": "SLUICE_BUILD_MODULE_CONTROL",
    "ipc": "SLUICE_BUILD_MODULE_IPC",
}

EXPECTED_CONAN_OPTIONS = (
    "with_asio",
    "with_micro",
    "with_net",
    "with_telemetry",
    "with_coro_ext",
    "with_control",
    "with_ipc",
)

PROJECT_VERSION_RE = re.compile(
    r"project\s*\(\s*sluice\s+VERSION\s+([0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?)\b"
)


def read_canonical_version(repo_root: pathlib.Path) -> str:
    cmake_path = repo_root / "CMakeLists.txt"
    text = cmake_path.read_text(encoding="utf-8")
    m = PROJECT_VERSION_RE.search(text)
    if not m:
        raise RuntimeError(f"Failed to parse project(sluice VERSION ...) from {cmake_path}")
    return m.group(1)


def run_cmd(
    cmd: list[str],
    *,
    cwd: pathlib.Path | None = None,
    env: dict[str, str] | None = None,
    capture: bool = False,
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd,
        cwd=str(cwd) if cwd is not None else None,
        env=env,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
    )
    if proc.returncode != 0:
        detail = ""
        if capture:
            if proc.stdout:
                detail += f"\n--- stdout ---\n{proc.stdout.strip()}"
            if proc.stderr:
                detail += f"\n--- stderr ---\n{proc.stderr.strip()}"
        raise RuntimeError(f"Command failed (rc={proc.returncode}): {' '.join(cmd)}{detail}")
    return proc


def check_balanced_nix(path: pathlib.Path) -> None:
    """Verify balanced delimiters and quotes in a Nix file."""
    text = path.read_text(encoding="utf-8")
    stack: list[tuple[str, int]] = []
    pairs = {"}": "{", "]": "[", ")": "("}
    i = 0
    n = len(text)
    line = 1
    in_dq = False
    in_indented = False

    while i < n:
        ch = text[i]
        if ch == "\n":
            line += 1
        if in_indented:
            if text.startswith("''", i):
                if i + 2 < n and text[i + 2] in ("'", "$"):
                    i += 3
                    continue
                in_indented = False
                i += 2
                continue
            i += 1
            continue
        if in_dq:
            if ch == "\\" and i + 1 < n:
                if text[i + 1] == "\n":
                    line += 1
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "#":
            nl = text.find("\n", i)
            if nl == -1:
                break
            i = nl + 1
            line += 1
            continue
        if text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end == -1:
                raise RuntimeError(f"{path}:{line}: unterminated block comment")
            line += text.count("\n", i, end + 2)
            i = end + 2
            continue
        if text.startswith("''", i):
            in_indented = True
            i += 2
            continue
        if ch == '"':
            in_dq = True
            i += 1
            continue
        if ch in "{[(":
            stack.append((ch, line))
        elif ch in "}])":
            if not stack or stack[-1][0] != pairs[ch]:
                raise RuntimeError(f"{path}:{line}: unmatched closing delimiter {ch!r}")
            stack.pop()
        i += 1

    if in_dq:
        raise RuntimeError(f"{path}: unterminated double-quoted string")
    if in_indented:
        raise RuntimeError(f"{path}: unterminated indented '' string")
    if stack:
        opener, open_line = stack[-1]
        raise RuntimeError(f"{path}:{open_line}: unclosed delimiter {opener!r}")


def check_nix(repo_root: pathlib.Path, version: str) -> str:
    nix_files = [repo_root / "flake.nix", repo_root / "packaging" / "nix" / "flake.nix"]
    for p in nix_files:
        if not p.is_file():
            raise RuntimeError(f"Missing Nix flake: {p}")
        check_balanced_nix(p)
        txt = p.read_text(encoding="utf-8")
        if "src = self;" not in txt:
            raise RuntimeError(f"{p}: missing 'src = self;'")
        ver_needle = f'version = "{version}";'
        if ver_needle not in txt:
            raise RuntimeError(f"{p}: expected {ver_needle}")
        for mod in EXPECTED_MODULES:
            flag = f"-DSLUICE_BUILD_MODULE_{mod}=ON"
            if flag not in txt:
                raise RuntimeError(f"{p}: missing {flag}")
    nix_bin = shutil.which("nix")
    if nix_bin:
        run_cmd([nix_bin, "flake", "check", "--no-build"], cwd=repo_root, capture=True)
        return f"root + packaging/nix flake.nix OK (v{version}, 6 modules, nix flake check PASS)"
    return f"root + packaging/nix flake.nix OK (v{version}, balanced syntax, src=self, 6 modules)"


def check_conan(repo_root: pathlib.Path, version: str) -> str:
    conan_bin = shutil.which("conan")
    if not conan_bin:
        raise RuntimeError("conan CLI not found in PATH")
    conanfile = repo_root / "packaging" / "conan" / "conanfile.py"
    if not conanfile.is_file():
        raise RuntimeError(f"Missing {conanfile}")
    proc = run_cmd(
        [conan_bin, "inspect", str(conanfile), "--format=json"],
        cwd=repo_root,
        capture=True,
    )
    data = json.loads(proc.stdout)
    if data.get("name") != "sluice":
        raise RuntimeError(f"conan inspect name mismatch: {data.get('name')!r}")
    if data.get("version") != version:
        raise RuntimeError(f"conan inspect version mismatch: {data.get('version')!r} != {version!r}")
    opts = data.get("options") or {}
    missing = [o for o in EXPECTED_CONAN_OPTIONS if o not in opts]
    if missing:
        raise RuntimeError(f"conanfile.py missing options: {missing}")
    return f"conan inspect OK (name=sluice, version={version}, 7/7 with_* options)"


def check_vcpkg(repo_root: pathlib.Path, version: str) -> str:
    vcpkg_json = repo_root / "packaging" / "vcpkg" / "vcpkg.json"
    portfile = repo_root / "packaging" / "vcpkg" / "portfile.cmake"
    if not vcpkg_json.is_file() or not portfile.is_file():
        raise RuntimeError("Missing vcpkg.json or portfile.cmake under packaging/vcpkg/")

    meta = json.loads(vcpkg_json.read_text(encoding="utf-8"))
    if meta.get("name") != "sluice":
        raise RuntimeError(f"vcpkg.json name mismatch: {meta.get('name')!r}")
    if meta.get("version-semver") != version:
        raise RuntimeError(
            f"vcpkg.json version-semver mismatch: {meta.get('version-semver')!r} != {version!r}"
        )
    json_features = set((meta.get("features") or {}).keys())
    expected_keys = set(EXPECTED_VCPKG_FEATURES.keys())
    if json_features != expected_keys:
        raise RuntimeError(
            f"vcpkg.json features mismatch: got {sorted(json_features)}, expected {sorted(expected_keys)}"
        )

    pf_text = portfile.read_text(encoding="utf-8")
    m = re.search(
        r"vcpkg_check_features\s*\([^)]*\bFEATURES\b([^)]*)\)",
        pf_text,
        flags=re.DOTALL,
    )
    if not m:
        raise RuntimeError("portfile.cmake: failed to parse vcpkg_check_features(... FEATURES ...)")
    tokens = m.group(1).split()
    if len(tokens) % 2 != 0:
        raise RuntimeError(f"portfile.cmake: odd number of feature/option tokens: {tokens}")
    pf_map = {tokens[i]: tokens[i + 1] for i in range(0, len(tokens), 2)}
    if pf_map != EXPECTED_VCPKG_FEATURES:
        raise RuntimeError(
            f"portfile.cmake feature mapping mismatch:\n  got:      {pf_map}\n  expected: {EXPECTED_VCPKG_FEATURES}"
        )
    return f"vcpkg.json + portfile.cmake OK (v{version}, 7/7 bidirectional feature mappings)"


def check_homebrew(repo_root: pathlib.Path, version: str) -> str:
    formula = repo_root / "packaging" / "homebrew" / "sluice.rb"
    if not formula.is_file():
        raise RuntimeError(f"Missing {formula}")
    ruby_bin = shutil.which("ruby")
    if not ruby_bin:
        raise RuntimeError("ruby not found in PATH for Homebrew syntax check")
    run_cmd([ruby_bin, "-c", str(formula)], cwd=repo_root, capture=True)

    txt = formula.read_text(encoding="utf-8")
    url_needle = f"/archive/refs/tags/v{version}.tar.gz"
    if url_needle not in txt:
        raise RuntimeError(f"{formula}: url missing {url_needle}")
    for mod in EXPECTED_MODULES:
        flag = f"-DSLUICE_BUILD_MODULE_{mod}=ON"
        if flag not in txt:
            raise RuntimeError(f"{formula}: missing {flag}")
    test_idx = txt.find("test do")
    if test_idx == -1:
        raise RuntimeError(f"{formula}: missing 'test do' block")
    test_block = txt[test_idx:]
    for sym in ("SLC_ABI_VERSION_1_10", "SLC_IPC_ABI_VERSION_1_2"):
        if sym not in test_block:
            raise RuntimeError(f"{formula}: test do block missing {sym}")
    return f"sluice.rb OK (ruby -c PASS, v{version}, 6 modules, ABI 1.10 + IPC 1.2 smoke)"


def check_rust(
    repo_root: pathlib.Path,
    version: str,
    cargo_target_dir: pathlib.Path | None,
) -> str:
    cargo_bin = shutil.which("cargo")
    if not cargo_bin:
        raise RuntimeError("cargo not found in PATH")

    crates: list[tuple[str, list[str]]] = [
        ("sluice-ipc", ["LICENSE", "README.md", "src/lib.rs"]),
        ("sluice-sys", ["LICENSE", "README.md", "src/lib.rs", "build.rs", "vendor/sluice/CMakeLists.txt"]),
        ("sluice", ["LICENSE", "README.md", "src/lib.rs", "src/cq_driver.rs"]),
        ("sluice-tower", ["LICENSE", "README.md", "src/lib.rs", "src/tracked_body.rs"]),
    ]

    with tempfile.TemporaryDirectory(prefix="sluice-pkg-rust-") as tmp:
        tmp_root = pathlib.Path(tmp) / "repo"
        tmp_root.mkdir(parents=True, exist_ok=True)

        # Copy only files needed for stage_vendor.py + bindings/rust packaging
        # (no .git, no target/, zero mutation of the real working tree).
        for rel_file in ("CMakeLists.txt", "LICENSE", "modules/CMakeLists.txt"):
            src = repo_root / rel_file
            dst = tmp_root / rel_file
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
        for rel_dir in ("cmake", "include", "src"):
            shutil.copytree(repo_root / rel_dir, tmp_root / rel_dir)
        shutil.copytree(
            repo_root / "bindings" / "rust",
            tmp_root / "bindings" / "rust",
            ignore=shutil.ignore_patterns("target", "vendor"),
        )

        # Stage vendored C++ sources inside isolated copy.
        run_cmd(
            [sys.executable, str(tmp_root / "bindings" / "rust" / "scripts" / "stage_vendor.py")],
            cwd=tmp_root,
            capture=True,
        )

        target_dir = cargo_target_dir if cargo_target_dir is not None else (pathlib.Path(tmp) / "target")
        target_dir.mkdir(parents=True, exist_ok=True)
        env = os.environ.copy()
        env["CARGO_TARGET_DIR"] = str(target_dir)

        manifest = tmp_root / "bindings" / "rust" / "Cargo.toml"
        run_cmd(
            [
                cargo_bin,
                "package",
                "--manifest-path",
                str(manifest),
                "--workspace",
                "--offline",
                "--locked",
                "--no-verify",
            ],
            cwd=tmp_root,
            env=env,
            capture=True,
        )
        packaged: list[str] = []
        for crate_name, required_entries in crates:
            crate_file = target_dir / "package" / f"{crate_name}-{version}.crate"
            if not crate_file.is_file():
                raise RuntimeError(f"Expected packaged crate not found: {crate_file}")
            prefix = f"{crate_name}-{version}/"
            with tarfile.open(crate_file, "r:gz") as tf:
                names = set(tf.getnames())
            missing = [e for e in required_entries if (prefix + e) not in names]
            if missing:
                raise RuntimeError(f"{crate_file.name} missing required entries: {missing}")
            packaged.append(crate_file.name)

    # Belt-and-suspenders: ensure real repo has no leftover vendor dir.
    real_vendor = repo_root / "bindings" / "rust" / "sluice-sys" / "vendor"
    if real_vendor.exists():
        raise RuntimeError(f"Unexpected vendor dir left in real repo: {real_vendor}")

    return f"4/4 Rust crates packaged offline ({', '.join(packaged)})"


def check_python(repo_root: pathlib.Path, version: str) -> str:
    stage_script = repo_root / "bindings" / "python" / "stage_sdist.py"
    if not stage_script.is_file():
        raise RuntimeError(f"Missing {stage_script}")

    with tempfile.TemporaryDirectory(prefix="sluice-pkg-py-") as tmp:
        tmp_path = pathlib.Path(tmp)
        sdist_dest = tmp_path / "sdist_src"
        wheel_dir = tmp_path / "wheels"
        venv_dir = tmp_path / "clean_venv"
        wheel_dir.mkdir(parents=True, exist_ok=True)

        # 1. Stage sdist and verify --check.
        run_cmd(
            [
                sys.executable,
                str(stage_script),
                "--repo-root",
                str(repo_root),
                "--dest",
                str(sdist_dest),
                "--modules",
                "ipc,control,telemetry",
            ],
            cwd=repo_root,
            capture=True,
        )
        run_cmd(
            [
                sys.executable,
                str(stage_script),
                "--repo-root",
                str(repo_root),
                "--dest",
                str(sdist_dest),
                "--modules",
                "ipc,control,telemetry",
                "--check",
            ],
            cwd=repo_root,
            capture=True,
        )

        # 2. Build standalone wheel offline.
        run_cmd(
            [
                sys.executable,
                "-m",
                "pip",
                "wheel",
                "--no-build-isolation",
                "--no-deps",
                str(repo_root / "bindings" / "python"),
                "-w",
                str(wheel_dir),
            ],
            cwd=repo_root,
            capture=True,
        )
        wheels = sorted(wheel_dir.glob("sluice_runtime-*.whl"))
        if len(wheels) != 1:
            raise RuntimeError(f"Expected exactly 1 sluice_runtime wheel, found {wheels}")
        wheel_path = wheels[0]

        # 3. Install wheel offline into a clean venv and smoke-test all 4 extensions.
        run_cmd([sys.executable, "-m", "venv", str(venv_dir)], capture=True)
        venv_py = venv_dir / ("Scripts" if os.name == "nt" else "bin") / ("python.exe" if os.name == "nt" else "python")
        run_cmd(
            [str(venv_py), "-m", "pip", "install", "--no-index", "--no-deps", str(wheel_path)],
            cwd=tmp_path,
            capture=True,
        )
        smoke_code = (
            "import sluice, sluice.ipc; "
            f"assert sluice.__version__ == {version!r}, sluice.__version__; "
            "assert sluice.abi_version() == 0x00010A00, hex(sluice.abi_version()); "
            "assert sluice.HAS_IPC_EXT and sluice.HAS_CONTROL_EXT and sluice.HAS_TELEMETRY_EXT, "
            "(sluice.HAS_IPC_EXT, sluice.HAS_CONTROL_EXT, sluice.HAS_TELEMETRY_EXT); "
            "assert sluice.ipc.ipc_abi_version() == 0x00010200, hex(sluice.ipc.ipc_abi_version()); "
            "eng = sluice.Engine(compute_threads=1); "
            "grp = sluice.TaskGroup(eng); grp.seal(); grp.close(); eng.close()"
        )
        run_cmd([str(venv_py), "-W", "error", "-c", smoke_code], cwd=tmp_path, capture=True)

        return f"sdist + wheel ({wheel_path.name}) clean-venv 4-ext & IPC 1.2 smoke OK"


class CheckSkipped(Exception):
    """Raised when a check cannot execute on the current host and reports SKIP."""


def _extract_skip_reason(proc: subprocess.CompletedProcess[str]) -> str | None:
    for stream in (proc.stderr or "", proc.stdout or ""):
        for line in stream.splitlines():
            stripped = line.strip()
            if stripped.startswith("SKIP:"):
                return stripped[len("SKIP:"):].strip() or "skipped"
    return None


def check_abi(
    repo_root: pathlib.Path,
    core_lib: pathlib.Path | None,
    ipc_lib: pathlib.Path | None,
) -> str:
    if core_lib is None or ipc_lib is None:
        raise RuntimeError("abi check requires both --core-lib and --ipc-lib")
    if not core_lib.is_file():
        raise RuntimeError(f"--core-lib not found: {core_lib}")
    if not ipc_lib.is_file():
        raise RuntimeError(f"--ipc-lib not found: {ipc_lib}")
    script = repo_root / "tests" / "scripts" / "check_abidiff.sh"
    core_proc = run_cmd(
        ["bash", str(script), "--dual-gate", str(core_lib)], cwd=repo_root, capture=True
    )
    ipc_proc = run_cmd(
        ["bash", str(script), "--ipc", str(ipc_lib)], cwd=repo_root, capture=True
    )
    skip_reasons: list[str] = []
    core_skip = _extract_skip_reason(core_proc)
    if core_skip is not None:
        skip_reasons.append(f"core: {core_skip}")
    ipc_skip = _extract_skip_reason(ipc_proc)
    if ipc_skip is not None:
        skip_reasons.append(f"ipc: {ipc_skip}")
    if skip_reasons:
        raise CheckSkipped("; ".join(skip_reasons))
    return "Core --dual-gate (1.0 GA + 1.10 exact) & IPC --ipc (1.2 exact) PASS"


def parse_checks(raw: str | None, run_all: bool) -> list[str]:
    if run_all or not raw:
        return list(ALL_CHECKS)
    selected: list[str] = []
    for item in raw.split(","):
        name = item.strip().lower()
        if not name:
            continue
        if name not in ALL_CHECKS:
            raise ValueError(f"Unknown check {name!r}; expected subset of {ALL_CHECKS}")
        if name not in selected:
            selected.append(name)
    if not selected:
        raise ValueError("No checks selected")
    return selected


def main(argv: Iterable[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Offline full-ecosystem packaging and ABI verification for luyoi1/sluice."
    )
    ap.add_argument(
        "--all",
        action="store_true",
        help="Run all 7 checks (rust,python,nix,conan,vcpkg,homebrew,abi)",
    )
    ap.add_argument(
        "--check",
        type=str,
        default=None,
        help="Comma-separated subset of checks: rust,python,nix,conan,vcpkg,homebrew,abi",
    )
    ap.add_argument(
        "--core-lib",
        type=pathlib.Path,
        default=None,
        help="Path to RelWithDebInfo libsluice.so.1 (required for abi check)",
    )
    ap.add_argument(
        "--ipc-lib",
        type=pathlib.Path,
        default=None,
        help="Path to RelWithDebInfo libsluice_ipc.so (required for abi check)",
    )
    ap.add_argument(
        "--cargo-target-dir",
        type=pathlib.Path,
        default=None,
        help="Optional CARGO_TARGET_DIR for rust check",
    )
    args = ap.parse_args(list(argv) if argv is not None else None)

    try:
        checks = parse_checks(args.check, args.all)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    version = read_canonical_version(REPO_ROOT)
    print(f"Sluice offline packaging verification (version={version}, checks={','.join(checks)})")

    failures: list[tuple[str, str]] = []
    passed = 0
    skipped = 0
    for name in checks:
        try:
            if name == "rust":
                msg = check_rust(REPO_ROOT, version, args.cargo_target_dir)
            elif name == "python":
                msg = check_python(REPO_ROOT, version)
            elif name == "nix":
                msg = check_nix(REPO_ROOT, version)
            elif name == "conan":
                msg = check_conan(REPO_ROOT, version)
            elif name == "vcpkg":
                msg = check_vcpkg(REPO_ROOT, version)
            elif name == "homebrew":
                msg = check_homebrew(REPO_ROOT, version)
            elif name == "abi":
                msg = check_abi(REPO_ROOT, args.core_lib, args.ipc_lib)
            else:
                raise RuntimeError(f"Unhandled check: {name}")
            print(f"  [PASS] {name}: {msg}")
            passed += 1
        except CheckSkipped as exc:
            print(f"  [SKIP] {name}: {exc}")
            skipped += 1
        except Exception as exc:
            print(f"  [FAIL] {name}: {exc}", file=sys.stderr)
            failures.append((name, str(exc)))

    total = len(checks)
    if failures:
        print(
            f"FAILED: {passed}/{total} checks passed, {skipped} skipped, {len(failures)} failed.",
            file=sys.stderr,
        )
        return 1
    if skipped > 0:
        print(
            f"ALL PASS (with skips): {passed}/{total} passed, {skipped} skipped (v{version})."
        )
    else:
        print(f"ALL PASS: {passed}/{total} offline packaging checks succeeded (v{version}).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
