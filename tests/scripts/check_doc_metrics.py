#!/usr/bin/env python3
"""
Verify that key Sluice metrics documented in README.md and docs/ match live
ground truth extracted directly from the repository:
  1. Exported C99 symbol counts across cmake/exports_whitelist.txt,
     cmake/sluice.lds, and cmake/sluice.def (must agree identically).
  2. Checked C++ public header counts parsed statically (AST) from
     tests/scripts/check_cxx_includes.py (core + opt-in exception).
  3. Exhaustive formal BFS model checker counts across formal/check_*.py and
     modules/*/formal/check_*.py.
  4. Absence of stale historical numbers/status claims (e.g., 83 symbols,
     16/16 or 14/15 core headers, 7 BFS checkers, planned SLUICE_1.7,
     MACHO_CURRENT_VERSION 1.6.0, nanobind future binding).

Zero external dependencies (Python standard library only).
"""

from __future__ import annotations

import argparse
import ast
import json
import pathlib
import re
import sys
import tempfile
from collections import Counter
from dataclasses import dataclass


@dataclass(frozen=True)
class RepoMetrics:
    total_exports: int
    version_counts: dict[str, int]
    latest_version: str
    core_headers: int
    opt_in_headers: int
    total_headers: int
    core_bfs: int
    module_bfs: int
    total_bfs: int
    release_version: str


def _version_sort_key(ver: str) -> tuple[int, ...]:
    m = re.fullmatch(r"SLUICE_(\d+)\.(\d+)", ver)
    if not m:
        return (0, 0)
    return (int(m.group(1)), int(m.group(2)))


def parse_exports_whitelist(path: pathlib.Path, errors: list[str]) -> dict[str, str]:
    if not path.is_file():
        errors.append(f"Missing export whitelist: {path}")
        return {}
    mapping: dict[str, str] = {}
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = re.fullmatch(r"(slc_[A-Za-z0-9_]+)\s+@@(SLUICE_\d+\.\d+)", line)
        if not m:
            errors.append(f"{path}:{lineno}: malformed whitelist entry: {line!r}")
            continue
        sym, ver = m.group(1), m.group(2)
        if sym in mapping:
            errors.append(f"{path}:{lineno}: duplicate export symbol {sym!r}")
            continue
        mapping[sym] = ver
    return mapping


def parse_linker_script(path: pathlib.Path, errors: list[str]) -> dict[str, str]:
    if not path.is_file():
        errors.append(f"Missing linker script: {path}")
        return {}
    text = path.read_text(encoding="utf-8")
    mapping: dict[str, str] = {}
    for block in re.finditer(r"(SLUICE_\d+\.\d+)\s*\{([^}]*)\}", text, flags=re.DOTALL):
        ver = block.group(1)
        body = block.group(2)
        in_global = False
        for raw in body.splitlines():
            line = raw.strip()
            if not line or line.startswith("/*") or line.startswith("*"):
                continue
            if line == "global:":
                in_global = True
                continue
            if line == "local:":
                in_global = False
                continue
            if in_global:
                m = re.fullmatch(r"(slc_[A-Za-z0-9_]+);", line)
                if m:
                    sym = m.group(1)
                    if sym in mapping:
                        errors.append(f"{path}: duplicate export symbol {sym!r}")
                    else:
                        mapping[sym] = ver
    return mapping


def parse_def_file(path: pathlib.Path, errors: list[str]) -> set[str]:
    if not path.is_file():
        errors.append(f"Missing Windows .def file: {path}")
        return set()
    syms: set[str] = set()
    in_exports = False
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith(";"):
            continue
        if line == "EXPORTS":
            in_exports = True
            continue
        if not in_exports:
            continue
        m = re.fullmatch(r"(slc_[A-Za-z0-9_]+)", line)
        if not m:
            errors.append(f"{path}:{lineno}: malformed .def export entry: {line!r}")
            continue
        sym = m.group(1)
        if sym in syms:
            errors.append(f"{path}:{lineno}: duplicate export symbol {sym!r}")
            continue
        syms.add(sym)
    return syms


def parse_cxx_header_counts(path: pathlib.Path, errors: list[str]) -> tuple[int, int]:
    if not path.is_file():
        errors.append(f"Missing header hygiene script: {path}")
        return (0, 0)
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except SyntaxError as exc:
        errors.append(f"{path}: failed to parse Python AST: {exc}")
        return (0, 0)

    counts: dict[str, int] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in (
                    "CORE_EXPECTED_HEADERS",
                    "OPT_IN_EXCEPTION_HEADERS",
                ):
                    if not isinstance(node.value, ast.Dict):
                        errors.append(f"{path}: {target.id} is not a dict literal")
                        continue
                    counts[target.id] = len(node.value.keys)

    if "CORE_EXPECTED_HEADERS" not in counts or "OPT_IN_EXCEPTION_HEADERS" not in counts:
        errors.append(
            f"{path}: could not extract CORE_EXPECTED_HEADERS / OPT_IN_EXCEPTION_HEADERS"
        )
        return (0, 0)
    return counts["CORE_EXPECTED_HEADERS"], counts["OPT_IN_EXCEPTION_HEADERS"]


def parse_release_versions(root: pathlib.Path, errors: list[str]) -> str:
    """Extract and cross-check the release semver across all 9 canonical sources."""
    found: dict[str, str] = {}

    def _extract_regex(rel: str, pattern: str, *, flags: int = 0) -> None:
        p = root / rel
        if not p.is_file():
            errors.append(f"Missing version file: {rel}")
            return
        m = re.search(pattern, p.read_text(encoding="utf-8"), flags=flags)
        if not m:
            errors.append(f"{rel}: failed to extract release version")
            return
        found[rel] = m.group(1)

    _extract_regex("CMakeLists.txt", r"project\s*\(\s*sluice\s+VERSION\s+(\d+\.\d+\.\d+)\b")

    hdr_rel = "include/sluice/sluice_c.h"
    hdr_path = root / hdr_rel
    if not hdr_path.is_file():
        errors.append(f"Missing version file: {hdr_rel}")
    else:
        hdr_txt = hdr_path.read_text(encoding="utf-8")
        m_str = re.search(r'#define\s+SLC_VERSION_STRING\s+"(\d+\.\d+\.\d+)"', hdr_txt)
        m_maj = re.search(r"#define\s+SLC_VERSION_MAJOR\s+(\d+)u?\b", hdr_txt)
        m_min = re.search(r"#define\s+SLC_VERSION_MINOR\s+(\d+)u?\b", hdr_txt)
        m_pat = re.search(r"#define\s+SLC_VERSION_PATCH\s+(\d+)u?\b", hdr_txt)
        if not (m_str and m_maj and m_min and m_pat):
            errors.append(f"{hdr_rel}: failed to extract SLC_VERSION_{{MAJOR,MINOR,PATCH,STRING}}")
        else:
            found[hdr_rel] = m_str.group(1)
            found[f"{hdr_rel} (MAJOR.MINOR.PATCH)"] = (
                f"{m_maj.group(1)}.{m_min.group(1)}.{m_pat.group(1)}"
            )

    vcpkg_rel = "packaging/vcpkg/vcpkg.json"
    vcpkg_path = root / vcpkg_rel
    if not vcpkg_path.is_file():
        errors.append(f"Missing version file: {vcpkg_rel}")
    else:
        try:
            data = json.loads(vcpkg_path.read_text(encoding="utf-8"))
            ver = data.get("version-semver")
            if not isinstance(ver, str) or not re.fullmatch(r"\d+\.\d+\.\d+", ver):
                errors.append(f"{vcpkg_rel}: invalid version-semver {ver!r}")
            else:
                found[vcpkg_rel] = ver
        except json.JSONDecodeError as exc:
            errors.append(f"{vcpkg_rel}: invalid JSON: {exc}")

    _extract_regex(
        "packaging/conan/conanfile.py",
        r'^\s*version\s*=\s*"(\d+\.\d+\.\d+)"',
        flags=re.MULTILINE,
    )
    _extract_regex(
        "bindings/python/pyproject.toml",
        r'^\s*version\s*=\s*"(\d+\.\d+\.\d+)"',
        flags=re.MULTILINE,
    )
    _extract_regex(
        "bindings/python/CMakeLists.txt",
        r"project\s*\(\s*sluice_python\s+VERSION\s+(\d+\.\d+\.\d+)\b",
    )
    _extract_regex(
        "bindings/python/sluice/__init__.py",
        r'^\s*__version__(?:\s*:\s*str)?\s*=\s*"(\d+\.\d+\.\d+)"',
        flags=re.MULTILINE,
    )

    rust_ws_rel = "bindings/rust/Cargo.toml"
    rust_ws_path = root / rust_ws_rel
    ws_ver = ""
    if not rust_ws_path.is_file():
        errors.append(f"Missing version file: {rust_ws_rel}")
    else:
        ws_txt = rust_ws_path.read_text(encoding="utf-8")
        m_ws = re.search(
            r"\[workspace\.package\][^\[]*^\s*version\s*=\s*\"(\d+\.\d+\.\d+)\"",
            ws_txt,
            flags=re.MULTILINE | re.DOTALL,
        )
        if not m_ws:
            errors.append(f"{rust_ws_rel}: failed to extract [workspace.package] version")
        else:
            ws_ver = m_ws.group(1)
            found[rust_ws_rel] = ws_ver

    _extract_regex(
        "bindings/rust/sluice/Cargo.toml",
        r'^\s*sluice-sys\s*=\s*\{[^}]*version\s*=\s*"(\d+\.\d+\.\d+)"',
        flags=re.MULTILINE,
    )

    rust_ipc_rel = "bindings/rust/sluice-ipc/Cargo.toml"
    rust_ipc_path = root / rust_ipc_rel
    if not rust_ipc_path.is_file():
        errors.append(f"Missing version file: {rust_ipc_rel}")
    else:
        ipc_txt = rust_ipc_path.read_text(encoding="utf-8")
        m_ipc_exp = re.search(
            r"\[package\][^\[]*^\s*version\s*=\s*\"(\d+\.\d+\.\d+)\"",
            ipc_txt,
            flags=re.MULTILINE | re.DOTALL,
        )
        m_ipc_ws = re.search(
            r"\[package\][^\[]*^\s*version\.workspace\s*=\s*true\b",
            ipc_txt,
            flags=re.MULTILINE | re.DOTALL,
        )
        if m_ipc_exp:
            found[rust_ipc_rel] = m_ipc_exp.group(1)
        elif m_ipc_ws:
            if ws_ver:
                found[rust_ipc_rel] = ws_ver
            else:
                errors.append(f"{rust_ipc_rel}: version.workspace = true but workspace version missing")
        else:
            errors.append(f"{rust_ipc_rel}: failed to extract package version")

    rust_tower_rel = "bindings/rust/sluice-tower/Cargo.toml"
    rust_tower_path = root / rust_tower_rel
    if not rust_tower_path.is_file():
        errors.append(f"Missing version file: {rust_tower_rel}")
    else:
        tower_txt = rust_tower_path.read_text(encoding="utf-8")
        m_tw_exp = re.search(
            r"\[package\][^\[]*^\s*version\s*=\s*\"(\d+\.\d+\.\d+)\"",
            tower_txt,
            flags=re.MULTILINE | re.DOTALL,
        )
        m_tw_ws = re.search(
            r"\[package\][^\[]*^\s*version\.workspace\s*=\s*true\b",
            tower_txt,
            flags=re.MULTILINE | re.DOTALL,
        )
        if m_tw_exp:
            found[rust_tower_rel] = m_tw_exp.group(1)
        elif m_tw_ws:
            if ws_ver:
                found[rust_tower_rel] = ws_ver
            else:
                errors.append(f"{rust_tower_rel}: version.workspace = true but workspace version missing")
        else:
            errors.append(f"{rust_tower_rel}: failed to extract package version")
        m_tw_dep = re.search(
            r'^\s*sluice\s*=\s*\{[^}]*version\s*=\s*"(\d+\.\d+\.\d+)"',
            tower_txt,
            flags=re.MULTILINE,
        )
        if not m_tw_dep:
            errors.append(f"{rust_tower_rel}: failed to extract sluice dependency version")
        else:
            found[f"{rust_tower_rel} (sluice dep)"] = m_tw_dep.group(1)

    _extract_regex(
        "modules/telemetry/include/sluice/telemetry/otlp.hpp",
        r'#define\s+SLUICE_TELEMETRY_SCOPE_VERSION\s+"(\d+\.\d+\.\d+)"',
    )
    _extract_regex(
        "MODULE.bazel",
        r'module\s*\([^)]*version\s*=\s*"(\d+\.\d+\.\d+)"',
        flags=re.DOTALL,
    )
    _extract_regex(
        "flake.nix",
        r'^\s*version\s*=\s*"(\d+\.\d+\.\d+)";',
        flags=re.MULTILINE,
    )
    _extract_regex(
        "packaging/nix/flake.nix",
        r'^\s*version\s*=\s*"(\d+\.\d+\.\d+)";',
        flags=re.MULTILINE,
    )
    _extract_regex(
        "packaging/homebrew/sluice.rb",
        r'/archive/refs/tags/v(\d+\.\d+\.\d+)\.tar\.gz"',
    )

    unique = sorted(set(found.values()))
    if len(unique) > 1:
        detail = ", ".join(f"{k}={v}" for k, v in sorted(found.items()))
        errors.append(f"Cross-repo release version mismatch: {detail}")
    return unique[0] if unique else ""


def extract_metrics(root: pathlib.Path, errors: list[str]) -> RepoMetrics | None:
    wl = parse_exports_whitelist(root / "cmake" / "exports_whitelist.txt", errors)
    lds = parse_linker_script(root / "cmake" / "sluice.lds", errors)
    def_syms = parse_def_file(root / "cmake" / "sluice.def", errors)

    if wl and lds and wl != lds:
        wl_only = sorted(set(wl) - set(lds))
        lds_only = sorted(set(lds) - set(wl))
        ver_mismatch = sorted(
            (s, wl[s], lds[s]) for s in set(wl) & set(lds) if wl[s] != lds[s]
        )
        errors.append(
            "Export mismatch between cmake/exports_whitelist.txt and cmake/sluice.lds: "
            f"wl_only={wl_only}, lds_only={lds_only}, ver_mismatch={ver_mismatch}"
        )

    if wl and def_syms and set(wl) != def_syms:
        wl_only = sorted(set(wl) - def_syms)
        def_only = sorted(def_syms - set(wl))
        errors.append(
            "Export mismatch between cmake/exports_whitelist.txt and cmake/sluice.def: "
            f"wl_only={wl_only}, def_only={def_only}"
        )

    core_headers, opt_in_headers = parse_cxx_header_counts(
        root / "tests" / "scripts" / "check_cxx_includes.py", errors
    )

    core_bfs_files = sorted((root / "formal").glob("check_*.py"))
    module_bfs_files = sorted(root.glob("modules/*/formal/check_*.py"))
    release_version = parse_release_versions(root, errors)

    if not wl:
        errors.append("No symbols extracted from cmake/exports_whitelist.txt")
        return None

    ver_counts = dict(sorted(Counter(wl.values()).items(), key=lambda kv: _version_sort_key(kv[0])))
    latest_ver = max(ver_counts, key=_version_sort_key)

    return RepoMetrics(
        total_exports=len(wl),
        version_counts=ver_counts,
        latest_version=latest_ver,
        core_headers=core_headers,
        opt_in_headers=opt_in_headers,
        total_headers=core_headers + opt_in_headers,
        core_bfs=len(core_bfs_files),
        module_bfs=len(module_bfs_files),
        total_bfs=len(core_bfs_files) + len(module_bfs_files),
        release_version=release_version,
    )


def _check_forbidden_stale_patterns(
    rel_path: str,
    text: str,
    metrics: RepoMetrics,
    errors: list[str],
) -> None:
    lines = text.splitlines()
    for lineno, line in enumerate(lines, start=1):
        # 1. Any explicit "planned SLUICE_1.7" / "SLUICE_1.7 (planned)" claim
        if re.search(r"SLUICE_1\.7`?\s*\(\s*planned\s*\)", line, re.IGNORECASE) or re.search(
            r"planned\s+`?SLUICE_1\.7\b", line, re.IGNORECASE
        ):
            errors.append(
                f"{rel_path}:{lineno}: stale claim that SLUICE_1.7 is still planned (live latest is {metrics.latest_version})"
            )

        # 2. Stale MACHO_CURRENT_VERSION 1.6.0 / 1.7.0
        if "MACHO_CURRENT_VERSION 1.6.0" in line or "MACHO_CURRENT_VERSION 1.7.0" in line:
            errors.append(
                f"{rel_path}:{lineno}: stale MACHO_CURRENT_VERSION (live latest is {metrics.latest_version})"
            )

        # 3. Stale 83-symbol and 93-symbol claims (allow historical SLUICE_1.6 / SLUICE_1.7 cumulative table rows)
        if re.search(r"\b83\b", line):
            is_hist_v16_row = bool(
                re.search(r"\|\s*`?SLUICE_1\.6`?\s*\|\s*\+3\s*\|\s*83\s*\|", line)
            )
            if not is_hist_v16_row and re.search(
                r"(exact\s+83[- ]symbol|strictly\s+the\s+83\s+C99|=\s*\*\*83\*\*|"
                r"83[- ]symbol\s+(?:ELF|C99|whitelist|export)|83\s+exported\s+symbols)",
                line,
                re.IGNORECASE,
            ):
                errors.append(
                    f"{rel_path}:{lineno}: stale 83-symbol count (live exports={metrics.total_exports})"
                )
        if re.search(r"\b93\b", line):
            is_hist_v17_row = bool(
                re.search(r"\|\s*`?SLUICE_1\.7`?\s*\|\s*\+10\s*\|\s*(?:\*\*)?93(?:\*\*)?\s*\|", line)
            )
            if not is_hist_v17_row and re.search(
                r"(exact\s+93[- ]symbol|strictly\s+the\s+93\s+C99|=\s*\*\*93\*\*|"
                r"93[- ]symbol\s+(?:ELF|C99|whitelist|export)|93\s+exported\s+symbols)",
                line,
                re.IGNORECASE,
            ):
                errors.append(
                    f"{rel_path}:{lineno}: stale 93-symbol count (live exports={metrics.total_exports})"
                )

        # 4. Stale C++ header counts (16/16, 14 core, 15 core, 17 checked)
        if re.search(r"16/16\s*\**\s*headers|\b14\s+core\b|\b15\s+core\b|\b17\s+checked\s+C\+\+", line):
            errors.append(
                f"{rel_path}:{lineno}: stale C++ header count (live={metrics.total_headers}: "
                f"{metrics.core_headers} core + {metrics.opt_in_headers} opt-in exception)"
            )

        # 5. Stale 7 exhaustive BFS checker count
        if re.search(r"\*\*7\*\*\s+exhaustive\s+BFS", line):
            errors.append(
                f"{rel_path}:{lineno}: stale BFS checker count 7 (live={metrics.total_bfs}: "
                f"{metrics.core_bfs} core + {metrics.module_bfs} module)"
            )

        # 6. Numeric consistency checks on structured metric phrases
        for m in re.finditer(r"exact\s+(\d+)[- ]symbol\s+`?cmake/sluice\.def`?", line):
            val = int(m.group(1))
            if val != metrics.total_exports:
                errors.append(
                    f"{rel_path}:{lineno}: cmake/sluice.def symbol count {val} != live {metrics.total_exports}"
                )
        for m in re.finditer(r"strictly\s+the\s+(\d+)\s+C99\s+`?slc_\*`?\s+symbols", line):
            val = int(m.group(1))
            if val != metrics.total_exports:
                errors.append(
                    f"{rel_path}:{lineno}: C99 symbol count {val} != live {metrics.total_exports}"
                )
        for m in re.finditer(r"offline\s+(\d+)[- ]symbol\s+ELF\s+bucket\s+verifier", line):
            val = int(m.group(1))
            if val != metrics.total_exports:
                errors.append(
                    f"{rel_path}:{lineno}: ELF bucket verifier count {val} != live {metrics.total_exports}"
                )
        for m in re.finditer(r"\*\*(\d+)\s+exhaustive\s+BFS\s+model\s+checkers\*\*", line):
            val = int(m.group(1))
            if val != metrics.total_bfs:
                errors.append(
                    f"{rel_path}:{lineno}: BFS checker count {val} != live {metrics.total_bfs}"
                )
        for m in re.finditer(r"\*\*(\d+)\*\*\s+exhaustive\s+BFS\s+model\s+checkers", line):
            val = int(m.group(1))
            if val != metrics.total_bfs:
                errors.append(
                    f"{rel_path}:{lineno}: BFS checker count {val} != live {metrics.total_bfs}"
                )


def _require_pattern(
    rel_path: str,
    text: str,
    pattern: str,
    desc: str,
    errors: list[str],
) -> None:
    if not re.search(pattern, text, flags=re.MULTILINE):
        errors.append(f"{rel_path}: missing expected metric ({desc})")


def check_docs(root: pathlib.Path, metrics: RepoMetrics, errors: list[str]) -> None:
    # 1. README.md
    readme_rel = "README.md"
    readme_path = root / readme_rel
    if not readme_path.is_file():
        errors.append(f"Missing {readme_rel}")
    else:
        txt = readme_path.read_text(encoding="utf-8")
        _check_forbidden_stale_patterns(readme_rel, txt, metrics, errors)
        _require_pattern(
            readme_rel,
            txt,
            rf"exact\s+{metrics.total_exports}-symbol\s+`cmake/sluice\.def`",
            f"exact {metrics.total_exports}-symbol cmake/sluice.def",
            errors,
        )
        _require_pattern(
            readme_rel,
            txt,
            rf"strictly\s+the\s+{metrics.total_exports}\s+C99\s+`slc_\*`\s+symbols\s+defined\s+in\s+`cmake/sluice\.def`",
            f"strictly the {metrics.total_exports} C99 slc_* symbols in cmake/sluice.def",
            errors,
        )
        _require_pattern(
            readme_rel,
            txt,
            rf"=\s*\*\*{metrics.total_exports}\*\*\s+ELF\s+symbol\s+exports",
            f"= **{metrics.total_exports}** ELF symbol exports",
            errors,
        )
        _require_pattern(
            readme_rel,
            txt,
            rf"\*\*{metrics.total_headers}/{metrics.total_headers}\*\*\s+headers:\s+{metrics.core_headers}\s+core\s+\+\s+{metrics.opt_in_headers}\s+opt-in\s+exception",
            f"**{metrics.total_headers}/{metrics.total_headers}** headers: {metrics.core_headers} core + {metrics.opt_in_headers} opt-in exception",
            errors,
        )
        _require_pattern(
            readme_rel,
            txt,
            rf"\*\*{metrics.total_bfs}\*\*\s+exhaustive\s+BFS\s+model\s+checkers\s*\(\*\*{metrics.core_bfs}\*\*\s+core.*?\*\*{metrics.module_bfs}\*\*\s+module",
            f"**{metrics.total_bfs}** exhaustive BFS model checkers (**{metrics.core_bfs}** core + **{metrics.module_bfs}** module)",
            errors,
        )
        _require_pattern(
            readme_rel,
            txt,
            rf"offline\s+{metrics.total_exports}-symbol\s+ELF\s+bucket\s+verifier",
            f"offline {metrics.total_exports}-symbol ELF bucket verifier",
            errors,
        )

    # 2. docs/architecture_and_abi_stability.md
    arch_rel = "docs/architecture_and_abi_stability.md"
    arch_path = root / arch_rel
    if not arch_path.is_file():
        errors.append(f"Missing {arch_rel}")
    else:
        txt = arch_path.read_text(encoding="utf-8")
        _check_forbidden_stale_patterns(arch_rel, txt, metrics, errors)
        _require_pattern(
            arch_rel,
            txt,
            rf"\*\*{metrics.total_headers}\s+checked\s+C\+\+\s+public\s+headers\*\*:\s*\*\*{metrics.core_headers}\s+core\*\*.*?\*\*{metrics.opt_in_headers}\s+independent\s+opt-in\s+exception\s+headers\*\*",
            f"**{metrics.total_headers} checked C++ public headers**: **{metrics.core_headers} core** + **{metrics.opt_in_headers} independent opt-in exception headers**",
            errors,
        )
        _require_pattern(
            arch_rel,
            txt,
            rf"\|\s*`{re.escape(metrics.latest_version)}`\s*\|\s*\+{metrics.version_counts[metrics.latest_version]}\s*\|\s*\*\*{metrics.total_exports}\*\*\s*\|",
            f"symbol version table row for {metrics.latest_version} (+{metrics.version_counts[metrics.latest_version]}, **{metrics.total_exports}**)",
            errors,
        )
        _require_pattern(
            arch_rel,
            txt,
            rf"\*\*{metrics.total_bfs}\s+exhaustive\s+BFS\s+model\s+checkers\*\*\s*\(\*\*{metrics.core_bfs}\s+core\*\*.*?\*\*{metrics.module_bfs}\s+opt-in\s+module\*\*",
            f"**{metrics.total_bfs} exhaustive BFS model checkers** (**{metrics.core_bfs} core** + **{metrics.module_bfs} opt-in module**)",
            errors,
        )

    # 3. docs/research/v1_0_and_beyond_roadmap.md
    road_rel = "docs/research/v1_0_and_beyond_roadmap.md"
    road_path = root / road_rel
    if not road_path.is_file():
        errors.append(f"Missing {road_rel}")
    else:
        txt = road_path.read_text(encoding="utf-8")
        _check_forbidden_stale_patterns(road_rel, txt, metrics, errors)
        _require_pattern(
            road_rel,
            txt,
            rf"`{re.escape(metrics.latest_version)}`\s+{metrics.total_exports}-symbol",
            f"{metrics.latest_version} {metrics.total_exports}-symbol baseline",
            errors,
        )
        _require_pattern(
            road_rel,
            txt,
            rf"{metrics.total_exports}\s+exported\s+symbols",
            f"{metrics.total_exports} exported symbols",
            errors,
        )
        _require_pattern(
            road_rel,
            txt,
            rf"{metrics.total_headers}\s+checked\s+headers:\s+{metrics.core_headers}\s+core\s+\+\s+{metrics.opt_in_headers}\s+opt-in\s+exception",
            f"{metrics.total_headers} checked headers: {metrics.core_headers} core + {metrics.opt_in_headers} opt-in exception",
            errors,
        )
        _require_pattern(
            road_rel,
            txt,
            rf"\*\*{metrics.total_bfs}\*\*\s+exhaustive\s+BFS\s+model\s+checkers.*?\*\*{metrics.core_bfs}\*\*\s+core.*?\*\*{metrics.module_bfs}\*\*\s+module",
            f"**{metrics.total_bfs}** exhaustive BFS model checkers (**{metrics.core_bfs}** core + **{metrics.module_bfs}** module)",
            errors,
        )
        _require_pattern(
            road_rel,
            txt,
            r"bindings/python/",
            "in-tree bindings/python/ reference",
            errors,
        )


def check_repo(root: pathlib.Path, *, quiet: bool = False) -> tuple[int, list[str]]:
    errors: list[str] = []
    metrics = extract_metrics(root, errors)
    if metrics is not None:
        check_docs(root, metrics, errors)

    if errors:
        if not quiet:
            for err in errors:
                print(f"ERROR: {err}", file=sys.stderr)
        return 1, errors

    assert metrics is not None
    if not quiet:
        print(
            f"Doc metrics check passed: "
            f"release v{metrics.release_version}, "
            f"{metrics.total_exports} exports ({metrics.latest_version}), "
            f"{metrics.total_headers} C++ headers ({metrics.core_headers} core + {metrics.opt_in_headers} opt-in exception), "
            f"{metrics.total_bfs} BFS checkers ({metrics.core_bfs} core + {metrics.module_bfs} module)."
        )
    return 0, []


def _write(path: pathlib.Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _build_synthetic_repo(root: pathlib.Path) -> None:
    _write(root / "CMakeLists.txt", "project(sluice VERSION 1.4.0 LANGUAGES C CXX)\n")
    _write(
        root / "include" / "sluice" / "sluice_c.h",
        "#define SLC_VERSION_MAJOR 1u\n"
        "#define SLC_VERSION_MINOR 4u\n"
        "#define SLC_VERSION_PATCH 0u\n"
        '#define SLC_VERSION_STRING "1.4.0"\n',
    )
    _write(
        root / "packaging" / "vcpkg" / "vcpkg.json",
        '{"name": "sluice", "version-semver": "1.4.0"}\n',
    )
    _write(
        root / "packaging" / "conan" / "conanfile.py",
        'class SluiceConan:\n    version = "1.4.0"\n',
    )
    _write(
        root / "bindings" / "python" / "pyproject.toml",
        '[project]\nname = "sluice-runtime"\nversion = "1.4.0"\n',
    )
    _write(
        root / "bindings" / "python" / "CMakeLists.txt",
        "project(sluice_python VERSION 1.4.0 LANGUAGES C)\n",
    )
    _write(
        root / "bindings" / "python" / "sluice" / "__init__.py",
        '__version__: str = "1.4.0"\n',
    )
    _write(
        root / "bindings" / "rust" / "Cargo.toml",
        '[workspace]\nmembers = ["sluice", "sluice-ipc", "sluice-tower"]\n\n[workspace.package]\nversion = "1.4.0"\n',
    )
    _write(
        root / "bindings" / "rust" / "sluice" / "Cargo.toml",
        '[dependencies]\nsluice-sys = { version = "1.4.0", path = "../sluice-sys" }\n',
    )
    _write(
        root / "bindings" / "rust" / "sluice-ipc" / "Cargo.toml",
        '[package]\nname = "sluice-ipc"\nversion.workspace = true\n',
    )
    _write(
        root / "bindings" / "rust" / "sluice-tower" / "Cargo.toml",
        '[package]\nname = "sluice-tower"\nversion.workspace = true\n\n'
        '[dependencies]\nsluice = { version = "1.4.0", path = "../sluice", features = ["tokio"] }\n',
    )
    _write(
        root / "modules" / "telemetry" / "include" / "sluice" / "telemetry" / "otlp.hpp",
        '#define SLUICE_TELEMETRY_SCOPE_VERSION "1.4.0"\n',
    )
    _write(
        root / "MODULE.bazel",
        'module(\n    name = "sluice",\n    version = "1.4.0",\n)\n',
    )
    _write(
        root / "flake.nix",
        'version = "1.4.0";\n',
    )
    _write(
        root / "packaging" / "nix" / "flake.nix",
        'version = "1.4.0";\n',
    )
    _write(
        root / "packaging" / "homebrew" / "sluice.rb",
        'url "https://github.com/luyoi1/sluice/archive/refs/tags/v1.4.0.tar.gz"\n',
    )
    _write(
        root / "cmake" / "exports_whitelist.txt",
        "slc_a @@SLUICE_1.0\nslc_b @@SLUICE_1.7\n",
    )
    _write(
        root / "cmake" / "sluice.lds",
        "SLUICE_1.0 {\n  global:\n    slc_a;\n  local:\n    *;\n};\n\n"
        "SLUICE_1.7 {\n  global:\n    slc_b;\n} SLUICE_1.0;\n",
    )
    _write(root / "cmake" / "sluice.def", "EXPORTS\n    slc_a\n    slc_b\n")
    _write(
        root / "tests" / "scripts" / "check_cxx_includes.py",
        'CORE_EXPECTED_HEADERS = {"a": {}, "b": {}}\n'
        'OPT_IN_EXCEPTION_HEADERS = {"e": {}}\n',
    )
    _write(root / "formal" / "check_core_one.py", "")
    _write(root / "modules" / "m1" / "formal" / "check_mod_one.py", "")
    _write(
        root / "README.md",
        "exact 2-symbol `cmake/sluice.def`\n"
        "strictly the 2 C99 `slc_*` symbols defined in `cmake/sluice.def`\n"
        "= **2** ELF symbol exports\n"
        "**3/3** headers: 2 core + 1 opt-in exception\n"
        "**2** exhaustive BFS model checkers (**1** core + **1** module)\n"
        "offline 2-symbol ELF bucket verifier\n",
    )
    _write(
        root / "docs" / "architecture_and_abi_stability.md",
        "**3 checked C++ public headers**: **2 core** + **1 independent opt-in exception headers**\n"
        "| `SLUICE_1.7` | +1 | **2** | timer |\n"
        "**2 exhaustive BFS model checkers** (**1 core** + **1 opt-in module**)\n",
    )
    _write(
        root / "docs" / "research" / "v1_0_and_beyond_roadmap.md",
        "`SLUICE_1.7` 2-symbol baseline\n"
        "2 exported symbols\n"
        "3 checked headers: 2 core + 1 opt-in exception\n"
        "**2** exhaustive BFS model checkers (**1** core + **1** module)\n"
        "in-tree `bindings/python/` extension\n",
    )


def run_self_tests() -> int:
    # 0. Clean synthetic baseline must pass
    with tempfile.TemporaryDirectory() as tmp:
        r = pathlib.Path(tmp)
        _build_synthetic_repo(r)
        rc, errs = check_repo(r, quiet=True)
        assert rc == 0 and not errs, f"Expected synthetic baseline to pass, got: {errs}"

    cases = [
        ("export_def_mismatch", lambda r: _write(r / "cmake" / "sluice.def", "EXPORTS\n    slc_a\n"), "mismatch"),
        ("stale_83_symbol", lambda r: _write(r / "README.md", (r / "README.md").read_text() + "exact 83-symbol `cmake/sluice.def`\n"), "stale 83-symbol"),
        ("stale_93_symbol", lambda r: _write(r / "README.md", (r / "README.md").read_text() + "exact 93-symbol `cmake/sluice.def`\n"), "stale 93-symbol"),
        ("stale_16_16_headers", lambda r: _write(r / "README.md", (r / "README.md").read_text() + "**16/16** headers: 14 core + 2 opt-in exception\n"), "stale C++ header count"),
        ("stale_7_bfs", lambda r: _write(r / "README.md", (r / "README.md").read_text() + "**7** exhaustive BFS model checkers\n"), "stale BFS checker count"),
        ("stale_planned_1_7", lambda r: _write(r / "docs" / "architecture_and_abi_stability.md", (r / "docs" / "architecture_and_abi_stability.md").read_text() + "`SLUICE_1.7` (planned)\n"), "still planned"),
        ("extra_bfs_checker", lambda r: _write(r / "formal" / "check_core_two.py", ""), "exhaustive BFS model checkers"),
        ("extra_cxx_header", lambda r: _write(r / "tests" / "scripts" / "check_cxx_includes.py", 'CORE_EXPECTED_HEADERS = {"a": {}, "b": {}, "c": {}}\nOPT_IN_EXCEPTION_HEADERS = {"e": {}}\n'), "4/4"),
        (
            "version_drift_otlp",
            lambda r: _write(
                r / "modules" / "telemetry" / "include" / "sluice" / "telemetry" / "otlp.hpp",
                '#define SLUICE_TELEMETRY_SCOPE_VERSION "1.3.0"\n',
            ),
            "Cross-repo release version mismatch",
        ),
        (
            "version_drift_rust_dep",
            lambda r: _write(
                r / "bindings" / "rust" / "sluice" / "Cargo.toml",
                '[dependencies]\nsluice-sys = { version = "1.3.0", path = "../sluice-sys" }\n',
            ),
            "Cross-repo release version mismatch",
        ),
        (
            "version_drift_c_patch_macro",
            lambda r: _write(
                r / "include" / "sluice" / "sluice_c.h",
                "#define SLC_VERSION_MAJOR 1u\n"
                "#define SLC_VERSION_MINOR 4u\n"
                "#define SLC_VERSION_PATCH 1u\n"
                '#define SLC_VERSION_STRING "1.4.0"\n',
            ),
            "Cross-repo release version mismatch",
        ),
        (
            "version_drift_py_init",
            lambda r: _write(
                r / "bindings" / "python" / "sluice" / "__init__.py",
                '__version__: str = "1.3.0"\n',
            ),
            "Cross-repo release version mismatch",
        ),
        (
            "version_drift_rust_ipc",
            lambda r: _write(
                r / "bindings" / "rust" / "sluice-ipc" / "Cargo.toml",
                '[package]\nname = "sluice-ipc"\nversion = "1.3.0"\n',
            ),
            "Cross-repo release version mismatch",
        ),
        (
            "version_drift_rust_tower",
            lambda r: _write(
                r / "bindings" / "rust" / "sluice-tower" / "Cargo.toml",
                '[package]\nname = "sluice-tower"\nversion = "1.3.0"\n\n'
                '[dependencies]\nsluice = { version = "1.4.0", path = "../sluice" }\n',
            ),
            "Cross-repo release version mismatch",
        ),
        (
            "version_drift_rust_tower_dep",
            lambda r: _write(
                r / "bindings" / "rust" / "sluice-tower" / "Cargo.toml",
                '[package]\nname = "sluice-tower"\nversion.workspace = true\n\n'
                '[dependencies]\nsluice = { version = "1.3.0", path = "../sluice" }\n',
            ),
            "Cross-repo release version mismatch",
        ),
        (
            "version_drift_bazel",
            lambda r: _write(
                r / "MODULE.bazel",
                'module(\n    name = "sluice",\n    version = "1.3.0",\n)\n',
            ),
            "Cross-repo release version mismatch",
        ),
    ]
    for name, mutate, needle in cases:
        with tempfile.TemporaryDirectory() as tmp:
            r = pathlib.Path(tmp)
            _build_synthetic_repo(r)
            mutate(r)
            rc, errs = check_repo(r, quiet=True)
            assert rc != 0 and any(needle in e for e in errs), (
                f"Self-test {name} failed: rc={rc}, errs={errs!r}, expected needle={needle!r}"
            )

    print(f"check_doc_metrics.py self-tests passed ({len(cases) + 1}/{len(cases) + 1}).")
    return 0


def main() -> int:
    default_root = pathlib.Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(
        description="Verify documented Sluice metrics match live repo sources."
    )
    parser.add_argument("--root", type=pathlib.Path, default=default_root)
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run built-in negative-control drift detection self-tests.",
    )
    args = parser.parse_args()
    if args.self_test:
        return run_self_tests()
    rc, _ = check_repo(args.root.resolve())
    return rc


if __name__ == "__main__":
    sys.exit(main())
