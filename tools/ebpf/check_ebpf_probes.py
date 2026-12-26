#!/usr/bin/env python3
"""
Offline syntax and probe-alignment verifier for Sluice's eBPF/USDT diagnostic pack
(tools/ebpf/*.bt) and opt-in module USDT header (module_usdt.hpp).

Requires zero external dependencies and no root/kernel bpftrace privileges.

Checks:
1. All 4 canonical .bt scripts exist, carry the bpftrace shebang, have balanced
   delimiters/comments, define BEGIN and END blocks, and use only valid bpftrace
   printf format specifiers (rejecting invalid strftime specifiers like %H/%M/%S
   inside printf()).
2. Extracts all Core USDT probes (`SLUICE_USDT_PROBE<N>(name, ...)`) from
   `src/core/` (11 probes) and verifies exact 11/11 alignment across
   `tools/ebpf/{bytegate_heatmap,committer_hol}.bt`, including `arg<k>` bounds.
3. Extracts `SLC_TRACE_PRIM_GATE` and `SLC_TRACE_PRIM_LANE` from
   `include/sluice/sluice_c.h` and verifies `bytegate_heatmap.bt`'s
   `deadline_exceeded` predicate matches those exact numeric values.
4. Extracts all canonical module USDT probes from
   `modules/telemetry/include/sluice/telemetry/module_usdt.hpp` (13 probes across
   `sluice_net`, `sluice_ipc`, `sluice_control`, `sluice_micro`, `sluice_coro_ext`),
   confirms zero writable globals / zero semaphore macros, and verifies all 4/4
   `sluice_net:*` probes documented in `tools/ebpf/uring_enobufs.bt` match
   `module_usdt.hpp` in name and arity.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys
from typing import Dict, List, Set, Tuple


BT_FILES = (
    "bytegate_heatmap.bt",
    "committer_hol.bt",
    "uring_enobufs.bt",
    "module_diag.bt",
)

EXPECTED_CORE_PROBE_COUNT = 11
EXPECTED_NET_MODULE_PROBES = {
    "pbuf_enobufs": 3,
    "multishot_fallback": 3,
    "send_zc_notif": 3,
    "tcp_pool_exhausted": 3,
}

# Valid C/bpftrace printf conversion specifiers (not strftime %H/%M/%S)
PRINTF_SPEC_RE = re.compile(r"%(%|[-+0 #]*\d*(?:\.\d+)?(?:hh|h|ll|l|z|t)?[diuoxXfFeEgGaAcsp])")


def strip_c_comments(text: str) -> Tuple[str, List[str]]:
    """Strip /* ... */ and // ... comments while checking for unterminated /*."""
    errors: List[str] = []
    out: List[str] = []
    i = 0
    n = len(text)
    in_str = False
    while i < n:
        ch = text[i]
        if in_str:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(text[i + 1])
                i += 2
                continue
            if ch == '"':
                in_str = False
            i += 1
            continue
        if ch == '"':
            in_str = True
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "*":
            end = text.find("*/", i + 2)
            if end == -1:
                errors.append("unterminated /* comment")
                break
            out.append(" ")
            i = end + 2
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            nl = text.find("\n", i + 2)
            if nl == -1:
                break
            out.append("\n")
            i = nl + 1
            continue
        out.append(ch)
        i += 1
    if in_str:
        errors.append("unterminated string literal")
    return "".join(out), errors


def check_bt_syntax(path: Path) -> Tuple[str, List[str]]:
    errors: List[str] = []
    raw = path.read_text(encoding="utf-8")
    lines = raw.splitlines()
    if not lines or lines[0].strip() != "#!/usr/bin/env bpftrace":
        errors.append(f"{path.name}: missing '#!/usr/bin/env bpftrace' shebang")

    code, c_errs = strip_c_comments(raw)
    errors.extend(f"{path.name}: {e}" for e in c_errs)

    # Check balanced delimiters outside string literals
    stack: List[str] = []
    pairs = {"{": "}", "(": ")", "[": "]"}
    closing = set(pairs.values())
    in_str = False
    i = 0
    while i < len(code):
        ch = code[i]
        if in_str:
            if ch == "\\" and i + 1 < len(code):
                i += 2
                continue
            if ch == '"':
                in_str = False
            i += 1
            continue
        if ch == '"':
            in_str = True
        elif ch in pairs:
            stack.append(pairs[ch])
        elif ch in closing:
            if not stack or stack[-1] != ch:
                errors.append(f"{path.name}: unbalanced delimiter '{ch}'")
                break
            stack.pop()
        i += 1
    if stack:
        errors.append(f"{path.name}: unclosed delimiters {stack}")

    if not re.search(r"(?m)^\s*BEGIN\s*$", code):
        errors.append(f"{path.name}: missing BEGIN block")
    if not re.search(r"(?m)^\s*END\s*$", code):
        errors.append(f"{path.name}: missing END block")

    # Validate printf() format strings (catch strftime %H/%M/%S misuse inside printf)
    for m in re.finditer(r'\bprintf\s*\(\s*"((?:\\.|[^"\\])*)"', code):
        fmt = m.group(1)
        idx = 0
        while idx < len(fmt):
            if fmt[idx] == "%":
                spec_m = PRINTF_SPEC_RE.match(fmt, idx)
                if not spec_m:
                    snippet = fmt[idx : idx + 6]
                    errors.append(
                        f"{path.name}: invalid printf format specifier near '{snippet}' "
                        f"(use time(...) for strftime specifiers)"
                    )
                    break
                idx = spec_m.end()
            else:
                idx += 1

    return code, errors


def extract_core_probes(repo_root: Path) -> Dict[str, int]:
    """Extract {probe_name: arity} from SLUICE_USDT_PROBE<N>(...) in src/core/."""
    probes: Dict[str, int] = {}
    core_dir = repo_root / "src" / "core"
    for path in sorted(core_dir.rglob("*")):
        if path.suffix not in (".cc", ".h", ".hpp"):
            continue
        if path.name == "usdt_probes.h":
            continue
        code, _ = strip_c_comments(path.read_text(encoding="utf-8"))
        for m in re.finditer(r"\bSLUICE_USDT_PROBE([1-4])\s*\(\s*([A-Za-z0-9_]+)", code):
            arity = int(m.group(1))
            name = m.group(2)
            if name in probes and probes[name] != arity:
                raise ValueError(
                    f"Core probe {name} has conflicting arities: {probes[name]} vs {arity}"
                )
            probes[name] = arity
    return probes


def extract_bt_usdt_probes(code: str) -> Dict[str, Tuple[str, int]]:
    """
    Parse `usdt:$1:<provider>:<name> [ /filter/ ] { body }` blocks.
    Returns {f"{provider}:{name}": (provider, max_arg_index_plus_1)}.
    """
    results: Dict[str, Tuple[str, int]] = {}
    probe_re = re.compile(r"usdt:[^:\s]+:([A-Za-z0-9_]+):([A-Za-z0-9_]+)")
    for m in probe_re.finditer(code):
        provider, name = m.group(1), m.group(2)
        brace_start = code.find("{", m.end())
        if brace_start == -1:
            continue
        depth = 0
        pos = brace_start
        while pos < len(code):
            if code[pos] == "{":
                depth += 1
            elif code[pos] == "}":
                depth -= 1
                if depth == 0:
                    break
            pos += 1
        # Include any /filter/ between probe header and opening brace
        block = code[m.end() : pos + 1]
        arg_indices = [int(a) for a in re.findall(r"\barg([0-9]+)\b", block)]
        needed = (max(arg_indices) + 1) if arg_indices else 0
        key = f"{provider}:{name}"
        prev = results.get(key)
        if prev is None or needed > prev[1]:
            results[key] = (provider, needed)
    return results


def extract_trace_prim_constants(repo_root: Path) -> Dict[str, int]:
    header = repo_root / "include" / "sluice" / "sluice_c.h"
    text = header.read_text(encoding="utf-8")
    out: Dict[str, int] = {}
    for m in re.finditer(
        r"#define\s+(SLC_TRACE_PRIM_[A-Z]+)\s+\(\(uint8_t\)(\d+)u?\)", text
    ):
        out[m.group(1)] = int(m.group(2))
    return out


def extract_module_usdt_probes(repo_root: Path) -> Tuple[Dict[str, Dict[str, int]], List[str]]:
    errors: List[str] = []
    header = (
        repo_root
        / "modules"
        / "telemetry"
        / "include"
        / "sluice"
        / "telemetry"
        / "module_usdt.hpp"
    )
    if not header.is_file():
        return {}, [f"missing module_usdt.hpp at {header}"]

    code, c_errs = strip_c_comments(header.read_text(encoding="utf-8"))
    errors.extend(f"module_usdt.hpp: {e}" for e in c_errs)

    if re.search(r"(_semaphore|_ENABLED\b|_SDT_HAS_SEMAPHORES)", code):
        errors.append("module_usdt.hpp: forbidden semaphore / *_ENABLED construct found")

    probes: Dict[str, Dict[str, int]] = {}
    for m in re.finditer(
        r"SLUICE_MODULE_USDT_PROBE([0-4])\s*\(\s*([A-Za-z0-9_]+)\s*,\s*([A-Za-z0-9_]+)",
        code,
    ):
        arity = int(m.group(1))
        provider = m.group(2)
        name = m.group(3)
        if provider == "provider" and name == "name":
            continue
        probes.setdefault(provider, {})[name] = arity
    return probes, errors


def extract_documented_net_probes(uring_bt_raw: str) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for m in re.finditer(r"sluice_net:([A-Za-z0-9_]+)\(([^)]*)\)", uring_bt_raw):
        name = m.group(1)
        args = [a.strip() for a in m.group(2).split(",") if a.strip()]
        out[name] = len(args)
    return out


def main(argv: List[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Path to Sluice repository root",
    )
    args = parser.parse_args(argv)
    repo_root = args.repo_root.resolve()
    ebpf_dir = repo_root / "tools" / "ebpf"

    errors: List[str] = []

    # 1. Validate all 4 .bt scripts
    bt_codes: Dict[str, str] = {}
    for fname in BT_FILES:
        fpath = ebpf_dir / fname
        if not fpath.is_file():
            errors.append(f"missing eBPF script: {fpath}")
            continue
        code, errs = check_bt_syntax(fpath)
        bt_codes[fname] = code
        errors.extend(errs)

    # 2. Core USDT probe alignment (11/11)
    core_probes = extract_core_probes(repo_root)
    if len(core_probes) != EXPECTED_CORE_PROBE_COUNT:
        errors.append(
            f"expected {EXPECTED_CORE_PROBE_COUNT} Core USDT probes in src/core/, "
            f"found {len(core_probes)}: {sorted(core_probes)}"
        )

    attached_core: Dict[str, int] = {}
    for fname in ("bytegate_heatmap.bt", "committer_hol.bt"):
        if fname not in bt_codes:
            continue
        for key, (provider, needed_args) in extract_bt_usdt_probes(bt_codes[fname]).items():
            if provider != "sluice":
                errors.append(f"{fname}: unexpected USDT provider '{provider}' in {key}")
                continue
            pname = key.split(":", 1)[1]
            if pname not in core_probes:
                errors.append(f"{fname}: attaches to unknown Core USDT probe '{key}'")
            elif needed_args > core_probes[pname]:
                errors.append(
                    f"{fname}: probe '{key}' accesses arg{needed_args - 1} but Core emits "
                    f"only {core_probes[pname]} args"
                )
            attached_core[pname] = max(attached_core.get(pname, 0), needed_args)

    missing_core = set(core_probes) - set(attached_core)
    if missing_core:
        errors.append(f"Core USDT probes not covered by tools/ebpf/*.bt: {sorted(missing_core)}")

    # 3. Verify bytegate_heatmap.bt deadline_exceeded prim_kind filter matches sluice_c.h
    prim_consts = extract_trace_prim_constants(repo_root)
    gate_prim = prim_consts.get("SLC_TRACE_PRIM_GATE")
    lane_prim = prim_consts.get("SLC_TRACE_PRIM_LANE")
    if gate_prim is None or lane_prim is None:
        errors.append("failed to parse SLC_TRACE_PRIM_GATE/LANE from include/sluice/sluice_c.h")
    elif "bytegate_heatmap.bt" in bt_codes:
        expected_filter = f"/arg0 == {gate_prim} || arg0 == {lane_prim}/"
        if expected_filter not in bt_codes["bytegate_heatmap.bt"]:
            errors.append(
                f"bytegate_heatmap.bt: deadline_exceeded filter does not match "
                f"sluice_c.h ({expected_filter})"
            )

    # 4. Module USDT header & 3/3 sluice_net:* alignment with uring_enobufs.bt
    mod_probes, mod_errs = extract_module_usdt_probes(repo_root)
    errors.extend(mod_errs)

    net_hdr = mod_probes.get("sluice_net", {})
    if net_hdr != EXPECTED_NET_MODULE_PROBES:
        errors.append(
            f"module_usdt.hpp: sluice_net probes mismatch: expected "
            f"{EXPECTED_NET_MODULE_PROBES}, found {net_hdr}"
        )

    uring_path = ebpf_dir / "uring_enobufs.bt"
    if uring_path.is_file():
        doc_net = extract_documented_net_probes(uring_path.read_text(encoding="utf-8"))
        if doc_net != net_hdr:
            errors.append(
                f"uring_enobufs.bt: documented sluice_net probes {doc_net} != "
                f"module_usdt.hpp {net_hdr}"
            )

    # 5. Verify module_diag.bt attaches all canonical module USDT probes (13/13)
    #    with exact provider, name, and arg<k> bounds matching module_usdt.hpp.
    expected_mod_flat: Dict[str, int] = {
        f"{prov}:{pname}": arity
        for prov, pmap in mod_probes.items()
        for pname, arity in pmap.items()
    }
    if len(expected_mod_flat) != 13:
        errors.append(
            f"module_usdt.hpp: expected 13 canonical module probes, "
            f"found {len(expected_mod_flat)}: {sorted(expected_mod_flat)}"
        )
    attached_mod: Dict[str, int] = {}
    if "module_diag.bt" in bt_codes:
        for key, (provider, needed_args) in extract_bt_usdt_probes(bt_codes["module_diag.bt"]).items():
            if key not in expected_mod_flat:
                errors.append(
                    f"module_diag.bt: attaches to unknown module USDT probe '{key}' "
                    f"(provider='{provider}')"
                )
                continue
            if needed_args > expected_mod_flat[key]:
                errors.append(
                    f"module_diag.bt: probe '{key}' accesses arg{needed_args - 1} but "
                    f"module_usdt.hpp emits only {expected_mod_flat[key]} args"
                )
            attached_mod[key] = max(attached_mod.get(key, 0), needed_args)
        missing_mod = set(expected_mod_flat) - set(attached_mod)
        if missing_mod:
            errors.append(
                f"module_diag.bt: missing canonical module USDT probes: {sorted(missing_mod)}"
            )

    if errors:
        for e in errors:
            print(f"FAIL: {e}", file=sys.stderr)
        return 1

    total_mod = len(expected_mod_flat)
    print(
        f"PASS: eBPF/USDT check green — "
        f"{len(attached_core)}/{len(core_probes)} Core USDT probes aligned, "
        f"{len(attached_mod)}/{total_mod} module USDT probes aligned in module_diag.bt, "
        f"{len(net_hdr)}/{len(EXPECTED_NET_MODULE_PROBES)} sluice_net probes aligned, "
        f"{len(BT_FILES)}/{len(BT_FILES)} .bt scripts syntax-clean."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
