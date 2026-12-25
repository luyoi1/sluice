#!/usr/bin/env python3
"""
Cross-platform object-file (.o) symbol-version creep gate for include/sluice/asio.hpp.

Verifies 5 positive-control TUs and 10 negative-control TUs across {c++17, c++20} x {-O0, -O2}:
  - TU-1 (1.0-only): UND slc_* subset of {SLUICE_1.0} (0 SLUICE_1.1..1.7)
  - TU-2 (1.3 callback-only): UND slc_* subset of {SLUICE_1.0, SLUICE_1.3} (0 SLUICE_1.1/1.2/1.4/1.5/1.6/1.7)
  - TU-3 (1.3 CQ-bridge-only): UND slc_* subset of {SLUICE_1.0, SLUICE_1.3} (0 SLUICE_1.1/1.2/1.4/1.5/1.6/1.7)
  - TU-4 (1.4 consumer): UND slc_* subset of {SLUICE_1.0, SLUICE_1.3, SLUICE_1.4}, verifying
    real 1.4 symbols (try_acquire, intrusive_executor, async_acquire_permit)
  - TU-5 (1.6/1.7 consumer): UND slc_* subset of {SLUICE_1.0, SLUICE_1.3, SLUICE_1.6, SLUICE_1.7},
    verifying cq_stats, engine_latency, set_trace_mask, get_trace_mask, drain_trace
  - 10 negative controls: verify each expected violating symbol (including 1.1, 1.2, 1.6, 1.7)
    is caught with its exact expected version bucket.

Release gate requires --asio-include <real_asio_include_dir>.
Offline pre-check with tests/asio_mock/include requires explicit --allow-mock-asio.
"""

import argparse
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
from pathlib import Path


def parse_whitelist(wl_path: Path):
    buckets = {}
    ver_re = re.compile(r"^@@(SLUICE_1\.[0-9]+)$")
    with wl_path.open("r", encoding="utf-8") as f:
        for lineno, line in enumerate(f, 1):
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            parts = s.split()
            if len(parts) != 2:
                raise ValueError(f"Malformed whitelist line {lineno}: {line!r}")
            sym, raw_ver = parts
            m = ver_re.match(raw_ver)
            if not m:
                raise ValueError(f"Invalid whitelist version token at line {lineno}: {raw_ver!r}")
            if sym in buckets:
                raise ValueError(f"Duplicate whitelist symbol at line {lineno}: {sym}")
            buckets[sym] = m.group(1)
    if len(buckets) != 102:
        raise ValueError(f"Expected 102 frozen symbols in whitelist, got {len(buckets)}")
    if not any(v == "SLUICE_1.10" for v in buckets.values()):
        raise ValueError("Expected SLUICE_1.10 version bucket in whitelist")
    return buckets


def detect_obj_format(obj_path: Path) -> str:
    with obj_path.open("rb") as f:
        hdr = f.read(4)
    if len(hdr) >= 4:
        if hdr == b"\x7fELF":
            return "elf"
        if hdr in (b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf", b"\xce\xfa\xed\xfe", b"\xfe\xed\xfa\xce"):
            return "macho"
        machine = struct.unpack("<H", hdr[:2])[0]
        if machine in (0x8664, 0x014C, 0xAA64, 0x01C4):
            return "coff"
    return "unknown"


def normalize_coff_symbol(tok: str) -> str:
    # Strip Windows DLL import prefixes (__imp_slc_*, __imp__slc_*) and leading underscore
    for prefix in ("__imp__", "__imp_", "_"):
        if tok.startswith(prefix) and tok[len(prefix):].startswith("slc_"):
            return tok[len(prefix):]
    return tok


def extract_und_slc_symbols(obj_path: Path):
    fmt = detect_obj_format(obj_path)
    syms = set()
    if fmt == "macho":
        out = subprocess.check_output(["nm", "-u", str(obj_path)], text=True)
        for line in out.splitlines():
            tok = line.strip().split()[-1] if line.strip() else ""
            if tok.startswith("_slc_"):
                syms.add(tok[1:])
            elif tok.startswith("slc_"):
                syms.add(tok)
    elif fmt == "elf":
        if shutil.which("readelf"):
            out = subprocess.check_output(["readelf", "--syms", "-W", str(obj_path)], text=True)
            for line in out.splitlines():
                parts = line.split()
                if len(parts) >= 8 and parts[6] == "UND":
                    name = parts[7].split("@")[0]
                    if name.startswith("slc_"):
                        syms.add(name)
        else:
            nm_bin = shutil.which("llvm-nm") or "nm"
            out = subprocess.check_output([nm_bin, "-u", str(obj_path)], text=True)
            for line in out.splitlines():
                tok = line.strip().split()[-1] if line.strip() else ""
                name = tok.split("@")[0]
                if name.startswith("slc_"):
                    syms.add(name)
    elif fmt == "coff":
        nm_bin = (
            shutil.which("x86_64-w64-mingw32-nm")
            or shutil.which("llvm-nm")
            or shutil.which("nm")
        )
        if not nm_bin:
            raise RuntimeError("No nm/llvm-nm tool available to inspect COFF object")
        out = subprocess.check_output([nm_bin, "-u", str(obj_path)], text=True)
        for line in out.splitlines():
            tok = line.strip().split()[-1] if line.strip() else ""
            name = normalize_coff_symbol(tok)
            if name.startswith("slc_"):
                syms.add(name)
    else:
        raise RuntimeError(f"Unsupported object format for {obj_path}")
    return syms


TU_1_0_BODY = r"""
#include <sluice/asio.hpp>
#include <asio/bind_allocator.hpp>
#include <asio/bind_cancellation_slot.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/deferred.hpp>
#include <asio/strand.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/co_spawn.hpp>
#  if !defined(SLUICE_INTERNAL_ASIO_MOCK)
#    include <asio/detached.hpp>
#  endif
#  include <asio/use_awaitable.hpp>
#endif
#include <memory>

template <typename T>
struct CustomAlloc {
    using value_type = T;
    CustomAlloc() noexcept = default;
    template <typename U> CustomAlloc(const CustomAlloc<U>&) noexcept {}
    T* allocate(std::size_t n) { return std::allocator<T>{}.allocate(n); }
    void deallocate(T* p, std::size_t n) noexcept { std::allocator<T>{}.deallocate(p, n); }
    template <typename U> bool operator==(const CustomAlloc<U>&) const noexcept { return true; }
    template <typename U> bool operator!=(const CustomAlloc<U>&) const noexcept { return false; }
};

void probe_1_0(sluice::Engine& eng, sluice::ByteGate& gate, sluice::ResourceLane& lane) {
    auto ex = sluice::asio::make_executor(eng);
    ex.execute([]() noexcept {});
    auto st = ::asio::make_strand(ex);
    ::asio::any_io_executor nested(::asio::make_strand(::asio::any_io_executor(ex)));
    ::asio::cancellation_signal sig;

    sluice::asio::async_acquire(
        gate, nullptr, 0u, SLC_LANE_FAST, 64,
        ::asio::bind_executor(
            nested,
            ::asio::bind_allocator(
                CustomAlloc<char>{},
                ::asio::bind_cancellation_slot(
                    sig.slot(),
                    [](slc_err_t, sluice::LeaseGuard) {}))));

    sluice::asio::async_with_permit(
        lane, nullptr, 0u, SLC_LANE_FAST,
        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
        ::asio::bind_executor(
            st,
            ::asio::bind_allocator(
                CustomAlloc<char>{},
                ::asio::bind_cancellation_slot(
                    sig.slot(),
                    [](slc_err_t, slc_err_t) {}))));

#if defined(SLUICE_REQUIRE_CO_AWAIT) && !defined(ASIO_HAS_CO_AWAIT)
#  error "C++20 symbol-creep TU-1 requires ASIO_HAS_CO_AWAIT (P2-R2-M05)"
#endif
#if defined(ASIO_HAS_CO_AWAIT)
    ::asio::co_spawn(
        ex,
        [&]() -> ::asio::awaitable<void> {
            auto r1 = co_await sluice::asio::async_acquire(
                gate, nullptr, 0u, SLC_LANE_FAST, 64, ::asio::use_awaitable);
            (void)r1;
            auto d = sluice::asio::async_acquire(
                gate, nullptr, 0u, SLC_LANE_FAST, 64, ::asio::deferred);
            auto r2 = co_await std::move(d);
            (void)r2;
            auto r3 = co_await sluice::asio::async_with_permit(
                lane, nullptr, 0u, SLC_LANE_FAST,
                [](uint32_t, void*) noexcept {}, ::asio::use_awaitable);
            (void)r3;
        },
        ::asio::detached);
#endif
    //INJECT_NEG_HERE
}
"""

TU_1_3_CB_BODY = r"""
#include <sluice/asio.hpp>
#include <asio/bind_allocator.hpp>
#include <asio/bind_cancellation_slot.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/deferred.hpp>
#include <asio/io_context.hpp>
#include <asio/strand.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/co_spawn.hpp>
#  if !defined(SLUICE_INTERNAL_ASIO_MOCK)
#    include <asio/detached.hpp>
#  endif
#  include <asio/use_awaitable.hpp>
#endif
#include <memory>

void probe_1_3_cb(sluice::cxx::Engine& eng, sluice::cxx::ByteGate& gate, sluice::cxx::ResourceLane& lane) {
    ::asio::io_context ioc;
    auto ex = sluice::asio::make_executor(eng);
    ::asio::any_io_executor nested(::asio::make_strand(::asio::any_io_executor(ex)));
    ::asio::cancellation_signal sig;
    sluice::asio::AcquireExOptions aopts{};
    aopts.queue_deadline_ms = 50u;
    sluice::asio::async_acquire_ex(
        gate, sluice::cxx::LaneClass::fast, 64, aopts,
        ::asio::bind_executor(
            nested,
            ::asio::bind_cancellation_slot(
                sig.slot(),
                [](std::error_code, sluice::cxx::Lease) {})));

    sluice::asio::LaneExOptions lopts{};
    lopts.priority_key = 10u;
    sluice::asio::async_with_permit_ex(
        lane, sluice::cxx::LaneClass::fast, lopts,
        [](uint32_t, void*) noexcept -> sluice::cxx::Status { return sluice::cxx::Status::ok(); },
        ::asio::bind_executor(
            ioc.get_executor(),
            [](std::error_code, slc_err_t) {}));

#if defined(SLUICE_REQUIRE_CO_AWAIT) && !defined(ASIO_HAS_CO_AWAIT)
#  error "C++20 symbol-creep TU-2 requires ASIO_HAS_CO_AWAIT (P2-R2-M05)"
#endif
#if defined(ASIO_HAS_CO_AWAIT)
    ::asio::co_spawn(
        ioc,
        [&]() -> ::asio::awaitable<void> {
            auto l1 = co_await sluice::asio::async_acquire_ex(
                gate, sluice::cxx::LaneClass::fast, 64, aopts, ::asio::use_awaitable);
            (void)l1;
            auto l2 = co_await sluice::asio::async_acquire_ex(
                gate, sluice::cxx::LaneClass::fast, 64, aopts, ::asio::deferred);
            (void)l2;
        },
        ::asio::detached);
#endif
    //INJECT_NEG_HERE
}
"""

TU_1_3_CQ_BODY = r"""
#include <sluice/asio.hpp>
#include <asio/bind_executor.hpp>
#include <asio/io_context.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/co_spawn.hpp>
#  if !defined(SLUICE_INTERNAL_ASIO_MOCK)
#    include <asio/detached.hpp>
#  endif
#  include <asio/use_awaitable.hpp>
#endif

void probe_1_3_cq(sluice::cxx::ByteGate& gate, sluice::cxx::TokenResourceLane& tlane) {
    (void)tlane;
    ::asio::io_context ioc;
    auto br1 = sluice::asio::make_cq_bridge(ioc);
    if (br1.has_value()) {
        sluice::asio::AcquireExOptions aopts{};
        sluice::asio::async_acquire_ex(
            gate, *br1, sluice::cxx::LaneClass::fast, 64, aopts,
            ::asio::bind_executor(ioc.get_executor(), [](std::error_code, sluice::cxx::Lease) {}));
        br1->async_shutdown([](std::error_code) {});
    }
    sluice::asio::CqBridgeConfig bcfg{};
    bcfg.mode = sluice::asio::CqBridgeMode::batch_wait;
    auto br2 = sluice::asio::make_cq_bridge(ioc, bcfg);
    if (br2.has_value()) {
        sluice::cxx::CqEvent buf[4];
        br2->async_wait_batch(
            sluice::cxx::Span<sluice::cxx::CqEvent>(buf, 4u),
            [](std::error_code, sluice::cxx::CqDrainResult) {});
        (void)br2->finalize_destroy();
    }
    //INJECT_NEG_HERE
}
"""


TU_1_4_BODY = r"""
#include <sluice/asio.hpp>
#include <asio/bind_executor.hpp>
#include <asio/io_context.hpp>

void probe_1_4(sluice::cxx::Engine& eng, sluice::cxx::ByteGate& gate, sluice::cxx::TokenResourceLane& tlane) {
    ::asio::io_context ioc;
    auto iex = sluice::asio::make_intrusive_executor(eng);
    iex.execute([]() noexcept {});
    auto tr = sluice::asio::try_acquire(gate, sluice::cxx::LaneClass::fast, 64);
    (void)tr;
    auto br = sluice::asio::make_cq_bridge(ioc);
    if (br.has_value()) {
        sluice::asio::PermitAcquireOptions po{};
        sluice::asio::async_acquire_permit(
            tlane, *br, sluice::cxx::LaneClass::fast, po,
            ::asio::bind_executor(ioc.get_executor(), [](std::error_code, sluice::cxx::PermitGuard) {}));
        br->async_shutdown([](std::error_code) {});
    }
    //INJECT_NEG_HERE
}
"""


TU_1_7_BODY = r"""
#include <sluice/asio.hpp>
#include <asio/io_context.hpp>

void probe_1_7(sluice::cxx::Engine& eng) {
    ::asio::io_context ioc;
    auto br = sluice::asio::make_cq_bridge(ioc);
    if (br.has_value()) {
        auto st = sluice::asio::cq_stats(*br);
        (void)st;
        br->async_shutdown([](std::error_code) {});
    }
    sluice::cxx::EngineLatency lat{};
    (void)sluice::asio::engine_latency(eng, lat);
    (void)sluice::asio::set_trace_mask(eng, sluice::cxx::TraceMask::all);
    sluice::cxx::TraceMask mask = sluice::cxx::TraceMask::none;
    (void)sluice::asio::get_trace_mask(eng, mask);
    slc_trace_event_t ev[4]{};
    sluice::cxx::TraceDrainResult dr{};
    (void)sluice::asio::drain_trace(eng, sluice::cxx::Span<slc_trace_event_t>(ev, 4u), dr);
    //INJECT_NEG_HERE
}
"""


def compile_obj(cxx, std, opt, src_path: Path, obj_path: Path, sluice_inc: Path, asio_inc: Path, is_mock: bool):
    cmd = [
        cxx,
        f"-std={std}",
        opt,
        "-Wall",
        "-Wextra",
        "-Wpedantic",
        "-Werror",
        "-DASIO_STANDALONE=1",
        f"-I{sluice_inc}",
        f"-I{asio_inc}",
        "-c",
        str(src_path),
        "-o",
        str(obj_path),
    ]
    if std == "c++20":
        cmd.append("-DSLUICE_REQUIRE_CO_AWAIT=1")
    if is_mock:
        cmd.append("-DSLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER=1")
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Compile failed ({' '.join(cmd)}):\n{res.stdout}\n{res.stderr}")


def verify_allowed_versions(syms, buckets, allowed_versions):
    bad = []
    for s in sorted(syms):
        ver = buckets.get(s, "UNKNOWN")
        if ver not in allowed_versions:
            bad.append((s, ver))
    return bad


def verify_1_0_only(syms, buckets):
    return verify_allowed_versions(syms, buckets, {"SLUICE_1.0"})


def verify_1_3_only(syms, buckets):
    return verify_allowed_versions(syms, buckets, {"SLUICE_1.0", "SLUICE_1.3"})


def verify_1_4_allowed(syms, buckets):
    return verify_allowed_versions(syms, buckets, {"SLUICE_1.0", "SLUICE_1.3", "SLUICE_1.4"})


def verify_1_7_allowed(syms, buckets):
    return verify_allowed_versions(syms, buckets, {"SLUICE_1.0", "SLUICE_1.3", "SLUICE_1.6", "SLUICE_1.7"})


def validate_real_asio_include(asio_inc: Path, repo_root: Path, sluice_inc: Path, cxx: str, work_dir: Path):
    mock_inc = (repo_root / "tests" / "asio_mock" / "include").resolve()
    if asio_inc == mock_inc or str(asio_inc).startswith(str(mock_inc) + os.sep):
        raise RuntimeError(
            f"ERROR: --asio-include resolves to internal mock shim ({asio_inc}); "
            "pass --allow-mock-asio explicitly for offline pre-check."
        )
    ver_hpp = asio_inc / "asio" / "version.hpp"
    text = ver_hpp.read_text(encoding="utf-8", errors="replace")
    if "SLUICE_INTERNAL_ASIO_MOCK" in text:
        raise RuntimeError(f"ERROR: {ver_hpp} contains SLUICE_INTERNAL_ASIO_MOCK marker in real mode.")
    probe_cc = work_dir / "real_asio_probe.cc"
    probe_o = work_dir / "real_asio_probe.o"
    probe_cc.write_text(
        "#include <asio/version.hpp>\n"
        "#if defined(SLUICE_INTERNAL_ASIO_MOCK)\n"
        "#  error \"Mock shim rejected in real mode\"\n"
        "#endif\n"
        "#if !defined(ASIO_VERSION) || ASIO_VERSION < 103802\n"
        "#  error \"Standalone Asio >= 1.38.2 (103802) required\"\n"
        "#endif\n"
        "void sluice_real_asio_probe_ok() {}\n",
        encoding="utf-8",
    )
    compile_obj(cxx, "c++17", "-O0", probe_cc, probe_o, sluice_inc, asio_inc, is_mock=False)


def main():
    parser = argparse.ArgumentParser(description="Check SLUICE_1.0 / 1.3 / 1.4 / 1.6 / 1.7 symbol creep for asio.hpp")
    parser.add_argument("--asio-include", default="", help="Path to real Standalone Asio include directory")
    parser.add_argument("--sluice-include", default="", help="Path to Sluice include directory (defaults to repo include/)")
    parser.add_argument("--allow-mock-asio", action="store_true", help="Allow offline tests/asio_mock/include pre-check")
    parser.add_argument("--cxx", default=os.environ.get("CXX", "clang++"), help="C++ compiler")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[2]
    sluice_inc = Path(args.sluice_include).resolve() if args.sluice_include else (repo_root / "include").resolve()
    if not (sluice_inc / "sluice" / "asio.hpp").is_file():
        print(f"ERROR: sluice/asio.hpp not found under {sluice_inc}", file=sys.stderr)
        return 2
    wl_path = repo_root / "cmake" / "exports_whitelist.txt"
    buckets = parse_whitelist(wl_path)

    is_mock = False
    if args.asio_include:
        asio_inc = Path(args.asio_include).resolve()
    elif args.allow_mock_asio:
        asio_inc = (repo_root / "tests" / "asio_mock" / "include").resolve()
        is_mock = True
        print("[OFFLINE MOCK PRE-CHECK — NOT A RELEASE GATE]")
    else:
        print("ERROR: --asio-include <real_asio_dir> is required (or pass --allow-mock-asio for offline pre-check).",
              file=sys.stderr)
        return 2

    if not (asio_inc / "asio" / "version.hpp").is_file():
        print(f"ERROR: asio/version.hpp not found under {asio_inc}", file=sys.stderr)
        return 2

    work_dir = Path(tempfile.mkdtemp(prefix="sluice_asio_sym_"))
    try:
        if not is_mock:
            validate_real_asio_include(asio_inc, repo_root, sluice_inc, args.cxx, work_dir)

        stds = ["c++17", "c++20"]
        opts = ["-O0", "-O2"]

        # 5 positive-control TUs across {c++17, c++20} x {-O0, -O2}
        for std in stds:
            for opt in opts:
                tag = f"{std}_{opt.lstrip('-')}"

                # TU-1: 1.0-only
                src1 = work_dir / f"tu1_{tag}.cc"
                obj1 = work_dir / f"tu1_{tag}.o"
                src1.write_text(TU_1_0_BODY, encoding="utf-8")
                compile_obj(args.cxx, std, opt, src1, obj1, sluice_inc, asio_inc, is_mock)
                s1 = extract_und_slc_symbols(obj1)
                bad1 = verify_1_0_only(s1, buckets)
                req1 = {"slc_engine_post", "slc_gate_acquire_async", "slc_lane_run_async", "slc_op_cancel"}
                if bad1 or not req1.issubset(s1):
                    print(f"[FAIL] TU-1 ({tag}): bad={bad1}, missing={req1 - s1}", file=sys.stderr)
                    return 1

                # TU-2: 1.3 callback-only (strictly {1.0, 1.3}, rejects 1.1/1.2/1.4)
                src2 = work_dir / f"tu2_{tag}.cc"
                obj2 = work_dir / f"tu2_{tag}.o"
                src2.write_text(TU_1_3_CB_BODY, encoding="utf-8")
                compile_obj(args.cxx, std, opt, src2, obj2, sluice_inc, asio_inc, is_mock)
                s2 = extract_und_slc_symbols(obj2)
                bad2 = verify_1_3_only(s2, buckets)
                req2 = {"slc_op_attrs_init", "slc_gate_acquire_async_ex", "slc_lane_run_async_ex"}
                if bad2 or not req2.issubset(s2):
                    print(f"[FAIL] TU-2 ({tag}): bad={bad2}, missing={req2 - s2}", file=sys.stderr)
                    return 1

                # TU-3: 1.3 CQ-only (strictly {1.0, 1.3}, rejects 1.1/1.2/1.4)
                src3 = work_dir / f"tu3_{tag}.cc"
                obj3 = work_dir / f"tu3_{tag}.o"
                src3.write_text(TU_1_3_CQ_BODY, encoding="utf-8")
                compile_obj(args.cxx, std, opt, src3, obj3, sluice_inc, asio_inc, is_mock)
                s3 = extract_und_slc_symbols(obj3)
                bad3 = verify_1_3_only(s3, buckets)
                req3 = {"slc_cq_create", "slc_cq_drain", "slc_gate_acquire_async_ex"}
                if bad3 or not req3.issubset(s3):
                    print(f"[FAIL] TU-3 ({tag}): bad={bad3}, missing={req3 - s3}", file=sys.stderr)
                    return 1

                # TU-4: real 1.4 consumer (P3-F1: try_acquire + intrusive_executor + async_acquire_permit)
                src4 = work_dir / f"tu4_{tag}.cc"
                obj4 = work_dir / f"tu4_{tag}.o"
                src4.write_text(TU_1_4_BODY, encoding="utf-8")
                compile_obj(args.cxx, std, opt, src4, obj4, sluice_inc, asio_inc, is_mock)
                s4 = extract_und_slc_symbols(obj4)
                bad4 = verify_1_4_allowed(s4, buckets)
                req4 = {
                    "slc_gate_try_acquire",
                    "slc_task_node_init",
                    "slc_engine_post_node",
                    "slc_lane_acquire_permit_async",
                    "slc_lane_release_permit",
                }
                wrong_bucket_1_4 = [s for s in req4 if buckets.get(s) != "SLUICE_1.4"]
                if bad4 or not req4.issubset(s4) or wrong_bucket_1_4:
                    print(
                        f"[FAIL] TU-4 ({tag}): bad={bad4}, missing={req4 - s4}, wrong_1_4={wrong_bucket_1_4}",
                        file=sys.stderr,
                    )
                    return 1

                # TU-5: real 1.6/1.7 consumer (cq_stats + engine_latency + set/get_trace_mask + drain_trace)
                src5 = work_dir / f"tu5_{tag}.cc"
                obj5 = work_dir / f"tu5_{tag}.o"
                src5.write_text(TU_1_7_BODY, encoding="utf-8")
                compile_obj(args.cxx, std, opt, src5, obj5, sluice_inc, asio_inc, is_mock)
                s5 = extract_und_slc_symbols(obj5)
                bad5 = verify_1_7_allowed(s5, buckets)
                req5_1_6 = {
                    "slc_engine_set_trace_mask",
                    "slc_engine_get_trace_mask",
                    "slc_engine_drain_trace",
                }
                req5_1_7 = {
                    "slc_cq_get_stats",
                    "slc_engine_get_latency",
                }
                req5 = req5_1_6 | req5_1_7
                wrong_bucket_1_6 = [s for s in req5_1_6 if buckets.get(s) != "SLUICE_1.6"]
                wrong_bucket_1_7 = [s for s in req5_1_7 if buckets.get(s) != "SLUICE_1.7"]
                if bad5 or not req5.issubset(s5) or wrong_bucket_1_6 or wrong_bucket_1_7:
                    print(
                        f"[FAIL] TU-5 ({tag}): bad={bad5}, missing={req5 - s5}, "
                        f"wrong_1_6={wrong_bucket_1_6}, wrong_1_7={wrong_bucket_1_7}",
                        file=sys.stderr,
                    )
                    return 1

                # Explicit guard: TU-1..TU-4 must emit zero SLUICE_1.6/1.7 UND symbols
                for tu_name, tu_syms in (("TU-1", s1), ("TU-2", s2), ("TU-3", s3), ("TU-4", s4)):
                    leaked = sorted((s, buckets.get(s)) for s in tu_syms if buckets.get(s) in ("SLUICE_1.6", "SLUICE_1.7"))
                    if leaked:
                        print(f"[FAIL] {tu_name} ({tag}) leaked SLUICE_1.6/1.7 symbols: {leaked}", file=sys.stderr)
                        return 1

                print(
                    f"[PASS] Positive controls ({tag}): "
                    f"TU-1({len(s1)} 1.0), TU-2({len(s2)} 1.0/1.3), "
                    f"TU-3({len(s3)} 1.0/1.3), TU-4({len(s4)} 1.0/1.3/1.4), "
                    f"TU-5({len(s5)} 1.0/1.3/1.6/1.7)"
                )

        # 10 negative controls (run on c++20 -O0 to guarantee zero DCE masking, checking exact bucket)
        neg_cases = [
            (
                "neg_1_0_with_1_3_cb",
                TU_1_0_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "sluice::asio::AcquireExOptions o{}; sluice::asio::async_acquire_ex(gate, SLC_LANE_FAST, 16, o, [](std::error_code, sluice::LeaseGuard){});"
                ),
                verify_1_0_only,
                {("slc_gate_acquire_async_ex", "SLUICE_1.3"), ("slc_op_attrs_init", "SLUICE_1.3")},
            ),
            (
                "neg_1_0_with_1_3_cq",
                TU_1_0_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "::asio::io_context ioc; auto b = sluice::asio::CqAsioBridge::create(ioc.get_executor()); (void)b;"
                ),
                verify_1_0_only,
                {("slc_cq_create", "SLUICE_1.3")},
            ),
            (
                "neg_1_3_with_1_1_stats",
                TU_1_3_CB_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "slc_gate_stats_t gs{}; (void)slc_gate_get_stats(gate.native_handle(), &gs);"
                ),
                verify_1_3_only,
                {("slc_gate_get_stats", "SLUICE_1.1")},
            ),
            (
                "neg_1_3_with_1_2_shrink",
                TU_1_3_CB_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "(void)slc_gate_shrink_lease(gate.native_handle(), 1u, 0);"
                ),
                verify_1_3_only,
                {("slc_gate_shrink_lease", "SLUICE_1.2")},
            ),
            (
                "neg_1_3_with_1_4_exec",
                TU_1_3_CB_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "sluice::asio::make_intrusive_executor(eng).execute([]() noexcept {});"
                ),
                verify_1_3_only,
                {("slc_task_node_init", "SLUICE_1.4"), ("slc_engine_post_node", "SLUICE_1.4")},
            ),
            (
                "neg_1_3_cq_with_1_4_permit",
                TU_1_3_CQ_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "if (br1.has_value()) { sluice::asio::PermitAcquireOptions po{}; sluice::asio::async_acquire_permit(tlane, *br1, sluice::cxx::LaneClass::fast, po, [](std::error_code, sluice::cxx::PermitGuard){}); }"
                ),
                verify_1_3_only,
                {("slc_lane_acquire_permit_async", "SLUICE_1.4"), ("slc_lane_release_permit", "SLUICE_1.4")},
            ),
            (
                "neg_1_3_with_1_4_try",
                TU_1_3_CB_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "auto tr = sluice::asio::try_acquire(gate, sluice::cxx::LaneClass::fast, 16); (void)tr;"
                ),
                verify_1_3_only,
                {("slc_gate_try_acquire", "SLUICE_1.4")},
            ),
            (
                "neg_1_3_cq_with_1_7_cq_stats",
                TU_1_3_CQ_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "if (br1.has_value()) { auto st = sluice::asio::cq_stats(*br1); (void)st; }"
                ),
                verify_1_3_only,
                {("slc_cq_get_stats", "SLUICE_1.7")},
            ),
            (
                "neg_1_3_with_1_7_engine_latency",
                TU_1_3_CB_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "sluice::cxx::EngineLatency lat{}; (void)sluice::asio::engine_latency(eng, lat);"
                ),
                verify_1_3_only,
                {("slc_engine_get_latency", "SLUICE_1.7")},
            ),
            (
                "neg_1_4_with_1_6_trace",
                TU_1_4_BODY.replace(
                    "//INJECT_NEG_HERE",
                    "(void)sluice::asio::set_trace_mask(eng, sluice::cxx::TraceMask::all); "
                    "sluice::cxx::TraceMask m{}; (void)sluice::asio::get_trace_mask(eng, m); "
                    "slc_trace_event_t ev[2]{}; sluice::cxx::TraceDrainResult dr{}; "
                    "(void)sluice::asio::drain_trace(eng, sluice::cxx::Span<slc_trace_event_t>(ev, 2u), dr);"
                ),
                verify_1_4_allowed,
                {
                    ("slc_engine_set_trace_mask", "SLUICE_1.6"),
                    ("slc_engine_get_trace_mask", "SLUICE_1.6"),
                    ("slc_engine_drain_trace", "SLUICE_1.6"),
                },
            ),
        ]

        expected_neg_names = {
            "neg_1_0_with_1_3_cb",
            "neg_1_0_with_1_3_cq",
            "neg_1_3_cq_with_1_4_permit",
            "neg_1_3_with_1_1_stats",
            "neg_1_3_with_1_2_shrink",
            "neg_1_3_with_1_4_exec",
            "neg_1_3_with_1_4_try",
            "neg_1_3_cq_with_1_7_cq_stats",
            "neg_1_3_with_1_7_engine_latency",
            "neg_1_4_with_1_6_trace",
        }
        actual_neg_names = {name for name, _, _, _ in neg_cases}
        if not neg_cases or actual_neg_names != expected_neg_names:
            print(f"[FAIL] Negative control set mismatch: expected {sorted(expected_neg_names)}, got {sorted(actual_neg_names)}",
                  file=sys.stderr)
            return 1

        for name, code, verifier, expected_caught in neg_cases:
            if not expected_caught:
                print(f"[FAIL] Negative control {name}: expected_caught MUST be non-empty", file=sys.stderr)
                return 1
            src_n = work_dir / f"{name}.cc"
            obj_n = work_dir / f"{name}.o"
            src_n.write_text(code, encoding="utf-8")
            compile_obj(args.cxx, "c++20", "-O0", src_n, obj_n, sluice_inc, asio_inc, is_mock)
            sn = extract_und_slc_symbols(obj_n)
            bad = set(verifier(sn, buckets))
            if not expected_caught.issubset(bad):
                print(f"[FAIL] Negative control {name}: expected {sorted(expected_caught)}, caught {sorted(bad)}",
                      file=sys.stderr)
                return 1
            print(f"[PASS] Negative control {name}: caught {sorted(expected_caught)}")

        print(f"check_asio_1_0_symbols PASSED (5 positive TUs x 4 configs + {len(neg_cases)} negative controls)")
        return 0
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
