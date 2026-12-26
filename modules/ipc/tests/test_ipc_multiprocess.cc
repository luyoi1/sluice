#include <sluice/ipc.hpp>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if !defined(_WIN32)
#  include <sys/wait.h>
#  include <unistd.h>
#else
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#  include <algorithm>
#  include <cwchar>
#  include <sluice/sluice_c.h>
#endif

namespace {

using namespace sluice::ipc;
using namespace sluice::cxx;

void check(bool cond, const char* msg) noexcept {
    if (!cond) {
        std::fprintf(stderr, "test_ipc_multiprocess FAILED: %s\n", msg);
        std::fflush(stderr);
        std::abort();
    }
}

#if !defined(_WIN32)

uint64_t mix64(uint64_t x) noexcept {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

void test_fork_anonymous_memfd() noexcept {
    constexpr uint64_t kCap = 8192u;
    constexpr uint32_t kNumFrames = 5000u;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kCap));

    auto req_reg_exp = ShmRegion::create_anonymous(reg_bytes, "sluice_ipc_req");
    auto resp_reg_exp = ShmRegion::create_anonymous(reg_bytes, "sluice_ipc_resp");
    check(req_reg_exp.has_value() && resp_reg_exp.has_value(), "create_anonymous req/resp");
    ShmRegion req_reg = std::move(*req_reg_exp);
    ShmRegion resp_reg = std::move(*resp_reg_exp);

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto req_prod_exp = ShmRing::init(req_reg, cfg);
    auto resp_cons_exp = ShmRing::init(resp_reg, cfg);
    check(req_prod_exp.has_value() && resp_cons_exp.has_value(), "init req/resp rings");
    ShmRing req_prod = std::move(*req_prod_exp);
    ShmRing resp_cons = std::move(*resp_cons_exp);

    const int req_fd = req_reg.native_fd();
    const int resp_fd = resp_reg.native_fd();
    check(req_fd >= 0 && resp_fd >= 0, "valid POSIX memfd/shm fds");

    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = ::fork();
    check(pid >= 0, "fork() succeeded");

    if (pid == 0) {
        // Child process: map inherited fds via ShmRegion::from_fd() and echo transformed frames
        auto c_req_reg_exp = ShmRegion::from_fd(req_fd, reg_bytes, false);
        auto c_resp_reg_exp = ShmRegion::from_fd(resp_fd, reg_bytes, false);
        if (!c_req_reg_exp.has_value() || !c_resp_reg_exp.has_value()) {
            _exit(11);
        }
        auto c_req_exp = ShmRing::attach(*c_req_reg_exp);
        auto c_resp_exp = ShmRing::attach(*c_resp_reg_exp);
        if (!c_req_exp.has_value() || !c_resp_exp.has_value()) {
            _exit(12);
        }
        ShmRing c_req = std::move(*c_req_exp);
        ShmRing c_resp = std::move(*c_resp_exp);

        for (;;) {
            auto fv_exp = c_req.try_peek();
            if (!fv_exp.has_value()) {
                if (fv_exp.error() == Error::engine_closing) {
                    break;
                }
                if (fv_exp.error() != Error::busy) {
                    _exit(13);
                }
                (void)c_req.wait_readable(10000000ULL); // 10ms
                continue;
            }
            ShmRing::FrameView fv = std::move(*fv_exp);
            if (fv.payload.size() < sizeof(uint64_t)) {
                _exit(14);
            }
            uint64_t val = 0u;
            std::memcpy(&val, fv.payload.data(), sizeof(val));
            const uint32_t out_len = static_cast<uint32_t>(fv.payload.size());
            const uint32_t out_flags = fv.user_flags;
            c_req.consume(fv);

            const uint64_t reply_val = mix64(val);
            for (;;) {
                auto r_exp = c_resp.try_reserve(out_len, out_flags);
                if (r_exp.has_value()) {
                    ShmRing::Reservation res = std::move(*r_exp);
                    std::memcpy(res.payload.data(), &reply_val, sizeof(reply_val));
                    if (out_len > sizeof(reply_val)) {
                        std::memset(res.payload.data() + sizeof(reply_val), 0x5A,
                                    out_len - sizeof(reply_val));
                    }
                    c_resp.commit(res);
                    break;
                }
                if (r_exp.error() != Error::busy) {
                    _exit(15);
                }
                (void)c_resp.wait_writable(aligned_frame_total(out_len), 10000000ULL);
            }
        }
        c_resp.close_producer();
        _exit(0);
    }

    // Parent process: stream kNumFrames variable-length frames & verify every echoed response
    uint32_t sent = 0u;
    uint32_t recvd = 0u;
    bool eof_seen = false;

    while (!eof_seen) {
        // Pump sends while space available
        while (sent < kNumFrames) {
            const uint32_t len = static_cast<uint32_t>(sizeof(uint64_t) + ((sent * 53u) % 512u));
            const uint32_t flags = (sent & 0x3Fu) << 1u;
            auto r_exp = req_prod.try_reserve(len, flags);
            if (!r_exp.has_value()) {
                check(r_exp.error() == Error::busy, "parent try_reserve error");
                break;
            }
            ShmRing::Reservation res = std::move(*r_exp);
            const uint64_t val = 0x100000ULL + sent;
            std::memcpy(res.payload.data(), &val, sizeof(val));
            if (len > sizeof(val)) {
                std::memset(res.payload.data() + sizeof(val), 0xA5, len - sizeof(val));
            }
            req_prod.commit(res);
            ++sent;
            if (sent == kNumFrames) {
                req_prod.close_producer();
            }
        }

        // Drain available responses
        bool drained_any = false;
        for (;;) {
            auto fv_exp = resp_cons.try_peek();
            if (!fv_exp.has_value()) {
                if (fv_exp.error() == Error::engine_closing) {
                    eof_seen = true;
                    break;
                }
                check(fv_exp.error() == Error::busy, "parent try_peek error");
                break;
            }
            ShmRing::FrameView fv = std::move(*fv_exp);
            uint64_t reply = 0u;
            std::memcpy(&reply, fv.payload.data(), sizeof(reply));
            const uint64_t expect = mix64(0x100000ULL + recvd);
            check(reply == expect, "parent reply payload mismatch");
            check(fv.user_flags == ((recvd & 0x3Fu) << 1u), "parent reply flags mismatch");
            resp_cons.consume(fv);
            ++recvd;
            drained_any = true;
        }

        if (!eof_seen && !drained_any) {
            (void)resp_cons.wait_readable(5000000ULL);
        }
    }

    int status = 0;
    check(::waitpid(pid, &status, 0) == pid, "waitpid child");
    check(WIFEXITED(status) && WEXITSTATUS(status) == 0, "child exited cleanly with 0");
    check(sent == kNumFrames && recvd == kNumFrames, "all 5000 frames echoed across fork()");
}

void test_fork_named_shm() noexcept {
    char shm_name[64]{};
    std::snprintf(shm_name, sizeof(shm_name), "/sluice_ipc_test_%ld", static_cast<long>(::getpid()));
    (void)ShmRegion::unlink_named(shm_name);

    constexpr uint64_t kCap = 4096u;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kCap));

    auto parent_reg_exp = ShmRegion::open_named(shm_name, reg_bytes, ShmMode::create_exclusive);
    check(parent_reg_exp.has_value(), "open_named create_exclusive");
    // Second create_exclusive must fail with Error::busy
    check(ShmRegion::open_named(shm_name, reg_bytes, ShmMode::create_exclusive).error() ==
              Error::busy,
          "duplicate create_exclusive -> busy");

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto ring_exp = ShmRing::init(*parent_reg_exp, cfg);
    check(ring_exp.has_value(), "init named shm ring");
    ShmRing ring = std::move(*ring_exp);

    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = ::fork();
    check(pid >= 0, "fork() for named shm");
    if (pid == 0) {
        auto child_reg_exp = ShmRegion::open_named(shm_name, reg_bytes, ShmMode::open_existing);
        if (!child_reg_exp.has_value()) {
            _exit(21);
        }
        auto c_ring_exp = ShmRing::attach(*child_reg_exp);
        if (!c_ring_exp.has_value()) {
            _exit(22);
        }
        ShmRing c_ring = std::move(*c_ring_exp);
        for (uint32_t i = 0u; i < 64u; ++i) {
            auto r = c_ring.try_reserve(sizeof(uint32_t));
            if (!r.has_value()) {
                _exit(23);
            }
            std::memcpy(r->payload.data(), &i, sizeof(i));
            c_ring.commit(*r);
        }
        c_ring.close_producer();
        _exit(0);
    }

    uint32_t count = 0u;
    for (;;) {
        auto fv = ring.try_peek();
        if (!fv.has_value()) {
            if (fv.error() == Error::engine_closing) {
                break;
            }
            check(fv.error() == Error::busy, "named shm peek error");
            (void)ring.wait_readable(5000000ULL);
            continue;
        }
        uint32_t v = 0u;
        std::memcpy(&v, fv->payload.data(), sizeof(v));
        check(v == count, "named shm value order");
        ring.consume(*fv);
        ++count;
    }

    int status = 0;
    check(::waitpid(pid, &status, 0) == pid, "waitpid named shm child");
    check(WIFEXITED(status) && WEXITSTATUS(status) == 0, "named shm child exited 0");
    check(count == 64u, "named shm received 64 frames");
    check(ShmRegion::unlink_named(shm_name).has_value(), "unlink_named cleanup");

    // Path traversal / invalid name defense
    check(ShmRegion::open_named("../bad", 4096u, ShmMode::create_or_open).error() ==
              Error::invalid_arg,
          "reject relative path name");
    check(ShmRegion::open_named("/a/b", 4096u, ShmMode::create_or_open).error() ==
              Error::invalid_arg,
          "reject nested slash name");
}

#else

uint64_t mix64_win(uint64_t x) noexcept {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

int run_win32_echo_child(const char* prefix) noexcept {
    constexpr uint64_t kCap = 4096u;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kCap));

    char req_name[128]{};
    char resp_name[128]{};
    std::snprintf(req_name, sizeof(req_name), "%s_req", prefix);
    std::snprintf(resp_name, sizeof(resp_name), "%s_resp", prefix);

    auto req_reg_exp = ShmRegion::open_named(req_name, reg_bytes, ShmMode::open_existing);
    auto resp_reg_exp = ShmRegion::open_named(resp_name, reg_bytes, ShmMode::open_existing);
    if (!req_reg_exp.has_value() || !resp_reg_exp.has_value()) {
        return 11;
    }

    auto req_cons_exp = ShmRing::attach(*req_reg_exp);
    auto resp_prod_exp = ShmRing::attach(*resp_reg_exp);
    if (!req_cons_exp.has_value() || !resp_prod_exp.has_value()) {
        return 12;
    }

    NativeWakeEvent req_prod_ev, req_cons_ev;
    NativeWakeEvent resp_prod_ev, resp_cons_ev;
    if (!NativeWakeEvent::open_ring_pair_win32(req_name, req_prod_ev, req_cons_ev).has_value() ||
        !NativeWakeEvent::open_ring_pair_win32(resp_name, resp_prod_ev, resp_cons_ev).has_value()) {
        return 13;
    }
    if (!req_cons_exp->set_native_wake_events(&req_prod_ev, &req_cons_ev).has_value() ||
        !resp_prod_exp->set_native_wake_events(&resp_prod_ev, &resp_cons_ev).has_value()) {
        return 14;
    }

    for (;;) {
        auto fv_exp = req_cons_exp->try_peek();
        if (!fv_exp.has_value()) {
            if (fv_exp.error() == Error::engine_closing) {
                break;
            }
            if (fv_exp.error() != Error::busy) {
                return 15;
            }
            (void)req_cons_exp->wait_readable(2000000000ULL);
            continue;
        }
        ShmRing::FrameView fv = std::move(*fv_exp);
        if (fv.payload.size() < sizeof(uint64_t)) {
            return 16;
        }
        uint64_t val = 0u;
        std::memcpy(&val, fv.payload.data(), sizeof(val));
        const uint32_t out_len = static_cast<uint32_t>(fv.payload.size());
        const uint32_t out_flags = fv.user_flags;
        req_cons_exp->consume(fv);

        const uint64_t reply_val = mix64_win(val);
        for (;;) {
            auto r_exp = resp_prod_exp->try_reserve(out_len, out_flags);
            if (r_exp.has_value()) {
                ShmRing::Reservation res = std::move(*r_exp);
                std::memcpy(res.payload.data(), &reply_val, sizeof(reply_val));
                resp_prod_exp->commit(res);
                break;
            }
            if (r_exp.error() != Error::busy) {
                return 17;
            }
            (void)resp_prod_exp->wait_writable(aligned_frame_total(out_len), 2000000000ULL);
        }
    }
    resp_prod_exp->close_producer();
    return 0;
}

void test_win32_basic_named_shm() noexcept {
    constexpr uint64_t kCap = 4096u;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kCap));
    char name[96]{};
    std::snprintf(name, sizeof(name), "sluice_ipc_win_test_%lu",
                  static_cast<unsigned long>(::GetCurrentProcessId()));
    auto reg_a = ShmRegion::open_named(name, reg_bytes, ShmMode::create_or_open);
    check(reg_a.has_value(), "win32 open_named create_or_open");
    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    auto prod = std::move(*ShmRing::init(*reg_a, cfg));
    auto reg_b = ShmRegion::open_named(name, reg_bytes, ShmMode::open_existing);
    check(reg_b.has_value(), "win32 open_named open_existing");
    auto cons = std::move(*ShmRing::attach(*reg_b));

    auto r = prod.try_reserve(8u);
    check(r.has_value(), "win32 reserve");
    uint64_t v = 0x123456789ABCDEF0ULL;
    std::memcpy(r->payload.data(), &v, sizeof(v));
    prod.commit(*r);
    auto fv = cons.try_peek();
    check(fv.has_value(), "win32 peek");
    uint64_t out = 0u;
    std::memcpy(&out, fv->payload.data(), sizeof(out));
    check(out == v, "win32 payload match");
    cons.consume(*fv);
}

void test_win32_multiprocess_named_wake() noexcept {
    constexpr uint64_t kCap = 4096u;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kCap));
    const unsigned long pid = static_cast<unsigned long>(::GetCurrentProcessId());

    char prefix[96]{};
    char req_name[128]{};
    char resp_name[128]{};
    std::snprintf(prefix, sizeof(prefix), "slc_ipc_mp_%lu", pid);
    std::snprintf(req_name, sizeof(req_name), "%s_req", prefix);
    std::snprintf(resp_name, sizeof(resp_name), "%s_resp", prefix);

    auto req_reg_exp = ShmRegion::open_named(req_name, reg_bytes, ShmMode::create_exclusive);
    auto resp_reg_exp = ShmRegion::open_named(resp_name, reg_bytes, ShmMode::create_exclusive);
    check(req_reg_exp.has_value() && resp_reg_exp.has_value(),
          "win32 open_named create_exclusive req/resp");

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto req_prod_exp = ShmRing::init(*req_reg_exp, cfg);
    auto resp_cons_exp = ShmRing::init(*resp_reg_exp, cfg);
    check(req_prod_exp.has_value() && resp_cons_exp.has_value(), "win32 init req/resp rings");
    ShmRing req_prod = std::move(*req_prod_exp);
    ShmRing resp_cons = std::move(*resp_cons_exp);

    NativeWakeEvent req_prod_ev, req_cons_ev;
    NativeWakeEvent resp_prod_ev, resp_cons_ev;
    check(NativeWakeEvent::open_ring_pair_win32(req_name, req_prod_ev, req_cons_ev).has_value(),
          "win32 open_ring_pair_win32 req");
    check(NativeWakeEvent::open_ring_pair_win32(resp_name, resp_prod_ev, resp_cons_ev).has_value(),
          "win32 open_ring_pair_win32 resp");
    check(req_prod.set_native_wake_events(&req_prod_ev, &req_cons_ev).has_value(),
          "win32 attach req wake events");
    check(resp_cons.set_native_wake_events(&resp_prod_ev, &resp_cons_ev).has_value(),
          "win32 attach resp wake events");

    wchar_t exe_path[MAX_PATH]{};
    const DWORD path_len = ::GetModuleFileNameW(nullptr, exe_path, MAX_PATH);
    check(path_len > 0u && path_len < MAX_PATH, "GetModuleFileNameW");

    wchar_t wprefix[96]{};
    for (std::size_t i = 0u; prefix[i] != '\0' && i + 1u < 96u; ++i) {
        wprefix[i] = static_cast<wchar_t>(static_cast<unsigned char>(prefix[i]));
    }
    wchar_t cmdline[MAX_PATH + 160]{};
    std::swprintf(cmdline, sizeof(cmdline) / sizeof(cmdline[0]),
                  L"\"%ls\" --win32-echo-child %ls", exe_path, wprefix);

    STARTUPINFOW si{};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi{};
    const BOOL created = ::CreateProcessW(
        exe_path, cmdline, nullptr, nullptr, FALSE, 0u, nullptr, nullptr, &si, &pi);
    check(created != FALSE, "CreateProcessW echo child");

    // Ping-pong round trips across two real Win32 processes using Local\<name>.{prod,cons}
    constexpr uint32_t kWarmup = 8u;
    constexpr uint32_t kMeasured = 64u;
    uint64_t half_rtt_ns[kMeasured]{};

    for (uint32_t i = 0u; i < kWarmup + kMeasured; ++i) {
        const uint64_t payload_val = 0x200000ULL + i;
        const uint64_t t0 = slc_monotonic_now_ns();
        const uint32_t expected_flags = (i & 0x3Fu) << 1u;
        auto r_exp = req_prod.try_reserve(sizeof(payload_val), expected_flags);
        check(r_exp.has_value(), "win32 mp try_reserve");
        std::memcpy(r_exp->payload.data(), &payload_val, sizeof(payload_val));
        req_prod.commit(*r_exp);

        for (;;) {
            auto fv_exp = resp_cons.try_peek();
            if (fv_exp.has_value()) {
                uint64_t reply = 0u;
                std::memcpy(&reply, fv_exp->payload.data(), sizeof(reply));
                check(reply == mix64_win(payload_val), "win32 mp echo mismatch");
                check(fv_exp->user_flags == expected_flags, "win32 mp flags mismatch");
                resp_cons.consume(*fv_exp);
                break;
            }
            check(fv_exp.error() == Error::busy, "win32 mp peek error");
            check(resp_cons.wait_readable(5000000000ULL).has_value(), "win32 mp wait_readable");
        }
        const uint64_t t1 = slc_monotonic_now_ns();
        if (i >= kWarmup) {
            half_rtt_ns[i - kWarmup] = (t1 >= t0) ? ((t1 - t0) / 2u) : 0u;
        }
    }

    req_prod.close_producer();
    // Wait for child EOF on resp_cons
    for (;;) {
        auto fv_exp = resp_cons.try_peek();
        if (!fv_exp.has_value()) {
            if (fv_exp.error() == Error::engine_closing) {
                break;
            }
            check(fv_exp.error() == Error::busy, "win32 mp eof peek");
            check(resp_cons.wait_readable(5000000000ULL).has_value(), "win32 mp eof wait");
        }
    }

    const DWORD wrc = ::WaitForSingleObject(pi.hProcess, 10000u);
    check(wrc == WAIT_OBJECT_0, "win32 child exited within 10s");
    DWORD exit_code = 1u;
    check(::GetExitCodeProcess(pi.hProcess, &exit_code) != FALSE && exit_code == 0u,
          "win32 child exit code == 0");
    ::CloseHandle(pi.hThread);
    ::CloseHandle(pi.hProcess);

    std::sort(half_rtt_ns, half_rtt_ns + kMeasured);
    const uint64_t p50_us = half_rtt_ns[kMeasured / 2u] / 1000u;
    std::printf("  [INFO] Win32 cross-process CreateEventW half-RTT p50 = %llu us\n",
                static_cast<unsigned long long>(p50_us));
    // Polling with Sleep(1) on default 15.6ms timer resolution would be >10000 us.
    check(p50_us < 2000u, "win32 cross-process wake latency must be far below Sleep(1) polling");
}

#endif

} // namespace

int main(int argc, char** argv) {
#if !defined(_WIN32)
    (void)argc;
    (void)argv;
    test_fork_anonymous_memfd();
    test_fork_named_shm();
    std::printf("PASS: test_ipc_multiprocess (POSIX fork + memfd_create + shm_open + EOF)\n");
#else
    if (argc >= 3 && std::strcmp(argv[1], "--win32-echo-child") == 0) {
        return run_win32_echo_child(argv[2]);
    }
    test_win32_basic_named_shm();
    test_win32_multiprocess_named_wake();
    std::printf("PASS: test_ipc_multiprocess (Win32 named CreateFileMappingW + CreateEventW multiprocess wake)\n");
#endif
    return 0;
}
