#include <sluice/ipc.hpp>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if !defined(_WIN32)
#  include <sys/wait.h>
#  include <unistd.h>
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

void test_win32_basic_named_shm() noexcept {
    constexpr uint64_t kCap = 4096u;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kCap));
    auto reg_a = ShmRegion::open_named("sluice_ipc_win_test", reg_bytes, ShmMode::create_or_open);
    check(reg_a.has_value(), "win32 open_named create_or_open");
    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    auto prod = std::move(*ShmRing::init(*reg_a, cfg));
    auto reg_b = ShmRegion::open_named("sluice_ipc_win_test", reg_bytes, ShmMode::open_existing);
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

#endif

} // namespace

int main() {
#if !defined(_WIN32)
    test_fork_anonymous_memfd();
    test_fork_named_shm();
    std::printf("PASS: test_ipc_multiprocess (POSIX fork + memfd_create + shm_open + EOF)\n");
#else
    test_win32_basic_named_shm();
    std::printf("PASS: test_ipc_multiprocess (Win32 named CreateFileMappingW)\n");
#endif
    return 0;
}
