#include <sluice/ipc.hpp>
#include <sluice/sluice_c.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <sched.h>
#include <sys/wait.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

using namespace sluice::ipc;

void pin_current_to_cpu(int cpu_idx) noexcept {
    const long nprocs = ::sysconf(_SC_NPROCESSORS_ONLN);
    if (nprocs < 2 || cpu_idx < 0 || cpu_idx >= nprocs) {
        return;
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu_idx, &set);
    (void)::sched_setaffinity(0, sizeof(set), &set);
}

constexpr uint32_t kDefaultTensorBytes = 16u * 1024u * 1024u; // 16 MiB
constexpr uint32_t kSlabSlots = 4u;

struct BenchArgs {
    bool smoke = false;
    bool json = false;
    bool check_gates = false;
    uint32_t tensor_bytes = kDefaultTensorBytes;
    uint32_t zc_warmup = 128u;
    uint32_t zc_iters = 2000u;
    uint32_t memcpy_warmup = 2u;
    uint32_t memcpy_iters = 20u;
};

BenchArgs parse_args(int argc, char** argv) noexcept {
    BenchArgs args{};
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            args.smoke = true;
            args.zc_warmup = 8u;
            args.zc_iters = 32u;
            args.memcpy_warmup = 1u;
            args.memcpy_iters = 4u;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            args.json = true;
        } else if (std::strcmp(argv[i], "--check-gates") == 0) {
            args.check_gates = true;
        } else if (std::strcmp(argv[i], "--iters") == 0 && (i + 1) < argc) {
            const int v = std::atoi(argv[++i]);
            if (v > 0) {
                args.zc_iters = static_cast<uint32_t>(v);
            }
        } else if (std::strcmp(argv[i], "--memcpy-iters") == 0 && (i + 1) < argc) {
            const int v = std::atoi(argv[++i]);
            if (v > 0) {
                args.memcpy_iters = static_cast<uint32_t>(v);
            }
        }
    }
    return args;
}

bool write_all_fd(int fd, const uint8_t* buf, std::size_t n) noexcept {
    std::size_t off = 0u;
    while (off < n) {
        const ssize_t w = ::write(fd, buf + off, n - off);
        if (w > 0) {
            off += static_cast<std::size_t>(w);
            continue;
        }
        if (w < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

bool read_all_fd(int fd, uint8_t* buf, std::size_t n) noexcept {
    std::size_t off = 0u;
    while (off < n) {
        const ssize_t r = ::read(fd, buf + off, n - off);
        if (r > 0) {
            off += static_cast<std::size_t>(r);
            continue;
        }
        if (r < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

double pct_ns_to_us(const std::vector<uint64_t>& sorted_ns, double p) noexcept {
    if (sorted_ns.empty()) {
        return 0.0;
    }
    const std::size_t idx = std::min(
        sorted_ns.size() - 1u,
        static_cast<std::size_t>(p * static_cast<double>(sorted_ns.size() - 1u)));
    return static_cast<double>(sorted_ns[idx]) / 1000.0;
}

struct SlabBenchResult {
    bool ok = false;
    uint32_t tensor_bytes = 0u;
    uint32_t iters = 0u;
    double one_way_p50_us = 0.0;
    double one_way_p99_us = 0.0;
    double one_way_p999_us = 0.0;
    double one_way_mean_us = 0.0;
    double rtt_p50_us = 0.0;
    double rtt_p99_us = 0.0;
    double effective_gib_s = 0.0;
};

struct SlabWireMsg {
    ShmBufDesc desc{};
    uint64_t send_ns = 0u;
};

struct AckMsg {
    uint64_t one_way_ns = 0u;
    uint64_t seq = 0u;
};

SlabBenchResult bench_slab_zero_copy(const BenchArgs& args) noexcept {
    SlabBenchResult res{};
    res.tensor_bytes = args.tensor_bytes;
    res.iters = args.zc_iters;

    const uint64_t slab_req = ShmSlabPool::required_bytes(args.tensor_bytes, kSlabSlots);
    if (slab_req == 0u) {
        return res;
    }
    auto slab_reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(slab_req), "slc_b16m");
    if (!slab_reg_exp.has_value()) {
        return res;
    }
    auto slab_reg = std::move(*slab_reg_exp);

    // Pre-fault all shared slab pages in parent before fork so measurement reflects steady-state IPC.
    std::memset(slab_reg.data(), 0, slab_reg.size());

    ShmSlabConfig scfg{};
    scfg.pool_id = 140u;
    scfg.slot_bytes = args.tensor_bytes;
    scfg.slot_count = kSlabSlots;
    auto prod_pool_exp = ShmSlabPool::init(slab_reg, scfg);
    if (!prod_pool_exp.has_value()) {
        return res;
    }
    auto prod_pool = std::move(*prod_pool_exp);

    constexpr uint64_t kRingCap = 65536u;
    const std::size_t ring_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kRingCap));
    auto reg_ab_exp = ShmRegion::create_anonymous(ring_bytes, "slc_b16m_ab");
    auto reg_ba_exp = ShmRegion::create_anonymous(ring_bytes, "slc_b16m_ba");
    if (!reg_ab_exp.has_value() || !reg_ba_exp.has_value()) {
        return res;
    }
    auto reg_ab = std::move(*reg_ab_exp);
    auto reg_ba = std::move(*reg_ba_exp);

    IpcConfig rcfg{};
    rcfg.data_capacity = kRingCap;
    rcfg.enable_shared_futex = false;
    auto ab_prod_exp = ShmRing::init(reg_ab, rcfg);
    auto ba_prod_exp = ShmRing::init(reg_ba, rcfg);
    if (!ab_prod_exp.has_value() || !ba_prod_exp.has_value()) {
        return res;
    }
    auto ab_prod = std::move(*ab_prod_exp);
    auto ba_cons_exp = ShmRing::attach(reg_ba);
    if (!ba_cons_exp.has_value()) {
        return res;
    }
    auto ba_cons = std::move(*ba_cons_exp);

    int sync_pipe[2]{-1, -1};
    if (::pipe(sync_pipe) != 0) {
        return res;
    }

    const uint32_t total = args.zc_warmup + args.zc_iters;
    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = ::fork();
    if (pid < 0) {
        ::close(sync_pipe[0]);
        ::close(sync_pipe[1]);
        return res;
    }

    if (pid == 0) {
        pin_current_to_cpu(1);
        ::close(sync_pipe[0]);
        auto cons_pool_exp = ShmSlabPool::attach(slab_reg);
        auto ab_cons_exp = ShmRing::attach(reg_ab);
        auto ba_p_exp = ShmRing::attach(reg_ba);
        if (!cons_pool_exp.has_value() || !ab_cons_exp.has_value() || !ba_p_exp.has_value()) {
            ::close(sync_pipe[1]);
            ::_exit(2);
        }
        auto cons_pool = std::move(*cons_pool_exp);
        auto ab_cons = std::move(*ab_cons_exp);
        auto ba_prod = std::move(*ba_p_exp);

        uint8_t ready = 1u;
        (void)write_all_fd(sync_pipe[1], &ready, 1u);
        ::close(sync_pipe[1]);

        for (uint32_t i = 0u; i < total; ++i) {
            SlabWireMsg msg{};
            for (;;) {
                auto fv = ab_cons.try_peek();
                if (fv.has_value()) {
                    if (fv->payload_len != sizeof(msg)) {
                        ::_exit(3);
                    }
                    std::memcpy(&msg, fv->payload.data(), sizeof(msg));
                    ab_cons.consume(*fv);
                    break;
                }
            }
            auto slice_exp = cons_pool.resolve(msg.desc);
            if (!slice_exp.has_value() || slice_exp->size() != args.tensor_bytes) {
                ::_exit(4);
            }
            // Touch first and last byte to prove live zero-copy visibility of the 16 MiB tensor.
            const uint8_t head_b = static_cast<uint8_t>((*slice_exp)[0]);
            const uint8_t tail_b = static_cast<uint8_t>((*slice_exp)[args.tensor_bytes - 1u]);
            const uint8_t expected_b = static_cast<uint8_t>(i & 0xFFu);
            if (head_b != expected_b || tail_b != static_cast<uint8_t>(expected_b ^ 0x5Au)) {
                ::_exit(5);
            }
            const uint64_t t1 = slc_monotonic_now_ns();

            bool freed = false;
            if (!cons_pool.release(msg.desc, freed).has_value() || !freed) {
                ::_exit(6);
            }

            AckMsg ack{};
            ack.one_way_ns = (t1 >= msg.send_ns) ? (t1 - msg.send_ns) : 0u;
            ack.seq = static_cast<uint64_t>(i);
            for (;;) {
                auto r = ba_prod.try_reserve(sizeof(ack), 0u);
                if (r.has_value()) {
                    std::memcpy(r->payload.data(), &ack, sizeof(ack));
                    ba_prod.commit(*r);
                    break;
                }
            }
        }
        ::_exit(0);
    }

    pin_current_to_cpu(0);
    ::close(sync_pipe[1]);
    uint8_t ready = 0u;
    const bool synced = read_all_fd(sync_pipe[0], &ready, 1u);
    ::close(sync_pipe[0]);
    if (!synced) {
        int st = 0;
        (void)::waitpid(pid, &st, 0);
        return res;
    }

    std::vector<uint64_t> one_way_ns(args.zc_iters, 0u);
    std::vector<uint64_t> rtt_ns(args.zc_iters, 0u);

    uint64_t wall_t0 = 0u;
    for (uint32_t i = 0u; i < total; ++i) {
        if (i == args.zc_warmup) {
            wall_t0 = slc_monotonic_now_ns();
        }
        const uint64_t t0 = slc_monotonic_now_ns();
        sluice::cxx::Span<std::byte> slice{};
        auto desc_exp = prod_pool.try_alloc(
            PeerRole::producer, args.tensor_bytes, kBufDescFlagDlpackTensor, slice);
        if (!desc_exp.has_value()) {
            int st = 0;
            (void)::waitpid(pid, &st, 0);
            return res;
        }
        const uint8_t tag = static_cast<uint8_t>(i & 0xFFu);
        slice[0] = static_cast<std::byte>(tag);
        slice[args.tensor_bytes - 1u] = static_cast<std::byte>(tag ^ 0x5Au);

        SlabWireMsg msg{};
        msg.desc = *desc_exp;
        msg.send_ns = t0;
        for (;;) {
            auto r = ab_prod.try_reserve(sizeof(msg), 0u);
            if (r.has_value()) {
                std::memcpy(r->payload.data(), &msg, sizeof(msg));
                ab_prod.commit(*r);
                break;
            }
        }

        AckMsg ack{};
        for (;;) {
            auto fv = ba_cons.try_peek();
            if (fv.has_value()) {
                if (fv->payload_len != sizeof(ack)) {
                    int st = 0;
                    (void)::waitpid(pid, &st, 0);
                    return res;
                }
                std::memcpy(&ack, fv->payload.data(), sizeof(ack));
                ba_cons.consume(*fv);
                break;
            }
        }
        const uint64_t t_end = slc_monotonic_now_ns();
        if (i >= args.zc_warmup) {
            const std::size_t idx = static_cast<std::size_t>(i - args.zc_warmup);
            one_way_ns[idx] = ack.one_way_ns;
            rtt_ns[idx] = (t_end >= t0) ? (t_end - t0) : 0u;
        }
    }
    const uint64_t wall_t1 = slc_monotonic_now_ns();

    int status = 0;
    const bool child_ok = (::waitpid(pid, &status, 0) == pid) &&
                          WIFEXITED(status) && (WEXITSTATUS(status) == 0);
    auto st_exp = prod_pool.stats();
    if (!child_ok || !st_exp.has_value() || st_exp->active_slots != 0u) {
        return res;
    }

    std::sort(one_way_ns.begin(), one_way_ns.end());
    std::sort(rtt_ns.begin(), rtt_ns.end());
    res.one_way_p50_us = pct_ns_to_us(one_way_ns, 0.50);
    res.one_way_p99_us = pct_ns_to_us(one_way_ns, 0.99);
    res.one_way_p999_us = pct_ns_to_us(one_way_ns, 0.999);
    res.one_way_mean_us = (std::accumulate(one_way_ns.begin(), one_way_ns.end(), 0.0) /
                           static_cast<double>(one_way_ns.size())) / 1000.0;
    res.rtt_p50_us = pct_ns_to_us(rtt_ns, 0.50);
    res.rtt_p99_us = pct_ns_to_us(rtt_ns, 0.99);

    const double secs = std::max(1e-9, static_cast<double>(wall_t1 - wall_t0) / 1e9);
    const double total_bytes = static_cast<double>(args.zc_iters) * static_cast<double>(args.tensor_bytes);
    res.effective_gib_s = total_bytes / secs / (1024.0 * 1024.0 * 1024.0);
    res.ok = true;
    return res;
}

SlabBenchResult bench_memcpy_baseline(const BenchArgs& args) noexcept {
    SlabBenchResult res{};
    res.tensor_bytes = args.tensor_bytes;
    res.iters = args.memcpy_iters;

    auto shm_stage_exp = ShmRegion::create_anonymous(args.tensor_bytes, "slc_b16m_cpy");
    if (!shm_stage_exp.has_value()) {
        return res;
    }
    auto shm_stage = std::move(*shm_stage_exp);
    std::memset(shm_stage.data(), 0, shm_stage.size());

    constexpr uint64_t kRingCap = 65536u;
    const std::size_t ring_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kRingCap));
    auto reg_ab_exp = ShmRegion::create_anonymous(ring_bytes, "slc_cpy_ab");
    auto reg_ba_exp = ShmRegion::create_anonymous(ring_bytes, "slc_cpy_ba");
    if (!reg_ab_exp.has_value() || !reg_ba_exp.has_value()) {
        return res;
    }
    auto reg_ab = std::move(*reg_ab_exp);
    auto reg_ba = std::move(*reg_ba_exp);

    IpcConfig rcfg{};
    rcfg.data_capacity = kRingCap;
    rcfg.enable_shared_futex = false;
    auto ab_prod_exp = ShmRing::init(reg_ab, rcfg);
    auto ba_prod_exp = ShmRing::init(reg_ba, rcfg);
    if (!ab_prod_exp.has_value() || !ba_prod_exp.has_value()) {
        return res;
    }
    auto ab_prod = std::move(*ab_prod_exp);
    auto ba_cons_exp = ShmRing::attach(reg_ba);
    if (!ba_cons_exp.has_value()) {
        return res;
    }
    auto ba_cons = std::move(*ba_cons_exp);

    int sync_pipe[2]{-1, -1};
    if (::pipe(sync_pipe) != 0) {
        return res;
    }

    const uint32_t total = args.memcpy_warmup + args.memcpy_iters;
    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = ::fork();
    if (pid < 0) {
        ::close(sync_pipe[0]);
        ::close(sync_pipe[1]);
        return res;
    }

    if (pid == 0) {
        pin_current_to_cpu(1);
        ::close(sync_pipe[0]);
        auto ab_cons_exp = ShmRing::attach(reg_ab);
        auto ba_p_exp = ShmRing::attach(reg_ba);
        if (!ab_cons_exp.has_value() || !ba_p_exp.has_value()) {
            ::close(sync_pipe[1]);
            ::_exit(2);
        }
        auto ab_cons = std::move(*ab_cons_exp);
        auto ba_prod = std::move(*ba_p_exp);

        std::vector<std::byte> local_dst(args.tensor_bytes, std::byte{0});
        uint8_t ready = 1u;
        (void)write_all_fd(sync_pipe[1], &ready, 1u);
        ::close(sync_pipe[1]);

        for (uint32_t i = 0u; i < total; ++i) {
            uint64_t send_ns = 0u;
            for (;;) {
                auto fv = ab_cons.try_peek();
                if (fv.has_value()) {
                    if (fv->payload_len != sizeof(send_ns)) {
                        ::_exit(3);
                    }
                    std::memcpy(&send_ns, fv->payload.data(), sizeof(send_ns));
                    ab_cons.consume(*fv);
                    break;
                }
            }
            std::memcpy(local_dst.data(), shm_stage.data(), args.tensor_bytes);
            const uint8_t expected_b = static_cast<uint8_t>(i & 0xFFu);
            if (static_cast<uint8_t>(local_dst[0]) != expected_b ||
                static_cast<uint8_t>(local_dst[args.tensor_bytes - 1u]) != static_cast<uint8_t>(expected_b ^ 0x5Au)) {
                ::_exit(5);
            }
            const uint64_t t1 = slc_monotonic_now_ns();
            AckMsg ack{};
            ack.one_way_ns = (t1 >= send_ns) ? (t1 - send_ns) : 0u;
            ack.seq = static_cast<uint64_t>(i);
            for (;;) {
                auto r = ba_prod.try_reserve(sizeof(ack), 0u);
                if (r.has_value()) {
                    std::memcpy(r->payload.data(), &ack, sizeof(ack));
                    ba_prod.commit(*r);
                    break;
                }
            }
        }
        ::_exit(0);
    }

    pin_current_to_cpu(0);
    ::close(sync_pipe[1]);
    uint8_t ready = 0u;
    const bool synced = read_all_fd(sync_pipe[0], &ready, 1u);
    ::close(sync_pipe[0]);
    if (!synced) {
        int st = 0;
        (void)::waitpid(pid, &st, 0);
        return res;
    }

    std::vector<std::byte> local_src(args.tensor_bytes, std::byte{0x11});
    std::vector<uint64_t> one_way_ns(args.memcpy_iters, 0u);
    std::vector<uint64_t> rtt_ns(args.memcpy_iters, 0u);

    uint64_t wall_t0 = 0u;
    for (uint32_t i = 0u; i < total; ++i) {
        if (i == args.memcpy_warmup) {
            wall_t0 = slc_monotonic_now_ns();
        }
        const uint8_t tag = static_cast<uint8_t>(i & 0xFFu);
        local_src[0] = static_cast<std::byte>(tag);
        local_src[args.tensor_bytes - 1u] = static_cast<std::byte>(tag ^ 0x5Au);

        const uint64_t t0 = slc_monotonic_now_ns();
        std::memcpy(shm_stage.data(), local_src.data(), args.tensor_bytes);
        for (;;) {
            auto r = ab_prod.try_reserve(sizeof(t0), 0u);
            if (r.has_value()) {
                std::memcpy(r->payload.data(), &t0, sizeof(t0));
                ab_prod.commit(*r);
                break;
            }
        }
        AckMsg ack{};
        for (;;) {
            auto fv = ba_cons.try_peek();
            if (fv.has_value()) {
                std::memcpy(&ack, fv->payload.data(), sizeof(ack));
                ba_cons.consume(*fv);
                break;
            }
        }
        const uint64_t t_end = slc_monotonic_now_ns();
        if (i >= args.memcpy_warmup) {
            const std::size_t idx = static_cast<std::size_t>(i - args.memcpy_warmup);
            one_way_ns[idx] = ack.one_way_ns;
            rtt_ns[idx] = (t_end >= t0) ? (t_end - t0) : 0u;
        }
    }
    const uint64_t wall_t1 = slc_monotonic_now_ns();

    int status = 0;
    const bool child_ok = (::waitpid(pid, &status, 0) == pid) &&
                          WIFEXITED(status) && (WEXITSTATUS(status) == 0);
    if (!child_ok) {
        return res;
    }

    std::sort(one_way_ns.begin(), one_way_ns.end());
    std::sort(rtt_ns.begin(), rtt_ns.end());
    res.one_way_p50_us = pct_ns_to_us(one_way_ns, 0.50);
    res.one_way_p99_us = pct_ns_to_us(one_way_ns, 0.99);
    res.one_way_p999_us = pct_ns_to_us(one_way_ns, 0.999);
    res.one_way_mean_us = (std::accumulate(one_way_ns.begin(), one_way_ns.end(), 0.0) /
                           static_cast<double>(one_way_ns.size())) / 1000.0;
    res.rtt_p50_us = pct_ns_to_us(rtt_ns, 0.50);
    res.rtt_p99_us = pct_ns_to_us(rtt_ns, 0.99);

    const double secs = std::max(1e-9, static_cast<double>(wall_t1 - wall_t0) / 1e9);
    const double total_bytes = static_cast<double>(args.memcpy_iters) * static_cast<double>(args.tensor_bytes);
    res.effective_gib_s = total_bytes / secs / (1024.0 * 1024.0 * 1024.0);
    res.ok = true;
    return res;
}

} // namespace

int main(int argc, char** argv) {
    const BenchArgs args = parse_args(argc, argv);

    const SlabBenchResult zc = bench_slab_zero_copy(args);
    const SlabBenchResult cpy = bench_memcpy_baseline(args);

    if (!zc.ok || !cpy.ok) {
        std::fprintf(stderr, "v140_slab_16m_bench failed (zc_ok=%d, memcpy_ok=%d)\n",
                     zc.ok ? 1 : 0, cpy.ok ? 1 : 0);
        return 1;
    }

    const bool pass_p99 = (zc.one_way_p99_us < 2.0);
    const double p50_speedup_x = (zc.one_way_p50_us > 1e-6) ? (cpy.one_way_p50_us / zc.one_way_p50_us) : 0.0;
    const double p99_speedup_x = (zc.one_way_p99_us > 1e-6) ? (cpy.one_way_p99_us / zc.one_way_p99_us) : 0.0;

    if (args.json) {
        std::printf(
            "{\n"
            "  \"bench\": \"v140_slab_16m\",\n"
            "  \"tensor_bytes\": %u,\n"
            "  \"descriptor_bytes\": %zu,\n"
            "  \"shm_slab_zero_copy\": {\n"
            "    \"iters\": %u,\n"
            "    \"one_way_p50_us\": %.3f,\n"
            "    \"one_way_p99_us\": %.3f,\n"
            "    \"one_way_p999_us\": %.3f,\n"
            "    \"one_way_mean_us\": %.3f,\n"
            "    \"rtt_p50_us\": %.3f,\n"
            "    \"rtt_p99_us\": %.3f,\n"
            "    \"effective_gib_s\": %.2f,\n"
            "    \"pass_p99_under_2us\": %s\n"
            "  },\n"
            "  \"memcpy_baseline\": {\n"
            "    \"iters\": %u,\n"
            "    \"one_way_p50_us\": %.3f,\n"
            "    \"one_way_p99_us\": %.3f,\n"
            "    \"one_way_p999_us\": %.3f,\n"
            "    \"one_way_mean_us\": %.3f,\n"
            "    \"rtt_p50_us\": %.3f,\n"
            "    \"rtt_p99_us\": %.3f,\n"
            "    \"effective_gib_s\": %.2f\n"
            "  },\n"
            "  \"p50_speedup_x\": %.2f,\n"
            "  \"p99_speedup_x\": %.2f\n"
            "}\n",
            args.tensor_bytes,
            sizeof(ShmBufDesc),
            zc.iters,
            zc.one_way_p50_us,
            zc.one_way_p99_us,
            zc.one_way_p999_us,
            zc.one_way_mean_us,
            zc.rtt_p50_us,
            zc.rtt_p99_us,
            zc.effective_gib_s,
            pass_p99 ? "true" : "false",
            cpy.iters,
            cpy.one_way_p50_us,
            cpy.one_way_p99_us,
            cpy.one_way_p999_us,
            cpy.one_way_mean_us,
            cpy.rtt_p50_us,
            cpy.rtt_p99_us,
            cpy.effective_gib_s,
            p50_speedup_x,
            p99_speedup_x);
    } else {
        std::printf("v140_slab_16m_bench (tensor=%u B, ShmBufDesc=%zu B)\n",
                    args.tensor_bytes, sizeof(ShmBufDesc));
        std::printf("  ShmSlabPool zero-copy (%u iters): one-way P50=%.3f us, P99=%.3f us (gate <2us: %s), RTT P50=%.3f us, eff=%.2f GiB/s\n",
                    zc.iters, zc.one_way_p50_us, zc.one_way_p99_us,
                    pass_p99 ? "PASS" : "FAIL", zc.rtt_p50_us, zc.effective_gib_s);
        std::printf("  memcpy 2x baseline    (%u iters): one-way P50=%.3f us, P99=%.3f us, RTT P50=%.3f us, eff=%.2f GiB/s\n",
                    cpy.iters, cpy.one_way_p50_us, cpy.one_way_p99_us, cpy.rtt_p50_us, cpy.effective_gib_s);
        std::printf("  Speedup: P50=%.1fx, P99=%.1fx\n", p50_speedup_x, p99_speedup_x);
    }

    if (args.check_gates && !pass_p99) {
        return 2;
    }
    return 0;
}
