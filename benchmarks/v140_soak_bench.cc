#include <sluice/cxx.hpp>
#include <sluice/ipc.hpp>
#include <sluice/net.hpp>
#include <sluice/sluice_c.h>

#if defined(SLUICE_HAS_CONTROL) && SLUICE_HAS_CONTROL
#include <sluice/control/circuit_breaker.hpp>
#endif

#if defined(SLUICE_HAS_CORO_EXT) && SLUICE_HAS_CORO_EXT
#include <sluice/coro_ext/oneshot.hpp>
#endif

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <memory>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

using namespace sluice;
using namespace sluice::cxx;
using namespace sluice::ipc;
using namespace sluice::net;

struct SoakArgs {
    bool smoke = false;
    bool json = false;
    uint32_t duration_sec = 600u;
    uint32_t warmup_sec = 0u; // 0 = auto
    uint32_t sample_interval_ms = 0u; // 0 = auto
    double max_rss_drift_pct = 1.0;
};

SoakArgs parse_args(int argc, char** argv) noexcept {
    SoakArgs args{};
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            args.smoke = true;
            args.duration_sec = 5u;
            args.warmup_sec = 1u;
            args.sample_interval_ms = 250u;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            args.json = true;
        } else if (std::strcmp(argv[i], "--duration-sec") == 0 && (i + 1) < argc) {
            const int v = std::atoi(argv[++i]);
            if (v > 0) {
                args.duration_sec = static_cast<uint32_t>(v);
            }
        } else if (std::strcmp(argv[i], "--warmup-sec") == 0 && (i + 1) < argc) {
            const int v = std::atoi(argv[++i]);
            if (v >= 0) {
                args.warmup_sec = static_cast<uint32_t>(v);
            }
        } else if (std::strcmp(argv[i], "--sample-interval-ms") == 0 && (i + 1) < argc) {
            const int v = std::atoi(argv[++i]);
            if (v >= 50) {
                args.sample_interval_ms = static_cast<uint32_t>(v);
            }
        } else if (std::strcmp(argv[i], "--max-rss-drift-pct") == 0 && (i + 1) < argc) {
            const double v = std::atof(argv[++i]);
            if (v > 0.0) {
                args.max_rss_drift_pct = v;
            }
        }
    }
    if (args.warmup_sec == 0u) {
        if (args.duration_sec <= 2u) {
            args.warmup_sec = 0u;
        } else {
            args.warmup_sec = std::min<uint32_t>(15u, std::max<uint32_t>(1u, args.duration_sec / 5u));
        }
    }
    if (args.warmup_sec >= args.duration_sec && args.duration_sec > 1u) {
        args.warmup_sec = args.duration_sec / 2u;
    }
    if (args.sample_interval_ms == 0u) {
        args.sample_interval_ms = (args.duration_sec <= 10u) ? 250u : 1000u;
    }
    return args;
}

/// Zero-allocation /proc/self/status VmRSS reader (returns KiB, or 0 on failure).
uint64_t read_vm_rss_kb() noexcept {
    const int fd = ::open("/proc/self/status", O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return 0u;
    }
    char buf[4096];
    std::size_t total = 0u;
    while (total + 1u < sizeof(buf)) {
        const ssize_t n = ::read(fd, buf + total, sizeof(buf) - 1u - total);
        if (n <= 0) {
            break;
        }
        total += static_cast<std::size_t>(n);
    }
    ::close(fd);
    buf[total] = '\0';

    const char* p = std::strstr(buf, "VmRSS:");
    if (p == nullptr) {
        return 0u;
    }
    p += 6;
    while (*p == ' ' || *p == '\t') {
        ++p;
    }
    uint64_t val = 0u;
    while (*p >= '0' && *p <= '9') {
        val = val * 10u + static_cast<uint64_t>(*p - '0');
        ++p;
    }
    return val;
}

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

constexpr std::size_t kNetFrameBytes = 4096u;
constexpr std::size_t kNetPairs = 2u;

cxx::coro::StatusTask soak_server_echo(
    TcpStream& s, std::byte* buf, std::size_t frame_bytes,
    std::atomic<uint64_t>* frames_done) noexcept {
    for (;;) {
        std::size_t got = 0u;
        while (got < frame_bytes) {
            auto r = co_await s.async_read(cxx::Span<std::byte>(buf + got, frame_bytes - got));
            if (!r) {
                co_return r.error();
            }
            if (*r == 0u) {
                // Clean peer EOF at end of soak.
                co_return (got == 0u) ? cxx::Status::ok() : cxx::Status(cxx::Error::cancelled);
            }
            got += *r;
        }
        auto w = co_await s.async_write_all(cxx::Span<const std::byte>(buf, frame_bytes));
        if (!w) {
            co_return w.error();
        }
        frames_done->fetch_add(1u, std::memory_order_relaxed);
    }
}

cxx::coro::StatusTask soak_client_loop(
    TcpStream& s, const std::byte* tx, std::byte* rx, std::size_t frame_bytes,
    std::atomic<bool>* stop_flag) noexcept {
    while (!stop_flag->load(std::memory_order_acquire)) {
        auto w = co_await s.async_write_all(cxx::Span<const std::byte>(tx, frame_bytes));
        if (!w) {
            co_return w.error();
        }
        auto r = co_await s.async_read_exact(cxx::Span<std::byte>(rx, frame_bytes));
        if (!r) {
            co_return r.error();
        }
    }
    (void)s.shutdown_write();
    co_return cxx::Status::ok();
}

struct RssPoint {
    double elapsed_s = 0.0;
    uint64_t rss_kb = 0u;
};

constexpr std::size_t kMaxRecordedPoints = 128u;

} // namespace

int main(int argc, char** argv) {
    const SoakArgs args = parse_args(argc, argv);

    // 1. Core: Engine + ByteGate + ResourceLane
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_exp = Engine::create(ecfg);
    if (!eng_exp.has_value()) {
        std::fprintf(stderr, "soak: Engine::create failed\n");
        return 1;
    }
    Engine eng = std::move(*eng_exp);

    constexpr uint32_t kSlabSlotBytes = 65536u;
    constexpr uint32_t kSlabSlots = 4u;
    GateConfig gcfg{};
    gcfg.total_bytes = static_cast<int64_t>(kSlabSlotBytes) * 16;
    auto gate_exp = ByteGate::create_ex(eng, gcfg);
    if (!gate_exp.has_value()) {
        std::fprintf(stderr, "soak: ByteGate::create_ex failed\n");
        (void)eng.close();
        return 1;
    }
    ByteGate gate = std::move(*gate_exp);

    // 2. IPC: ShmSlabPool + ShmCreditLedger<4> + ShmRing (pre-faulted before warmup)
    const uint64_t slab_req = ShmSlabPool::required_bytes(kSlabSlotBytes, kSlabSlots);
    auto slab_reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(slab_req), "slc_soak_slab");
    if (!slab_reg_exp.has_value()) {
        std::fprintf(stderr, "soak: ShmRegion(slab) failed\n");
        return 1;
    }
    ShmRegion slab_reg = std::move(*slab_reg_exp);
    std::memset(slab_reg.data(), 0, slab_reg.size());

    ShmSlabConfig scfg{};
    scfg.pool_id = 77u;
    scfg.slot_bytes = kSlabSlotBytes;
    scfg.slot_count = kSlabSlots;
    auto slab_prod_exp = ShmSlabPool::init(slab_reg, scfg);
    auto slab_cons_exp = ShmSlabPool::attach(slab_reg);
    if (!slab_prod_exp.has_value() || !slab_cons_exp.has_value()) {
        std::fprintf(stderr, "soak: ShmSlabPool init/attach failed\n");
        return 1;
    }
    ShmSlabPool slab_prod = std::move(*slab_prod_exp);
    ShmSlabPool slab_cons = std::move(*slab_cons_exp);
    ShmCreditLedger<kSlabSlots> ledger;

    constexpr uint64_t kRingCap = 65536u;
    const std::size_t ring_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kRingCap));
    auto ring_reg_exp = ShmRegion::create_anonymous(ring_bytes, "slc_soak_ring");
    if (!ring_reg_exp.has_value()) {
        std::fprintf(stderr, "soak: ShmRegion(ring) failed\n");
        return 1;
    }
    ShmRegion ring_reg = std::move(*ring_reg_exp);
    IpcConfig rcfg{};
    rcfg.data_capacity = kRingCap;
    rcfg.enable_shared_futex = false;
    auto ring_prod_exp = ShmRing::init(ring_reg, rcfg);
    auto ring_cons_exp = ShmRing::attach(ring_reg);
    if (!ring_prod_exp.has_value() || !ring_cons_exp.has_value()) {
        std::fprintf(stderr, "soak: ShmRing init/attach failed\n");
        return 1;
    }
    ShmRing ring_prod = std::move(*ring_prod_exp);
    ShmRing ring_cons = std::move(*ring_cons_exp);

    // 3. Control: CircuitBreaker with slow-call + warmup (when enabled)
#if defined(SLUICE_HAS_CONTROL) && SLUICE_HAS_CONTROL
    control::CircuitBreaker breaker;
    control::CircuitBreakerConfig bcfg{};
    bcfg.bucket_duration_ns = 50'000'000u;
    bcfg.bucket_count = 10u;
    bcfg.min_requests = 16u;
    bcfg.failure_rate_permille = 500u;
    bcfg.open_duration_ns = 10'000'000u;
    bcfg.max_half_open_probes = 4u;
    bcfg.half_open_success_threshold = 4u;
    bcfg.slow_call_duration_ns = 5'000'000u;
    bcfg.slow_call_rate_permille = 800u;
    bcfg.half_open_warmup_probes = 4u;
    if (!breaker.init(bcfg).has_value()) {
        std::fprintf(stderr, "soak: CircuitBreaker::init failed\n");
        return 1;
    }
#endif

    // 4. Net: NetLoop + kNetPairs TCP loopback streams
    NetLoop loop;
    if (!loop.init().has_value()) {
        std::fprintf(stderr, "soak: NetLoop::init failed\n");
        return 1;
    }
    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    if (!listener_exp.has_value()) {
        std::fprintf(stderr, "soak: TcpListener::bind failed\n");
        return 1;
    }
    TcpListener listener = std::move(*listener_exp);
    auto ep = listener.local_endpoint();
    if (!ep.has_value()) {
        return 1;
    }

    std::vector<TcpStream> srvs;
    std::vector<TcpStream> clis;
    srvs.reserve(kNetPairs);
    clis.reserve(kNetPairs);
    for (std::size_t c = 0u; c < kNetPairs; ++c) {
        auto acc_t = accept_one(listener);
        auto con_t = connect_one(loop, *ep);
        auto ah = cxx::coro::detail::TaskAccess::release_handle(acc_t);
        auto ch = cxx::coro::detail::TaskAccess::release_handle(con_t);
        cxx::coro::detail::SyncWaitSignal asig{};
        cxx::coro::detail::SyncWaitSignal csig{};
        ah.promise().bind_sync_wait(&asig);
        ch.promise().bind_sync_wait(&csig);
        ah.resume();
        ch.resume();
        while (asig.done.load(std::memory_order_acquire) == 0u ||
               csig.done.load(std::memory_order_acquire) == 0u) {
            if (!loop.poll_once(10).has_value()) {
                ah.destroy();
                ch.destroy();
                return 1;
            }
        }
        auto srv = ah.promise().take_result();
        auto cli = ch.promise().take_result();
        ah.destroy();
        ch.destroy();
        if (!srv.has_value() || !cli.has_value()) {
            return 1;
        }
        srvs.emplace_back(std::move(*srv));
        clis.emplace_back(std::move(*cli));
    }

    // Pre-allocate all buffers and coroutine handles BEFORE warmup -> 0 harness heap growth.
    std::vector<std::byte> shared_tx(kNetFrameBytes, std::byte{0x6C});
    std::vector<std::vector<std::byte>> srv_bufs(kNetPairs, std::vector<std::byte>(kNetFrameBytes, std::byte{0}));
    std::vector<std::vector<std::byte>> cli_rxs(kNetPairs, std::vector<std::byte>(kNetFrameBytes, std::byte{0}));

    std::atomic<bool> stop_net{false};
    std::atomic<uint64_t> net_frames_done{0u};

    using StatusHandle = std::coroutine_handle<cxx::coro::StatusTask::promise_type>;
    StatusHandle shs[kNetPairs]{};
    StatusHandle chs[kNetPairs]{};
    cxx::coro::detail::SyncWaitSignal ssigs[kNetPairs]{};
    cxx::coro::detail::SyncWaitSignal csigs[kNetPairs]{};

    for (std::size_t c = 0u; c < kNetPairs; ++c) {
        auto st = soak_server_echo(srvs[c], srv_bufs[c].data(), kNetFrameBytes, &net_frames_done);
        auto ct = soak_client_loop(clis[c], shared_tx.data(), cli_rxs[c].data(), kNetFrameBytes, &stop_net);
        shs[c] = cxx::coro::detail::TaskAccess::release_handle(st);
        chs[c] = cxx::coro::detail::TaskAccess::release_handle(ct);
        shs[c].promise().bind_sync_wait(&ssigs[c]);
        chs[c].promise().bind_sync_wait(&csigs[c]);
        shs[c].resume();
        chs[c].resume();
    }

    // Pre-allocated RSS history ring/array.
    RssPoint rss_points[kMaxRecordedPoints]{};
    std::size_t rss_point_count = 0u;
    uint64_t rss_samples_total = 0u;

    const uint64_t t_start = slc_monotonic_now_ns();
    const uint64_t warmup_ns = static_cast<uint64_t>(args.warmup_sec) * 1'000'000'000ULL;
    const uint64_t duration_ns = static_cast<uint64_t>(args.duration_sec) * 1'000'000'000ULL;
    const uint64_t sample_ns = static_cast<uint64_t>(args.sample_interval_ms) * 1'000'000ULL;
    const uint64_t record_stride = std::max<uint64_t>(
        1u, ((duration_ns / sample_ns) + kMaxRecordedPoints - 1u) / kMaxRecordedPoints);

    bool baseline_captured = false;
    uint64_t baseline_rss_kb = 0u;
    uint64_t peak_rss_kb = 0u;
    uint64_t min_rss_kb = 0u;
    uint64_t end_rss_kb = 0u;
    uint64_t next_sample_ns = t_start + sample_ns;

    uint64_t total_core_ops = 0u;
    uint64_t total_ipc_slab_ops = 0u;
    uint64_t total_control_ops = 0u;
    uint64_t total_coro_ops = 0u;
    uint64_t errors = 0u;

    for (uint64_t tick = 0u;; ++tick) {
        const uint64_t now = slc_monotonic_now_ns();
        const uint64_t elapsed_ns = (now >= t_start) ? (now - t_start) : 0u;
        if (elapsed_ns >= duration_ns) {
            break;
        }

        // Drive NetLoop (non-blocking / short timeout so all subsystems run smoothly).
        if (!loop.poll_once(1).has_value()) {
            ++errors;
            break;
        }

        // Drive Core: ByteGate acquire + SLUICE_1.10 slc_gate_release_batch
        {
            constexpr uint32_t kBatch = 4u;
            slc_lease_token_t raw_leases[kBatch]{};
            std::size_t acquired = 0u;
            for (uint32_t b = 0u; b < kBatch; ++b) {
                if (slc_gate_try_acquire(gate.native_handle(), nullptr, 0u, SLC_LANE_FAST, 1024,
                                         &raw_leases[acquired]) == SLC_OK) {
                    ++acquired;
                } else {
                    ++errors;
                }
            }
            if (acquired > 0u) {
                std::size_t released = 0u;
                if (slc_gate_release_batch(gate.native_handle(), raw_leases, acquired, &released) != SLC_OK ||
                    released != acquired) {
                    ++errors;
                }
                total_core_ops += static_cast<uint64_t>(released);
            }
        }

        // Drive IPC: ShmCreditLedger + ShmSlabPool + ShmRing + retain/release
        {
            Span<std::byte> slice{};
            auto desc_exp = ledger.alloc_leased(
                slab_prod, gate.ref(), LaneClass::fast, PeerRole::producer,
                4096u, kBufDescFlagDlpackTensor, slice);
            if (!desc_exp.has_value()) {
                ++errors;
            } else {
                const uint8_t tag = static_cast<uint8_t>(tick & 0xFFu);
                slice[0] = static_cast<std::byte>(tag);
                slice[4095u] = static_cast<std::byte>(tag ^ 0xA5u);

                auto r = ring_prod.try_reserve(sizeof(ShmBufDesc), 0u);
                if (!r.has_value()) {
                    ++errors;
                    (void)ledger.release_leased(slab_prod, *desc_exp);
                } else {
                    std::memcpy(r->payload.data(), &(*desc_exp), sizeof(ShmBufDesc));
                    ring_prod.commit(*r);

                    auto fv = ring_cons.try_peek();
                    if (!fv.has_value() || fv->payload_len != sizeof(ShmBufDesc)) {
                        ++errors;
                        (void)ledger.release_leased(slab_prod, *desc_exp);
                    } else {
                        ShmBufDesc rx_desc{};
                        std::memcpy(&rx_desc, fv->payload.data(), sizeof(rx_desc));
                        ring_cons.consume(*fv);

                        auto rslice = slab_cons.resolve(rx_desc);
                        if (!rslice.has_value() || rslice->size() != 4096u ||
                            static_cast<uint8_t>((*rslice)[0]) != tag ||
                            static_cast<uint8_t>((*rslice)[4095u]) != static_cast<uint8_t>(tag ^ 0xA5u)) {
                            ++errors;
                        }
                        // Exercise multi-ref retain -> non-freeing release -> final ledger release_leased
                        if (!slab_cons.retain(rx_desc).has_value()) {
                            ++errors;
                        } else {
                            bool freed = true;
                            if (!slab_cons.release(rx_desc, freed).has_value() || freed) {
                                ++errors;
                            }
                        }
                        if (!ledger.release_leased(slab_prod, rx_desc).has_value()) {
                            ++errors;
                        }
                        ++total_ipc_slab_ops;
                    }
                }
            }
        }

        // Drive Control: CircuitBreaker with slow-call duration
#if defined(SLUICE_HAS_CONTROL) && SLUICE_HAS_CONTROL
        {
            auto perm = breaker.try_enter(now);
            if (perm.allowed()) {
                const uint64_t dur = ((tick & 0x3FFu) == 0u) ? 6'000'000u : 200'000u;
                perm.record_success_with_duration(dur, now);
            }
            ++total_control_ops;
        }
#endif

        // Drive CoroExt: zero-heap Oneshot<uint64_t>
#if defined(SLUICE_HAS_CORO_EXT) && SLUICE_HAS_CORO_EXT
        {
            coro_ext::Oneshot<uint64_t> os;
            uint64_t val = tick;
            if (!os.try_send(std::move(val))) {
                ++errors;
            }
            uint64_t out_val = 0u;
            slc_err_t ec = SLC_OK;
            if (!os.try_take(out_val, ec) || ec != SLC_OK || out_val != tick) {
                ++errors;
            }
            ++total_coro_ops;
        }
#endif

        // Periodic RSS sampling (zero heap alloc)
        if (!baseline_captured && elapsed_ns >= warmup_ns) {
            const uint64_t rss = read_vm_rss_kb();
            if (rss == 0u) {
                ++errors;
            } else {
                baseline_rss_kb = rss;
                peak_rss_kb = rss;
                min_rss_kb = rss;
                end_rss_kb = rss;
                baseline_captured = true;
            }
        }
        if (now >= next_sample_ns) {
            next_sample_ns = now + sample_ns;
            const uint64_t rss = read_vm_rss_kb();
            if (rss == 0u) {
                ++errors;
            } else {
                if (baseline_captured) {
                    if (rss > peak_rss_kb) peak_rss_kb = rss;
                    if (rss < min_rss_kb) min_rss_kb = rss;
                    end_rss_kb = rss;
                }
                if ((rss_samples_total % record_stride) == 0u && rss_point_count < kMaxRecordedPoints) {
                    rss_points[rss_point_count].elapsed_s = static_cast<double>(elapsed_ns) / 1e9;
                    rss_points[rss_point_count].rss_kb = rss;
                    ++rss_point_count;
                }
                ++rss_samples_total;
            }
        }
    }

    // Stop Net coroutines cleanly and drain all active ops.
    stop_net.store(true, std::memory_order_release);
    for (int drain = 0; drain < 2000; ++drain) {
        bool all_done = true;
        for (std::size_t c = 0u; c < kNetPairs; ++c) {
            if (ssigs[c].done.load(std::memory_order_acquire) == 0u ||
                csigs[c].done.load(std::memory_order_acquire) == 0u) {
                all_done = false;
                break;
            }
        }
        if (all_done) {
            break;
        }
        if (!loop.poll_once(10).has_value()) {
            ++errors;
            break;
        }
    }

    for (std::size_t c = 0u; c < kNetPairs; ++c) {
        if (ssigs[c].done.load(std::memory_order_acquire) != 0u) {
            const auto sr = shs[c].promise().take_result();
            if (!sr.has_value()) {
                ++errors;
            }
        } else {
            ++errors;
        }
        if (csigs[c].done.load(std::memory_order_acquire) != 0u) {
            const auto cr = chs[c].promise().take_result();
            if (!cr.has_value()) {
                ++errors;
            }
        } else {
            ++errors;
        }
        shs[c].destroy();
        chs[c].destroy();
    }

    const uint64_t final_rss = read_vm_rss_kb();
    if (final_rss > 0u) {
        end_rss_kb = final_rss;
        if (!baseline_captured) {
            baseline_rss_kb = final_rss;
            peak_rss_kb = final_rss;
            min_rss_kb = final_rss;
            baseline_captured = true;
        } else {
            if (final_rss > peak_rss_kb) peak_rss_kb = final_rss;
            if (final_rss < min_rss_kb) min_rss_kb = final_rss;
        }
    } else {
        ++errors;
    }

    const uint64_t t_end = slc_monotonic_now_ns();
    const double actual_duration_s = static_cast<double>(t_end - t_start) / 1e9;

    // Collect leak counters BEFORE closing objects.
    auto slab_st = slab_prod.stats();
    auto gate_st = gate.stats();
    auto net_st = loop.stats();

    const uint32_t slab_active_slots_end = slab_st.has_value() ? slab_st->active_slots : 999999u;
    const int64_t gate_used_bytes_end = gate_st.has_value() ? gate_st->used_bytes : -1;
    const uint64_t gate_active_leases_end = gate_st.has_value() ? gate_st->active_leases : 999999u;
    const uint32_t net_active_ops_end = net_st.has_value() ? net_st->active_ops : 999999u;

    for (std::size_t c = 0u; c < kNetPairs; ++c) {
        (void)srvs[c].close();
        (void)clis[c].close();
    }
    (void)listener.close();
    if (!loop.shutdown().has_value()) {
        ++errors;
    }
    if (!gate.close().has_value()) {
        ++errors;
    }
    if (!eng.close().has_value()) {
        ++errors;
    }

    const double rss_drift_pct =
        (baseline_rss_kb > 0u)
            ? ((static_cast<double>(end_rss_kb) - static_cast<double>(baseline_rss_kb)) * 100.0 /
               static_cast<double>(baseline_rss_kb))
            : 100.0;
    const double rss_peak_drift_pct =
        (baseline_rss_kb > 0u)
            ? ((static_cast<double>(peak_rss_kb) - static_cast<double>(baseline_rss_kb)) * 100.0 /
               static_cast<double>(baseline_rss_kb))
            : 100.0;

    const bool zero_leaks = (slab_active_slots_end == 0u) &&
                            (gate_used_bytes_end == 0) &&
                            (gate_active_leases_end == 0u) &&
                            (net_active_ops_end == 0u);
    const bool rss_ok = (baseline_rss_kb > 0u) && (rss_drift_pct <= args.max_rss_drift_pct);
    const bool passed = (errors == 0u) && zero_leaks && rss_ok;

    const uint64_t total_net_frames = net_frames_done.load(std::memory_order_relaxed);

    if (args.json) {
        std::printf(
            "{\n"
            "  \"bench\": \"v140_soak\",\n"
            "  \"backend\": \"%s\",\n"
            "  \"duration_sec_target\": %u,\n"
            "  \"warmup_sec\": %u,\n"
            "  \"actual_duration_s\": %.3f,\n"
            "  \"sample_interval_ms\": %u,\n"
            "  \"rss_samples_total\": %llu,\n"
            "  \"baseline_rss_kb\": %llu,\n"
            "  \"min_rss_kb\": %llu,\n"
            "  \"peak_rss_kb\": %llu,\n"
            "  \"end_rss_kb\": %llu,\n"
            "  \"rss_drift_pct\": %.4f,\n"
            "  \"rss_peak_drift_pct\": %.4f,\n"
            "  \"max_rss_drift_pct\": %.2f,\n"
            "  \"total_core_ops\": %llu,\n"
            "  \"total_net_frames\": %llu,\n"
            "  \"total_ipc_slab_ops\": %llu,\n"
            "  \"total_control_ops\": %llu,\n"
            "  \"total_coro_ops\": %llu,\n"
            "  \"slab_active_slots_end\": %u,\n"
            "  \"gate_used_bytes_end\": %lld,\n"
            "  \"gate_active_leases_end\": %llu,\n"
            "  \"net_active_ops_end\": %u,\n"
            "  \"errors\": %llu,\n"
            "  \"zero_leaks\": %s,\n"
            "  \"rss_ok\": %s,\n"
            "  \"passed\": %s,\n"
            "  \"rss_series\": [",
            Reactor::backend_name(),
            args.duration_sec,
            args.warmup_sec,
            actual_duration_s,
            args.sample_interval_ms,
            static_cast<unsigned long long>(rss_samples_total),
            static_cast<unsigned long long>(baseline_rss_kb),
            static_cast<unsigned long long>(min_rss_kb),
            static_cast<unsigned long long>(peak_rss_kb),
            static_cast<unsigned long long>(end_rss_kb),
            rss_drift_pct,
            rss_peak_drift_pct,
            args.max_rss_drift_pct,
            static_cast<unsigned long long>(total_core_ops),
            static_cast<unsigned long long>(total_net_frames),
            static_cast<unsigned long long>(total_ipc_slab_ops),
            static_cast<unsigned long long>(total_control_ops),
            static_cast<unsigned long long>(total_coro_ops),
            slab_active_slots_end,
            static_cast<long long>(gate_used_bytes_end),
            static_cast<unsigned long long>(gate_active_leases_end),
            net_active_ops_end,
            static_cast<unsigned long long>(errors),
            zero_leaks ? "true" : "false",
            rss_ok ? "true" : "false",
            passed ? "true" : "false");
        for (std::size_t i = 0u; i < rss_point_count; ++i) {
            std::printf("%s[%.2f,%llu]",
                        (i == 0u) ? "" : ",",
                        rss_points[i].elapsed_s,
                        static_cast<unsigned long long>(rss_points[i].rss_kb));
        }
        std::printf("]\n}\n");
    } else {
        std::printf("v140_soak_bench (backend=%s, duration=%.2fs, warmup=%us, points=%zu)\n",
                    Reactor::backend_name(), actual_duration_s, args.warmup_sec, rss_point_count);
        std::printf("  ops: core=%llu, net_frames=%llu, ipc_slab=%llu, control=%llu, coro=%llu\n",
                    static_cast<unsigned long long>(total_core_ops),
                    static_cast<unsigned long long>(total_net_frames),
                    static_cast<unsigned long long>(total_ipc_slab_ops),
                    static_cast<unsigned long long>(total_control_ops),
                    static_cast<unsigned long long>(total_coro_ops));
        std::printf("  RSS (KiB): baseline=%llu, min=%llu, peak=%llu, end=%llu | drift=%.4f%% (peak=%.4f%%, limit<=%.2f%%)\n",
                    static_cast<unsigned long long>(baseline_rss_kb),
                    static_cast<unsigned long long>(min_rss_kb),
                    static_cast<unsigned long long>(peak_rss_kb),
                    static_cast<unsigned long long>(end_rss_kb),
                    rss_drift_pct, rss_peak_drift_pct, args.max_rss_drift_pct);
        std::printf("  leaks: slab_active=%u, gate_used=%lld, gate_leases=%llu, net_ops=%u, errors=%llu -> %s\n",
                    slab_active_slots_end,
                    static_cast<long long>(gate_used_bytes_end),
                    static_cast<unsigned long long>(gate_active_leases_end),
                    net_active_ops_end,
                    static_cast<unsigned long long>(errors),
                    passed ? "PASS" : "FAIL");
    }

    if (!passed) {
        std::fprintf(stderr,
                     "v140_soak_bench GATE FAILED: errors=%llu zero_leaks=%d rss_ok=%d (drift=%.4f%% > %.2f%%)\n",
                     static_cast<unsigned long long>(errors),
                     zero_leaks ? 1 : 0,
                     rss_ok ? 1 : 0,
                     rss_drift_pct,
                     args.max_rss_drift_pct);
        return 1;
    }
    return 0;
}
