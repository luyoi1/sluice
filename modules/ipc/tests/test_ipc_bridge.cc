#include <sluice/cxx.hpp>
#include <sluice/ipc.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <utility>

namespace {

using namespace sluice::cxx;
using namespace sluice::ipc;

void check(bool cond, const char* msg) noexcept {
    if (!cond) {
        std::fprintf(stderr, "test_ipc_bridge FAILED: %s\n", msg);
        std::fflush(stderr);
        std::abort();
    }
}

constexpr uint32_t kTotalItems = 128u;
constexpr uint32_t kWindowSize = 16u; // Small window to force SLUICE_1.9 watch_window_ex!

struct ItemSlot {
    uint64_t ordinal = 0u;
    uint64_t checksum = 0u;
    Lease lease{};
};

static ItemSlot g_slots[kTotalItems];
static std::atomic<uint64_t> g_expected_ord{0u};
static std::atomic<uint32_t> g_committed_count{0u};
static std::atomic<uint32_t> g_destroyed_count{0u};

struct CqWaiter {
    std::mutex mu;
    std::condition_variable cv;
    bool signaled = false;

    static void on_wake(void* ctx) noexcept {
        auto* self = static_cast<CqWaiter*>(ctx);
        {
            std::lock_guard<std::mutex> lk(self->mu);
            self->signaled = true;
        }
        self->cv.notify_one();
    }

    void wait_ms(uint32_t ms) noexcept {
        std::unique_lock<std::mutex> lk(mu);
        (void)cv.wait_for(lk, std::chrono::milliseconds(ms), [this]() noexcept { return signaled; });
        signaled = false;
    }
};

slc_err_t on_commit(uint64_t ord, void* artifact, void* /*ctx*/) noexcept {
    auto* slot = static_cast<ItemSlot*>(artifact);
    if (slot == nullptr || slot->ordinal != ord) {
        return SLC_ERR_INTERNAL;
    }
    const uint64_t expected = g_expected_ord.fetch_add(1u, std::memory_order_acq_rel);
    if (expected != ord) {
        return SLC_ERR_INTERNAL;
    }
    const uint64_t expect_ck = (ord * 0x9E3779B97F4A7C15ULL) ^ 0x51C0DEu;
    if (slot->checksum != expect_ck) {
        return SLC_ERR_INTERNAL;
    }
    if (slot->lease.valid()) {
        const Status rel_st = slot->lease.reset();
        if (!rel_st) {
            return to_raw(rel_st.error());
        }
    }
    g_committed_count.fetch_add(1u, std::memory_order_release);
    return SLC_OK;
}

void on_destroy(void* artifact) noexcept {
    auto* slot = static_cast<ItemSlot*>(artifact);
    if (slot != nullptr) {
        if (slot->lease.valid()) {
            (void)slot->lease.reset();
        }
        g_destroyed_count.fetch_add(1u, std::memory_order_release);
    }
}

void test_reserve_leased_and_u64_bounds(ByteGate& gate) noexcept {
    constexpr uint64_t kCap = 512u;
    alignas(64) std::byte raw[kIpcHeaderBytes + kCap]{};
    IpcConfig icfg{};
    icfg.data_capacity = kCap;
    icfg.enable_shared_futex = true;

    auto prod = std::move(*ShmRing::init(raw, sizeof(raw), icfg));
    auto cons = std::move(*ShmRing::attach(raw, sizeof(raw)));

    auto gs0 = gate.stats();
    check(gs0.has_value() && gs0->active_leases == 0u && gs0->used_bytes == 0,
          "reserve_leased pre-condition: ByteGate clean");

    // 1. Normal zero-copy in-place write + commit()
    {
        auto lres_exp = IpcGateBridge::reserve_leased(
            prod, gate, LaneClass::fast, 32u, 42u, 0xAu);
        check(lres_exp.has_value(), "reserve_leased normal");
        IpcGateBridge::LeasedReservation lres = std::move(*lres_exp);
        check(lres.valid() && static_cast<bool>(lres), "LeasedReservation valid after move");
        check(lres.payload().size() == 32u, "LeasedReservation payload size == 32");
        check(lres.envelope().ordinal == 42u && lres.envelope().payload_bytes == 32u &&
                  lres.envelope().flags == 0xAu,
              "LeasedReservation envelope metadata");

        for (std::size_t i = 0u; i < lres.payload().size(); ++i) {
            lres.payload()[i] = static_cast<std::byte>(0xA0u + i);
        }

        // Before commit, ring must still be empty and ByteGate must hold 1 lease
        check(cons.try_peek().error() == Error::busy, "uncommitted reservation not visible");
        auto gs_mid = gate.stats();
        check(gs_mid.has_value() && gs_mid->active_leases == 1u &&
                  gs_mid->used_bytes == static_cast<int64_t>(sizeof(IpcEnvelope) + 32u),
              "ByteGate holds lease while LeasedReservation active");

        Lease lease = lres.commit();
        check(!lres.valid(), "LeasedReservation invalid after commit");
        check(lease.valid(), "commit() returns valid Lease");

        // Consumer sees exact in-place written envelope + payload
        auto fv_exp = cons.try_peek();
        check(fv_exp.has_value(), "consumer sees committed reserve_leased frame");
        Span<const std::byte> body{};
        auto env_exp = IpcGateBridge::decode_envelope(*fv_exp, body);
        check(env_exp.has_value(), "decode_envelope on reserve_leased frame");
        check(env_exp->ordinal == 42u && env_exp->payload_bytes == 32u && env_exp->flags == 0xAu,
              "decoded envelope matches");
        check(body.size() == 32u, "decoded body size == 32");
        for (std::size_t i = 0u; i < body.size(); ++i) {
            check(body[i] == static_cast<std::byte>(0xA0u + i), "in-place payload byte match");
        }
        cons.consume(*fv_exp);
        check(lease.reset().has_value(), "release committed lease");
    }

    auto gs1 = gate.stats();
    check(gs1.has_value() && gs1->active_leases == 0u && gs1->used_bytes == 0,
          "ByteGate clean after committed lease release");

    // 2. Uncommitted RAII drop must roll back without advancing write_pos and release lease
    {
        auto lres_exp = IpcGateBridge::reserve_leased(
            prod, gate, LaneClass::slow, 48u, 99u, 0u);
        check(lres_exp.has_value(), "reserve_leased for RAII rollback");
        auto gs_held = gate.stats();
        check(gs_held.has_value() && gs_held->active_leases == 1u,
              "ByteGate holds lease before RAII drop");
        // Drop lres_exp without calling commit()
    }
    check(cons.try_peek().error() == Error::busy,
          "dropped uncommitted LeasedReservation must not publish frame");
    auto gs2 = gate.stats();
    check(gs2.has_value() && gs2->active_leases == 0u && gs2->used_bytes == 0,
          "dropped uncommitted LeasedReservation must auto-release ByteGate lease");

    // 3. Explicit cancel() + move-assignment cleanup
    {
        auto a_exp = IpcGateBridge::reserve_leased(prod, gate, LaneClass::fast, 16u, 100u, 0u);
        auto b_exp = IpcGateBridge::reserve_leased(prod, gate, LaneClass::fast, 24u, 101u, 0u);
        check(a_exp.has_value() && b_exp.has_value(), "two concurrent reservations");
        auto gs_two = gate.stats();
        check(gs_two.has_value() && gs_two->active_leases == 2u, "2 active leases");

        // Move-assign b into a -> releases a's lease immediately
        *a_exp = std::move(*b_exp);
        check(!b_exp->valid() && a_exp->valid(), "move-assign transfers ownership");
        auto gs_one = gate.stats();
        check(gs_one.has_value() && gs_one->active_leases == 1u,
              "move-assign released overwritten lease");

        a_exp->cancel();
        check(!a_exp->valid(), "invalid after cancel()");
        auto gs_zero = gate.stats();
        check(gs_zero.has_value() && gs_zero->active_leases == 0u && gs_zero->used_bytes == 0,
              "cancel() released remaining lease");
    }

    // 4. ShmRing near-UINT64_MAX boundary defense (try_reserve + wait_writable + reserve_leased)
    {
        auto* hdr = reinterpret_cast<ShmRingHeader*>(raw);
        hdr->read_pos.store(UINT64_MAX - kCap + 8u, std::memory_order_release);
        hdr->write_pos.store(UINT64_MAX - kCap + 8u, std::memory_order_release);
        check(prod.try_reserve(16u).error() == Error::internal,
              "try_reserve rejects w > UINT64_MAX - capacity");
        check(prod.wait_writable(24u, 1000000ULL).has_value(),
              "wait_writable returns immediately on corrupted near-UINT64_MAX w");
        auto bad_lres = IpcGateBridge::reserve_leased(prod, gate, LaneClass::fast, 16u, 1u, 0u);
        check(!bad_lres.has_value() && bad_lres.error() == Error::internal,
              "reserve_leased surfaces Error::internal and rolls back lease on corrupted ring");
        auto gs_after_err = gate.stats();
        check(gs_after_err.has_value() && gs_after_err->active_leases == 0u &&
                  gs_after_err->used_bytes == 0,
              "ByteGate lease rolled back on reserve_leased Error::internal");
    }
}

} // namespace

int main() {
    g_expected_ord.store(0u, std::memory_order_relaxed);
    g_committed_count.store(0u, std::memory_order_relaxed);
    g_destroyed_count.store(0u, std::memory_order_relaxed);

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_exp = Engine::create(ecfg);
    check(eng_exp.has_value(), "Engine::create");
    Engine eng = std::move(*eng_exp);

    GateConfig gcfg{};
    gcfg.total_bytes = 64LL * 1024LL;
    gcfg.fast_reserve_bytes = 16LL * 1024LL;
    auto gate_exp = ByteGate::create_ex(eng, gcfg);
    check(gate_exp.has_value(), "ByteGate::create_ex");
    ByteGate gate = std::move(*gate_exp);

    test_reserve_leased_and_u64_bounds(gate);

    CqWaiter waiter{};
    CqConfig cq_cfg{};
    cq_cfg.wake_fn = &CqWaiter::on_wake;
    cq_cfg.wake_ctx = &waiter;
    auto cq_exp = CompletionQueue::create(cq_cfg);
    check(cq_exp.has_value(), "CompletionQueue::create");
    CompletionQueue cq = std::move(*cq_exp);

    CommitterConfig ccfg{};
    ccfg.total_items = kTotalItems;
    ccfg.max_reorder_window = kWindowSize;
    auto comm_exp = OrderedCommitter::create_ex(eng, ccfg, &on_commit, &on_destroy, nullptr);
    check(comm_exp.has_value(), "OrderedCommitter::create_ex");
    OrderedCommitter committer = std::move(*comm_exp);

    constexpr uint64_t kRingCap = 16384u;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kRingCap));
    auto req_reg = std::move(*ShmRegion::create_anonymous(reg_bytes));
    auto resp_reg = std::move(*ShmRegion::create_anonymous(reg_bytes));

    IpcConfig icfg{};
    icfg.data_capacity = kRingCap;
    icfg.enable_shared_futex = true;
    auto req_prod = std::move(*ShmRing::init(req_reg, icfg));
    auto req_cons = std::move(*ShmRing::attach(req_reg));
    auto resp_prod = std::move(*ShmRing::init(resp_reg, icfg));
    auto resp_cons = std::move(*ShmRing::attach(resp_reg));

    // Worker thread: reads batches of 8 requests and replies in REVERSE order (out-of-order!)
    std::thread worker([&]() noexcept {
        struct PendingReq {
            uint64_t ord;
            uint64_t ck;
        };
        PendingReq buf[8]{};
        std::size_t n = 0u;
        bool eof = false;

        while (!eof || n > 0u) {
            while (!eof && n < 8u) {
                auto fv_exp = req_cons.try_peek();
                if (!fv_exp.has_value()) {
                    if (fv_exp.error() == Error::engine_closing) {
                        eof = true;
                        break;
                    }
                    check(fv_exp.error() == Error::busy, "worker req peek");
                    if (n > 0u) {
                        break;
                    }
                    (void)req_cons.wait_readable(2000000ULL);
                    continue;
                }
                Span<const std::byte> body{};
                auto env_exp = IpcGateBridge::decode_envelope(*fv_exp, body);
                check(env_exp.has_value(), "worker decode_envelope");
                const uint64_t ord = env_exp->ordinal;
                const uint64_t ck = (ord * 0x9E3779B97F4A7C15ULL) ^ 0x51C0DEu;
                buf[n++] = PendingReq{ord, ck};
                req_cons.consume(*fv_exp);
            }

            while (n > 0u) {
                --n;
                const uint32_t frame_len =
                    static_cast<uint32_t>(sizeof(IpcEnvelope) + sizeof(uint64_t));
                for (;;) {
                    auto r_exp = resp_prod.try_reserve(frame_len);
                    if (r_exp.has_value()) {
                        IpcEnvelope env{};
                        env.ordinal = buf[n].ord;
                        env.payload_bytes = static_cast<uint32_t>(sizeof(uint64_t));
                        env.flags = 0u;
                        std::memcpy(r_exp->payload.data(), &env, sizeof(env));
                        std::memcpy(r_exp->payload.data() + sizeof(env), &buf[n].ck, sizeof(uint64_t));
                        resp_prod.commit(*r_exp);
                        break;
                    }
                    check(r_exp.error() == Error::busy, "worker resp reserve");
                    (void)resp_prod.wait_writable(aligned_frame_total(frame_len), 2000000ULL);
                }
            }
        }
        resp_prod.close_producer();
    });

    IpcCommitterPump<16u> pump;
    CqNode watch_node{};
    bool watch_armed = false;
    uint32_t window_watch_triggers = 0u;
    uint32_t sent = 0u;
    bool resp_eof = false;

    std::byte dummy_payload[64]{};
    std::memset(dummy_payload, 0x42, sizeof(dummy_payload));

    while (!resp_eof || pump.has_pending()) {
        // 1. Send new requests under ByteGate backpressure
        while (sent < kTotalItems) {
            const LaneClass cls = (sent % 4u == 0u) ? LaneClass::fast : LaneClass::slow;
            auto lease_exp = IpcGateBridge::send_leased(
                req_prod, gate, cls,
                Span<const std::byte>(dummy_payload, sizeof(dummy_payload)),
                sent, 0u);
            if (!lease_exp.has_value()) {
                check(lease_exp.error() == Error::busy ||
                          lease_exp.error() == Error::over_budget ||
                          lease_exp.error() == Error::no_mem,
                      "send_leased backpressure error");
                break;
            }
            g_slots[sent].ordinal = sent;
            g_slots[sent].lease = std::move(*lease_exp);
            ++sent;
            if (sent == kTotalItems) {
                req_prod.close_producer();
            }
        }

        // 2. If watch was armed, drain CQ (zero busy-wait via CqWaiter)
        if (watch_armed) {
            CqEvent ev{};
            const CqDrainResult dr = cq.drain(Span<CqEvent>(&ev, 1u));
            if (dr.size() > 0u) {
                watch_armed = false;
                ++window_watch_triggers;
            } else {
                waiter.wait_ms(5u);
                continue;
            }
        }

        // 3. Pump responses into OrderedCommitter via SLUICE_1.9 complete_batch()
        auto pr_exp = pump.pump(
            resp_cons, committer,
            [](const IpcEnvelope& env, Span<const std::byte> body) noexcept
                -> Expected<void*, Error> {
                if (env.ordinal >= kTotalItems || body.size() != sizeof(uint64_t)) {
                    return Error::internal;
                }
                uint64_t ck = 0u;
                std::memcpy(&ck, body.data(), sizeof(ck));
                g_slots[env.ordinal].checksum = ck;
                return static_cast<void*>(&g_slots[env.ordinal]);
            });
        check(pr_exp.has_value(), "IpcCommitterPump::pump");
        if (pr_exp->eof) {
            resp_eof = true;
        }

        if (pr_exp->window_full && pump.has_pending()) {
#if defined(SLC_ABI_VERSION_1_9)
            auto w_exp = pump.arm_window_watch(committer, cq, watch_node, nullptr, 0x777u);
            check(w_exp.has_value(), "arm_window_watch");
            if (!w_exp->ready_now) {
                watch_armed = true;
            }
#endif
        } else if (!resp_eof && pr_exp->frames_read == 0u) {
            (void)resp_cons.wait_readable(2000000ULL);
        }
    }

    worker.join();
    check(committer.wait_all().has_value(), "committer.wait_all");
    check(g_committed_count.load(std::memory_order_acquire) == kTotalItems,
          "all 128 items committed in strict order");
    check(g_destroyed_count.load(std::memory_order_acquire) == kTotalItems,
          "all 128 items destroyed");

    auto gs_exp = gate.stats();
    check(gs_exp.has_value(), "gate.stats");
    check(gs_exp->active_leases == 0u && gs_exp->used_bytes == 0,
          "ByteGate active_leases and used_bytes returned to 0");

    check(committer.close().has_value(), "committer.close");
    check(cq.close().has_value(), "cq.close");
    check(cq.destroy().has_value(), "cq.destroy");
    check(gate.close().has_value(), "gate.close");
    check(eng.close().has_value(), "eng.close");

    std::printf("PASS: test_ipc_bridge (%u/%u strict-order commits, watch_window_ex triggers=%u, ByteGate leases=0)\n",
                g_committed_count.load(std::memory_order_relaxed),
                kTotalItems,
                window_watch_triggers);
    return 0;
}
