#include <sluice/asio.hpp>

#include <asio/any_io_executor.hpp>
#include <asio/bind_allocator.hpp>
#include <asio/bind_cancellation_slot.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/strand.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <thread>
#include <vector>

#define SLC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

#if defined(SLUICE_ENABLE_TEST_HOOKS)
namespace {
std::atomic<uint64_t> g_quiesce_wait_enter_count{0};
} // namespace

#if defined(_WIN32)
#define SLUICE_TEST_HOOK_EXPORT extern "C" __declspec(dllexport)
#else
#define SLUICE_TEST_HOOK_EXPORT extern "C"
#endif

SLUICE_TEST_HOOK_EXPORT void sluice_test_on_quiesce_wait_enter(void) {
    g_quiesce_wait_enter_count.fetch_add(1, std::memory_order_acq_rel);
}
#endif

namespace {

enum class StubMode {
    Pending,
    FastOk,
    Fail,
};

struct MockOpRecord {
    std::mutex op_mu;
    slc_op_storage_t* storage = nullptr;
    slc_gate_complete_fn_t gate_cb = nullptr;
    slc_lane_done_fn_t lane_cb = nullptr;
    void* cb_ctx = nullptr;
    slc_lane_leaf_fn_t leaf_fn = nullptr;
    void* leaf_ctx = nullptr;
    std::atomic<int> cancel_calls{0};
    std::atomic<int> leaf_calls{0};
    std::atomic<bool> done_fired{false};
    std::atomic<bool> retired{false};
    std::atomic<uint64_t> cancel_return_seq{0};
    std::atomic<uint64_t> done_return_seq{0};
    bool sync_done_in_cancel = false;
    slc_err_t cancel_done_ec = SLC_ERR_CANCELLED;
    slc_lease_token_t cancel_done_tok = 0;
};

struct MockL0State {
    std::mutex mu;
    StubMode mode = StubMode::Pending;
    slc_err_t fail_rc = SLC_ERR_INTERNAL;
    slc_lease_token_t next_token = 100;
    slc_err_t fast_leaf_rc = SLC_OK;
    bool invoke_cancel_during_init = false;
    asio::cancellation_signal* init_cancel_sig = nullptr;
    bool sync_done_in_cancel = false;

    std::atomic<uint64_t> seq{0};
    std::atomic<int> acquire_calls{0};
    std::atomic<int> lane_calls{0};
    std::atomic<int> total_leaf_calls{0};
    std::atomic<int> release_counts[256]{};
    std::atomic<int> total_releases{0};
    std::vector<std::unique_ptr<MockOpRecord>> ops;

    void reset() {
        std::lock_guard<std::mutex> lk(mu);
        mode = StubMode::Pending;
        fail_rc = SLC_ERR_INTERNAL;
        next_token = 100;
        fast_leaf_rc = SLC_OK;
        invoke_cancel_during_init = false;
        init_cancel_sig = nullptr;
        sync_done_in_cancel = false;
        seq.store(0, std::memory_order_relaxed);
        acquire_calls.store(0, std::memory_order_relaxed);
        lane_calls.store(0, std::memory_order_relaxed);
        total_leaf_calls.store(0, std::memory_order_relaxed);
        for (auto& c : release_counts) {
            c.store(0, std::memory_order_relaxed);
        }
        total_releases.store(0, std::memory_order_relaxed);
        ops.clear();
    }

    MockOpRecord* last_op() {
        std::lock_guard<std::mutex> lk(mu);
        return ops.empty() ? nullptr : ops.back().get();
    }
};

MockL0State g_mock;
std::atomic<int> g_gate_destroy_calls{0};
std::atomic<int> g_lane_destroy_calls{0};
std::atomic<int> g_committer_destroy_calls{0};

void touch_storage(slc_op_storage_t* storage, uint8_t pattern) {
    std::memset(storage, pattern, sizeof(*storage));
}

void complete_gate_op(MockOpRecord* rec, slc_err_t ec, slc_lease_token_t tok) {
    {
        std::lock_guard<std::mutex> lk(rec->op_mu);
        if (rec->done_fired.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        if (rec->storage != nullptr) {
            touch_storage(rec->storage, 0xA5);
            rec->storage = nullptr;
        }
        rec->retired.store(true, std::memory_order_release);
    }
    rec->gate_cb(rec->cb_ctx, ec, tok);
    rec->done_return_seq.store(g_mock.seq.fetch_add(1, std::memory_order_acq_rel) + 1,
                               std::memory_order_release);
}

void complete_lane_op(MockOpRecord* rec, slc_err_t op_ec,
                      uint32_t permit_id = 0, void* permit_ctx = nullptr) {
    slc_lane_leaf_fn_t leaf_fn = nullptr;
    void* leaf_ctx = nullptr;
    {
        std::lock_guard<std::mutex> lk(rec->op_mu);
        if (rec->done_fired.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        if (rec->storage != nullptr) {
            touch_storage(rec->storage, 0x5A);
            rec->storage = nullptr;
        }
        rec->retired.store(true, std::memory_order_release);
        leaf_fn = rec->leaf_fn;
        leaf_ctx = rec->leaf_ctx;
    }
    slc_err_t actual_leaf_rc = SLC_OK;
    if (op_ec == SLC_OK && leaf_fn != nullptr) {
        rec->leaf_calls.fetch_add(1, std::memory_order_acq_rel);
        g_mock.total_leaf_calls.fetch_add(1, std::memory_order_acq_rel);
        actual_leaf_rc = leaf_fn(permit_id, permit_ctx, leaf_ctx);
    }
    rec->lane_cb(rec->cb_ctx, op_ec, actual_leaf_rc);
    rec->done_return_seq.store(g_mock.seq.fetch_add(1, std::memory_order_acq_rel) + 1,
                               std::memory_order_release);
}

} // namespace

extern "C" slc_err_t slc_gate_acquire_async(
    slc_gate_t /*gate*/, slc_group_t /*grp_or_null*/, uint32_t /*ordinal*/,
    slc_lane_class_t /*cls*/, int64_t /*est_bytes*/,
    slc_op_storage_t* storage, slc_gate_complete_fn_t cb, void* cb_ctx,
    slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op) {
    g_mock.acquire_calls.fetch_add(1, std::memory_order_acq_rel);
    if (out_lease_if_ok) *out_lease_if_ok = 0;
    if (out_op) *out_op = nullptr;

    StubMode mode;
    slc_err_t fail_rc;
    slc_lease_token_t tok;
    bool trigger_cancel = false;
    asio::cancellation_signal* sig = nullptr;
    bool sync_done_in_cancel = false;
    {
        std::lock_guard<std::mutex> lk(g_mock.mu);
        mode = g_mock.mode;
        fail_rc = g_mock.fail_rc;
        tok = g_mock.next_token++;
        trigger_cancel = g_mock.invoke_cancel_during_init;
        sig = g_mock.init_cancel_sig;
        sync_done_in_cancel = g_mock.sync_done_in_cancel;
    }

    if (trigger_cancel && sig != nullptr) {
        sig->emit(asio::cancellation_type::terminal);
    }

    if (mode == StubMode::FastOk) {
        if (out_lease_if_ok) *out_lease_if_ok = tok;
        return SLC_OK;
    }
    if (mode == StubMode::Fail) {
        return fail_rc;
    }

    auto rec = std::make_unique<MockOpRecord>();
    rec->storage = storage;
    rec->gate_cb = cb;
    rec->cb_ctx = cb_ctx;
    rec->sync_done_in_cancel = sync_done_in_cancel;
    touch_storage(storage, 0x11);
    MockOpRecord* raw = rec.get();
    {
        std::lock_guard<std::mutex> lk(g_mock.mu);
        g_mock.ops.push_back(std::move(rec));
    }
    if (out_op) *out_op = reinterpret_cast<slc_op_t>(raw);
    return SLC_PENDING;
}

extern "C" slc_err_t slc_gate_release(slc_gate_t /*gate*/, slc_lease_token_t lease) {
    g_mock.total_releases.fetch_add(1, std::memory_order_acq_rel);
    if (lease < 256) {
        g_mock.release_counts[lease].fetch_add(1, std::memory_order_acq_rel);
    }
    return SLC_OK;
}

extern "C" slc_err_t slc_gate_destroy(slc_gate_t gate) {
    if (gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    g_gate_destroy_calls.fetch_add(1, std::memory_order_acq_rel);
    return SLC_OK;
}

extern "C" slc_err_t slc_lane_destroy(slc_lane_t lane) {
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    g_lane_destroy_calls.fetch_add(1, std::memory_order_acq_rel);
    return SLC_OK;
}

extern "C" slc_err_t slc_committer_destroy(slc_committer_t committer) {
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    g_committer_destroy_calls.fetch_add(1, std::memory_order_acq_rel);
    return SLC_OK;
}

extern "C" slc_err_t slc_lane_run_async(
    slc_lane_t /*lane*/, slc_group_t /*grp_or_null*/, uint32_t /*ordinal*/,
    slc_lane_class_t /*cls*/, slc_op_storage_t* storage,
    slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
    slc_lane_done_fn_t done_cb, void* done_ctx,
    slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) {
    g_mock.lane_calls.fetch_add(1, std::memory_order_acq_rel);
    if (out_leaf_rc_if_ok) *out_leaf_rc_if_ok = SLC_OK;
    if (out_op) *out_op = nullptr;

    StubMode mode;
    slc_err_t fail_rc;
    slc_err_t fast_leaf;
    {
        std::lock_guard<std::mutex> lk(g_mock.mu);
        mode = g_mock.mode;
        fail_rc = g_mock.fail_rc;
        fast_leaf = g_mock.fast_leaf_rc;
    }

    if (mode == StubMode::FastOk) {
        if (leaf_fn) {
            g_mock.total_leaf_calls.fetch_add(1, std::memory_order_acq_rel);
            fast_leaf = leaf_fn(0, nullptr, leaf_ctx);
        }
        if (out_leaf_rc_if_ok) *out_leaf_rc_if_ok = fast_leaf;
        return SLC_OK;
    }
    if (mode == StubMode::Fail) {
        return fail_rc;
    }

    auto rec = std::make_unique<MockOpRecord>();
    rec->storage = storage;
    rec->lane_cb = done_cb;
    rec->cb_ctx = done_ctx;
    rec->leaf_fn = leaf_fn;
    rec->leaf_ctx = leaf_ctx;
    touch_storage(storage, 0x22);
    MockOpRecord* raw = rec.get();
    {
        std::lock_guard<std::mutex> lk(g_mock.mu);
        g_mock.ops.push_back(std::move(rec));
    }
    if (out_op) *out_op = reinterpret_cast<slc_op_t>(raw);
    return SLC_PENDING;
}

extern "C" bool slc_op_cancel(slc_op_t op) {
    if (op == nullptr) {
        return false;
    }
    auto* rec = reinterpret_cast<MockOpRecord*>(op);
    rec->cancel_calls.fetch_add(1, std::memory_order_acq_rel);
    bool do_sync_done = false;
    {
        std::lock_guard<std::mutex> lk(rec->op_mu);
        if (rec->retired.load(std::memory_order_acquire) ||
            rec->done_fired.load(std::memory_order_acquire) ||
            rec->storage == nullptr) {
            rec->cancel_return_seq.store(
                g_mock.seq.fetch_add(1, std::memory_order_acq_rel) + 1,
                std::memory_order_release);
            return false;
        }
        touch_storage(rec->storage, 0xCC);
        do_sync_done = rec->sync_done_in_cancel && rec->gate_cb != nullptr;
    }
    if (do_sync_done) {
        complete_gate_op(rec, rec->cancel_done_ec, rec->cancel_done_tok);
    }
    rec->cancel_return_seq.store(g_mock.seq.fetch_add(1, std::memory_order_acq_rel) + 1,
                                 std::memory_order_release);
    return true;
}

namespace {

/* Probe executor that notifies when its LAST copy (including OpBox::assoc_ex) is destroyed */
struct LifetimeState {
    std::atomic<uint64_t> destroyed_seq{0};
    std::atomic<int> alive{1};
};

struct LifetimeProbe {
    std::shared_ptr<LifetimeState> state;

    explicit LifetimeProbe(std::shared_ptr<LifetimeState> s) noexcept : state(std::move(s)) {}
    LifetimeProbe(const LifetimeProbe&) = delete;
    LifetimeProbe& operator=(const LifetimeProbe&) = delete;

    ~LifetimeProbe() {
        if (state) {
            state->destroyed_seq.store(
                g_mock.seq.fetch_add(1, std::memory_order_acq_rel) + 1,
                std::memory_order_release);
            state->alive.store(0, std::memory_order_release);
        }
    }
};

template <typename InnerEx>
class ProbeExecutor {
public:
    ProbeExecutor(InnerEx ex, std::shared_ptr<LifetimeProbe> probe,
                  std::shared_ptr<std::atomic<bool>> throw_flag = nullptr)
        : inner_(std::move(ex)),
          probe_(std::move(probe)),
          throw_on_execute_(std::move(throw_flag)) {}

    ProbeExecutor(const ProbeExecutor&) = default;
    ProbeExecutor(ProbeExecutor&&) noexcept = default;
    ProbeExecutor& operator=(const ProbeExecutor&) = default;
    ProbeExecutor& operator=(ProbeExecutor&&) noexcept = default;

    template <typename Property>
    auto query(const Property& p) const
        noexcept(asio::is_nothrow_query<const InnerEx&, Property>::value)
        -> decltype(asio::query(std::declval<const InnerEx&>(), p)) {
        return asio::query(inner_, p);
    }

    template <typename Property>
    auto require(const Property& p) const
        -> ProbeExecutor<std::decay_t<decltype(asio::require(std::declval<const InnerEx&>(), p))>> {
        return {asio::require(inner_, p), probe_, throw_on_execute_};
    }

    template <typename Property>
    auto prefer(const Property& p) const
        -> ProbeExecutor<std::decay_t<decltype(asio::prefer(std::declval<const InnerEx&>(), p))>> {
        return {asio::prefer(inner_, p), probe_, throw_on_execute_};
    }

    template <typename Fn>
    void execute(Fn&& f) const {
        if (throw_on_execute_ && throw_on_execute_->load(std::memory_order_acquire)) {
            throw std::bad_alloc();
        }
        inner_.execute(std::forward<Fn>(f));
    }

    friend bool operator==(const ProbeExecutor& a, const ProbeExecutor& b) noexcept {
        return a.inner_ == b.inner_;
    }

    friend bool operator!=(const ProbeExecutor& a, const ProbeExecutor& b) noexcept {
        return !(a == b);
    }

private:
    InnerEx inner_;
    std::shared_ptr<LifetimeProbe> probe_;
    std::shared_ptr<std::atomic<bool>> throw_on_execute_;
};

/* Custom cancellation slot recording assign/clear thread IDs & OpBox destruction (B2 / F-01 / R3-01) */
struct SlotRecord {
    std::mutex mu;
    std::thread::id assign_tid{};
    std::thread::id clear_tid{};
    int assign_calls = 0;
    int clear_calls = 0;
    bool clear_in_domain = false;
    std::function<bool()> in_domain_fn;
    asio::cancellation_signal* underlying = nullptr;
    std::shared_ptr<LifetimeState> opbox_state;
};

struct RecordingSlot {
    SlotRecord* rec = nullptr;
    std::shared_ptr<LifetimeProbe> opbox_probe;

    explicit RecordingSlot(SlotRecord* r = nullptr, bool own_opbox_probe = false) noexcept
        : rec(r),
          opbox_probe((r != nullptr && own_opbox_probe && r->opbox_state)
                          ? std::make_shared<LifetimeProbe>(r->opbox_state)
                          : nullptr) {}

    bool is_connected() const noexcept {
        return rec != nullptr && rec->underlying != nullptr;
    }

    template <typename CancellationHandler>
    CancellationHandler& assign(CancellationHandler&& handler) {
        {
            std::lock_guard<std::mutex> lk(rec->mu);
            rec->assign_tid = std::this_thread::get_id();
            rec->assign_calls += 1;
        }
        return rec->underlying->slot().assign(std::forward<CancellationHandler>(handler));
    }

    void clear() noexcept {
        bool in_dom = false;
        if (rec->in_domain_fn) {
            in_dom = rec->in_domain_fn();
        }
        {
            std::lock_guard<std::mutex> lk(rec->mu);
            rec->clear_tid = std::this_thread::get_id();
            rec->clear_calls += 1;
            rec->clear_in_domain = in_dom;
        }
        rec->underlying->slot().clear();
    }
};

struct ThrowingSlot {
    bool is_connected() const noexcept { return true; }

    template <typename CancellationHandler>
    void assign(CancellationHandler&&) {
        throw std::runtime_error("injected slot.assign failure");
    }

    void clear() noexcept {}
};

template <typename BaseHandler, typename CustomSlot>
struct CustomSlotHandler {
    using executor_type = asio::associated_executor_t<BaseHandler, asio::system_executor>;
    using cancellation_slot_type = CustomSlot;

    BaseHandler handler;
    CustomSlot slot;

    executor_type get_executor() const noexcept {
        return asio::get_associated_executor(handler, asio::system_executor{});
    }
    cancellation_slot_type get_cancellation_slot() const noexcept {
        if constexpr (std::is_same<CustomSlot, RecordingSlot>::value) {
            return RecordingSlot(slot.rec, /*own_opbox_probe=*/true);
        } else {
            return slot;
        }
    }

    template <typename... Args>
    void operator()(Args&&... args) {
        std::move(handler)(std::forward<Args>(args)...);
    }
};

/* Failing allocator to force std::bad_alloc inside ::asio::post in dispatch_on_done (M2/S-3) */
template <typename T>
struct ThrowingAllocator {
    using value_type = T;
    std::shared_ptr<std::atomic<bool>> armed_throw;

    explicit ThrowingAllocator(std::shared_ptr<std::atomic<bool>> armed) noexcept
        : armed_throw(std::move(armed)) {}

    template <typename U>
    ThrowingAllocator(const ThrowingAllocator<U>& other) noexcept
        : armed_throw(other.armed_throw) {}

    T* allocate(std::size_t n) {
        if (armed_throw && armed_throw->load(std::memory_order_acquire)) {
            throw std::bad_alloc();
        }
        return static_cast<T*>(::operator new(n * sizeof(T)));
    }

    void deallocate(T* p, std::size_t) noexcept {
        ::operator delete(p);
    }

    template <typename U>
    bool operator==(const ThrowingAllocator<U>& o) const noexcept {
        return armed_throw == o.armed_throw;
    }

    template <typename U>
    bool operator!=(const ThrowingAllocator<U>& o) const noexcept {
        return !(*this == o);
    }
};

/* Counting allocator to verify basic_executor::require(allocator) (Astra MINOR) */
struct AllocStats {
    std::atomic<int> allocs{0};
    std::atomic<int> deallocs{0};
};

template <typename T>
struct CountingAllocator {
    using value_type = T;
    AllocStats* stats = nullptr;

    explicit CountingAllocator(AllocStats* s) noexcept : stats(s) {}

    template <typename U>
    CountingAllocator(const CountingAllocator<U>& o) noexcept : stats(o.stats) {}

    T* allocate(std::size_t n) {
        stats->allocs.fetch_add(1, std::memory_order_relaxed);
        return static_cast<T*>(::operator new(n * sizeof(T)));
    }

    void deallocate(T* p, std::size_t) noexcept {
        stats->deallocs.fetch_add(1, std::memory_order_relaxed);
        ::operator delete(p);
    }

    template <typename U>
    bool operator==(const CountingAllocator<U>& o) const noexcept {
        return stats == o.stats;
    }

    template <typename U>
    bool operator!=(const CountingAllocator<U>& o) const noexcept {
        return !(*this == o);
    }
};

/* 1. Astra R3-01 / B1 / m-1: Real OpBox/storage destructor ordering & zero-UAF checks */
void test_b1_storage_lifetime() {
    /* 1a. Normal completion WITHOUT connected slot: real OpBox freed cleanly to zero */
    {
        g_mock.reset();
        asio::io_context ioc;
        auto guard = asio::make_work_guard(ioc);
        std::thread ioc_thread([&]() { ioc.run(); });

        auto ex_state = std::make_shared<LifetimeState>();
        SlotRecord slot_rec;
        slot_rec.underlying = nullptr; /* NOT connected -> exercises no-slot normal completion */
        slot_rec.opbox_state = std::make_shared<LifetimeState>();

        std::atomic<int> handler_ran{0};
        sluice::ByteGate gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
        {
            ProbeExecutor<asio::io_context::executor_type> pex(
                ioc.get_executor(), std::make_shared<LifetimeProbe>(ex_state));
            auto base_h = asio::bind_executor(pex, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                handler_ran.fetch_add(1, std::memory_order_release);
            });
            CustomSlotHandler<decltype(base_h), RecordingSlot> h{
                std::move(base_h), RecordingSlot{&slot_rec}};
            sluice::asio::async_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, std::move(h));
        }

        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);
        SLC_CHECK(slot_rec.opbox_state->alive.load(std::memory_order_acquire) == 1);
        SLC_CHECK(ex_state->alive.load(std::memory_order_acquire) == 1);

        std::thread l0_thread([op]() {
            complete_gate_op(op, SLC_OK, 100);
        });
        l0_thread.join();

        while (handler_ran.load(std::memory_order_acquire) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        guard.reset();
        ioc_thread.join();

        SLC_CHECK(slot_rec.assign_calls == 0);
        SLC_CHECK(slot_rec.clear_calls == 0);
        SLC_CHECK(slot_rec.opbox_state->alive.load(std::memory_order_acquire) == 0);
        SLC_CHECK(slot_rec.opbox_state->destroyed_seq.load(std::memory_order_acquire) > 0);
        SLC_CHECK(ex_state->alive.load(std::memory_order_acquire) == 0);
        SLC_CHECK(op->done_return_seq.load(std::memory_order_acquire) > 0);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }

    /* 1b. Synchronous on_done inside slc_op_cancel (emit serialized on same strand as slot.clear):
     *     real OpBox/storage MUST survive past slc_op_cancel return, and L0 never writes storage after done */
    {
        g_mock.reset();
        g_mock.sync_done_in_cancel = true;
        asio::io_context ioc;
        auto guard = asio::make_work_guard(ioc);
        auto strand = asio::make_strand(ioc.get_executor());
        std::thread ioc_thread([&]() { ioc.run(); });

        auto ex_state = std::make_shared<LifetimeState>();
        asio::cancellation_signal sig;
        SlotRecord slot_rec;
        slot_rec.underlying = &sig;
        slot_rec.in_domain_fn = [&strand]() { return strand.running_in_this_thread(); };
        slot_rec.opbox_state = std::make_shared<LifetimeState>();

        std::atomic<int> handler_ran{0};
        sluice::ByteGate gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
        {
            ProbeExecutor<decltype(strand)> pex(
                strand, std::make_shared<LifetimeProbe>(ex_state));
            auto base_h = asio::bind_executor(pex, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(strand.running_in_this_thread());
                SLC_CHECK(ec == SLC_ERR_CANCELLED);
                SLC_CHECK(!lg);
                handler_ran.fetch_add(1, std::memory_order_release);
            });
            CustomSlotHandler<decltype(base_h), RecordingSlot> h{
                std::move(base_h), RecordingSlot{&slot_rec}};
            sluice::asio::async_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, std::move(h));
        }

        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);

        /* Emit inside the same strand domain as slot.clear(); synchronous completion inside slc_op_cancel */
        asio::post(strand, [&sig]() {
            sig.emit(asio::cancellation_type::terminal);
        });

        while (handler_ran.load(std::memory_order_acquire) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        guard.reset();
        ioc_thread.join();

        SLC_CHECK(slot_rec.clear_in_domain);
        SLC_CHECK(slot_rec.opbox_state->alive.load(std::memory_order_acquire) == 0);
        SLC_CHECK(ex_state->alive.load(std::memory_order_acquire) == 0);
        const uint64_t cancel_ret = op->cancel_return_seq.load(std::memory_order_acquire);
        const uint64_t done_ret = op->done_return_seq.load(std::memory_order_acquire);
        const uint64_t opbox_dtor_seq = slot_rec.opbox_state->destroyed_seq.load(std::memory_order_acquire);
        SLC_CHECK(cancel_ret > 0 && done_ret > 0);
        SLC_CHECK(opbox_dtor_seq > cancel_ret);
        SLC_CHECK(opbox_dtor_seq > done_ret);
    }

    /* 1c. Completed/retired sentinel: L0 completes first and detaches storage; late slc_op_cancel(h)
     *     MUST safely return false with zero OOB/UAF while storage/OpBox lives */
    {
        g_mock.reset();
        asio::io_context ioc;
        SlotRecord slot_rec;
        slot_rec.underlying = nullptr;
        slot_rec.opbox_state = std::make_shared<LifetimeState>();

        int handler_ran = 0;
        sluice::ByteGate gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
        {
            auto base_h = asio::bind_executor(ioc.get_executor(), [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                ++handler_ran;
            });
            CustomSlotHandler<decltype(base_h), RecordingSlot> h{
                std::move(base_h), RecordingSlot{&slot_rec}};
            sluice::asio::async_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, std::move(h));
        }

        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);
        slc_op_t h = reinterpret_cast<slc_op_t>(op);

        /* L0 completes first: writes storage, detaches op->storage = nullptr, marks retired = true */
        complete_gate_op(op, SLC_OK, 100);
        SLC_CHECK(op->retired.load(std::memory_order_acquire));
        SLC_CHECK(op->storage == nullptr);

        /* Late cancel while OpBox is still queued/alive: must return false without touching storage */
        SLC_CHECK(!slc_op_cancel(h));
        SLC_CHECK(op->cancel_calls.load(std::memory_order_acquire) == 1);

        /* Drain ioc so OpBox (and inline storage) is destroyed/retired */
        ioc.run();
        SLC_CHECK(handler_ran == 1);
        SLC_CHECK(slot_rec.opbox_state->alive.load(std::memory_order_acquire) == 0);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }

    std::printf("  [ok] test_b1_storage_lifetime\n");
}

/* 2. Astra R3-02 + B2 + F-01: FastOk, Fail, and Pending ALL clear slot on assoc_ex (strand) */
void test_b2_f01_slot_thread_domain() {
    sluice::ByteGate gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
    sluice::ResourceLane lane(reinterpret_cast<slc_lane_t>(uintptr_t{0x1}));
    const std::thread::id init_tid = std::this_thread::get_id();

    for (StubMode mode : {StubMode::FastOk, StubMode::Fail, StubMode::Pending}) {
        g_mock.reset();
        g_mock.mode = mode;
        g_mock.fail_rc = SLC_ERR_OVER_BUDGET;

        asio::io_context ioc;
        auto wg = asio::make_work_guard(ioc);
        auto strand = asio::make_strand(ioc.get_executor());
        std::thread::id strand_tid{};
        std::thread strand_thread([&]() {
            strand_tid = std::this_thread::get_id();
            ioc.run();
        });

        /* 2a. async_acquire across FastOk / Fail / Pending */
        {
            asio::cancellation_signal sig;
            SlotRecord slot_rec;
            slot_rec.underlying = &sig;
            slot_rec.in_domain_fn = [&strand]() { return strand.running_in_this_thread(); };

            std::atomic<int> handler_ran{0};
            std::thread::id handler_tid{};
            auto base_h = asio::bind_executor(strand, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(strand.running_in_this_thread());
                handler_tid = std::this_thread::get_id();
                if (mode == StubMode::Fail) {
                    SLC_CHECK(ec == SLC_ERR_OVER_BUDGET);
                    SLC_CHECK(!lg);
                } else {
                    SLC_CHECK(ec == SLC_OK);
                    SLC_CHECK(static_cast<bool>(lg));
                    lg.reset();
                }
                handler_ran.fetch_add(1, std::memory_order_release);
            });
            CustomSlotHandler<decltype(base_h), RecordingSlot> h{
                std::move(base_h), RecordingSlot{&slot_rec}};
            sluice::asio::async_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, std::move(h));

            std::thread::id l0_tid{};
            if (mode == StubMode::Pending) {
                MockOpRecord* op = g_mock.last_op();
                SLC_CHECK(op != nullptr);
                std::thread l0_thread([op, &l0_tid]() {
                    l0_tid = std::this_thread::get_id();
                    complete_gate_op(op, SLC_OK, 100);
                });
                l0_thread.join();
            }

            while (handler_ran.load(std::memory_order_acquire) == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            SLC_CHECK(handler_tid == strand_tid);
            SLC_CHECK(strand_tid != init_tid);
            {
                std::lock_guard<std::mutex> lk(slot_rec.mu);
                SLC_CHECK(slot_rec.assign_calls == 1);
                SLC_CHECK(slot_rec.assign_tid == init_tid);
                SLC_CHECK(slot_rec.clear_calls == 1);
                SLC_CHECK(slot_rec.clear_tid == strand_tid);
                SLC_CHECK(slot_rec.clear_tid != init_tid);
                if (mode == StubMode::Pending) {
                    SLC_CHECK(slot_rec.clear_tid != l0_tid);
                }
                SLC_CHECK(slot_rec.clear_in_domain);
            }
            if (mode != StubMode::Fail) {
                SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
            }
        }

        /* 2b. async_with_permit across FastOk / Fail / Pending (M3: real leaf_fn invocation on success, 0 on fail) */
        {
            g_mock.reset();
            g_mock.mode = mode;
            g_mock.fail_rc = SLC_ERR_OVER_BUDGET;
            g_mock.fast_leaf_rc = SLC_ERR_TIMEOUT;

            asio::cancellation_signal sig;
            SlotRecord slot_rec;
            slot_rec.underlying = &sig;
            slot_rec.in_domain_fn = [&strand]() { return strand.running_in_this_thread(); };

            std::atomic<int> handler_ran{0};
            std::atomic<int> user_leaf_ran{0};
            std::atomic<uint32_t> seen_permit{0};
            auto base_h = asio::bind_executor(strand, [&](slc_err_t op_ec, slc_err_t leaf_rc) {
                SLC_CHECK(strand.running_in_this_thread());
                if (mode == StubMode::Fail) {
                    SLC_CHECK(op_ec == SLC_ERR_OVER_BUDGET);
                } else {
                    SLC_CHECK(op_ec == SLC_OK);
                    SLC_CHECK(leaf_rc == SLC_ERR_TIMEOUT);
                }
                handler_ran.fetch_add(1, std::memory_order_release);
            });
            CustomSlotHandler<decltype(base_h), RecordingSlot> h{
                std::move(base_h), RecordingSlot{&slot_rec}};
            sluice::asio::async_with_permit(
                lane, nullptr, 1, SLC_LANE_FAST,
                [&user_leaf_ran, &seen_permit](uint32_t pid, void*) noexcept -> slc_err_t {
                    seen_permit.store(pid, std::memory_order_release);
                    user_leaf_ran.fetch_add(1, std::memory_order_release);
                    return SLC_ERR_TIMEOUT;
                },
                std::move(h));

            std::thread::id l0_tid{};
            MockOpRecord* pending_op = nullptr;
            if (mode == StubMode::Pending) {
                pending_op = g_mock.last_op();
                SLC_CHECK(pending_op != nullptr);
                std::thread l0_thread([pending_op, &l0_tid]() {
                    l0_tid = std::this_thread::get_id();
                    complete_lane_op(pending_op, SLC_OK, 7u, nullptr);
                });
                l0_thread.join();
            }

            while (handler_ran.load(std::memory_order_acquire) == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            if (mode == StubMode::Fail) {
                SLC_CHECK(user_leaf_ran.load(std::memory_order_acquire) == 0);
                SLC_CHECK(g_mock.total_leaf_calls.load(std::memory_order_acquire) == 0);
            } else {
                SLC_CHECK(user_leaf_ran.load(std::memory_order_acquire) == 1);
                SLC_CHECK(g_mock.total_leaf_calls.load(std::memory_order_acquire) == 1);
                if (mode == StubMode::Pending) {
                    SLC_CHECK(pending_op->leaf_calls.load(std::memory_order_acquire) == 1);
                    SLC_CHECK(seen_permit.load(std::memory_order_acquire) == 7u);
                }
            }
            {
                std::lock_guard<std::mutex> lk(slot_rec.mu);
                SLC_CHECK(slot_rec.assign_calls == 1);
                SLC_CHECK(slot_rec.clear_calls == 1);
                SLC_CHECK(slot_rec.clear_tid == strand_tid);
                SLC_CHECK(slot_rec.clear_tid != init_tid);
                if (mode == StubMode::Pending) {
                    SLC_CHECK(slot_rec.clear_tid != l0_tid);
                }
                SLC_CHECK(slot_rec.clear_in_domain);
            }
        }

        /* 2c. Pending lane failure path (M3): leaf_calls MUST be 0 when op_ec != SLC_OK */
        if (mode == StubMode::Pending) {
            g_mock.reset();
            std::atomic<int> handler_ran{0};
            std::atomic<int> user_leaf_ran{0};
            sluice::asio::async_with_permit(
                lane, nullptr, 2, SLC_LANE_FAST,
                [&user_leaf_ran](uint32_t, void*) noexcept -> slc_err_t {
                    user_leaf_ran.fetch_add(1, std::memory_order_release);
                    return SLC_ERR_INTERNAL;
                },
                asio::bind_executor(strand, [&](slc_err_t op_ec, slc_err_t leaf_rc) {
                    SLC_CHECK(strand.running_in_this_thread());
                    SLC_CHECK(op_ec == SLC_ERR_CANCELLED);
                    SLC_CHECK(leaf_rc == SLC_OK);
                    handler_ran.fetch_add(1, std::memory_order_release);
                }));
            MockOpRecord* op = g_mock.last_op();
            SLC_CHECK(op != nullptr);
            complete_lane_op(op, SLC_ERR_CANCELLED, 9u, nullptr);
            while (handler_ran.load(std::memory_order_acquire) == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            SLC_CHECK(op->leaf_calls.load(std::memory_order_acquire) == 0);
            SLC_CHECK(user_leaf_ran.load(std::memory_order_acquire) == 0);
            SLC_CHECK(g_mock.total_leaf_calls.load(std::memory_order_acquire) == 0);
        }

        wg.reset();
        strand_thread.join();
    }

    /* Concurrent emit() on strand vs L0 completion on l0_thread (TSan race check) */
    g_mock.reset();
    for (int iter = 0; iter < 50; ++iter) {
        g_mock.reset();
        asio::io_context ci;
        auto cstrand = asio::make_strand(ci.get_executor());
        auto wg = asio::make_work_guard(ci);
        std::thread ct([&]() { ci.run(); });

        asio::cancellation_signal csig;
        std::atomic<int> done{0};
        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_cancellation_slot(
                csig.slot(),
                asio::bind_executor(cstrand, [&](slc_err_t, sluice::LeaseGuard) {
                    done.store(1, std::memory_order_release);
                })));

        MockOpRecord* cop = g_mock.last_op();
        SLC_CHECK(cop != nullptr);

        asio::post(cstrand, [&csig]() {
            csig.emit(asio::cancellation_type::terminal);
        });
        std::thread cl0([cop]() {
            complete_gate_op(cop, SLC_OK, 101);
        });
        cl0.join();

        while (done.load(std::memory_order_acquire) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        wg.reset();
        ct.join();
        SLC_CHECK(cop->cancel_calls.load(std::memory_order_acquire) <= 1);
        SLC_CHECK(g_mock.release_counts[101].load(std::memory_order_acquire) == 1);
    }

    std::printf("  [ok] test_b2_f01_slot_thread_domain\n");
}

/* 3. Astra R3-04 + Fable N-1 + B3 + F-09: empty close rejects new work; in-flight strand & ops drain cleanly */
void test_b3_m7_shutdown_drain() {
    sluice::ByteGate gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
    sluice::ResourceLane lane(reinterpret_cast<slc_lane_t>(uintptr_t{0x1}));

    /* 3a. Astra R3-04 negative control: empty engine (tracked_ops_ == 0) + request_close() rejects all new work */
    {
        sluice::EngineOptions opts;
        opts.compute_threads(1);
        sluice::Engine empty_eng;
        SLC_CHECK(sluice::Engine::create(opts, empty_eng) == SLC_OK);
        SLC_CHECK(empty_eng.request_close() == SLC_OK);

        SLC_CHECK(slc_engine_track_op_begin(empty_eng.native_handle()) == SLC_ERR_ENGINE_CLOSING);
        SLC_CHECK(slc_engine_track_op_clone(empty_eng.native_handle()) == SLC_ERR_ENGINE_CLOSING);

        struct RawCtx {
            std::atomic<int> ran{0};
            std::atomic<int> destroyed{0};
        } raw_ctx;
        auto raw_work = [](uint32_t, void*, void* p) noexcept {
            static_cast<RawCtx*>(p)->ran.fetch_add(1, std::memory_order_release);
        };
        auto raw_dtor = [](void* p) noexcept {
            static_cast<RawCtx*>(p)->destroyed.fetch_add(1, std::memory_order_release);
        };
        SLC_CHECK(slc_engine_post(
            empty_eng.native_handle(),
            static_cast<slc_priority_t>(SLC_PRIO_P0_EGRESS | SLC_PRIO_FLAG_COMPLETION_DRAIN),
            SLC_LANE_FAST, raw_work, &raw_ctx, raw_dtor) == SLC_ERR_ENGINE_CLOSING);
        SLC_CHECK(raw_ctx.ran.load(std::memory_order_acquire) == 0);
        SLC_CHECK(raw_ctx.destroyed.load(std::memory_order_acquire) == 0);

        auto ex = sluice::asio::make_executor(empty_eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        auto tex = asio::require(ex, asio::execution::outstanding_work.tracked);
        SLC_CHECK(asio::query(tex, asio::execution::outstanding_work) ==
                  asio::execution::outstanding_work.untracked);

        std::atomic<int> new_task_ran{0};
        tex.execute([&new_task_ran]() { new_task_ran.fetch_add(1, std::memory_order_release); });
        SLC_CHECK(empty_eng.close(5000) == SLC_OK);
        SLC_CHECK(new_task_ran.load(std::memory_order_acquire) == 0);
    }

    /* 3a-2. Astra R5-01/R5-02/R5-03: closed target rejects synchronously with asio::system_error,
     *       zero L0 gate/lane calls, zero slot.assign calls, zero out-of-domain handler invocations. */
    {
        sluice::EngineOptions opts;
        opts.compute_threads(1);

        auto expect_rejected_acquire = [&](auto&& ex) {
            g_mock.reset();
            g_mock.mode = StubMode::FastOk;
            asio::cancellation_signal sig;
            SlotRecord slot_rec;
            slot_rec.underlying = &sig;
            int acq_hits = 0;
            bool threw = false;
            try {
                auto base_h = asio::bind_executor(ex, [&](slc_err_t, sluice::LeaseGuard) {
                    ++acq_hits;
                });
                CustomSlotHandler<decltype(base_h), RecordingSlot> h{
                    std::move(base_h), RecordingSlot{&slot_rec}};
                sluice::asio::async_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, std::move(h));
            } catch (const asio::system_error& e) {
                threw = true;
                SLC_CHECK(e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                SLC_CHECK(e.code().value() == SLC_ERR_ENGINE_CLOSING);
                SLC_CHECK(e.code().category() == sluice::asio::error_category());
            }
            SLC_CHECK(threw);
            SLC_CHECK(g_mock.acquire_calls.load(std::memory_order_acquire) == 0);
            SLC_CHECK(g_mock.last_op() == nullptr);
            SLC_CHECK(slot_rec.assign_calls == 0);
            SLC_CHECK(slot_rec.clear_calls == 0);
            SLC_CHECK(acq_hits == 0);
        };

        auto expect_rejected_lane = [&](auto&& ex) {
            g_mock.reset();
            g_mock.mode = StubMode::FastOk;
            asio::cancellation_signal sig;
            SlotRecord slot_rec;
            slot_rec.underlying = &sig;
            int lane_hits = 0;
            int leaf_hits = 0;
            bool threw = false;
            try {
                auto base_h = asio::bind_executor(ex, [&](slc_err_t, slc_err_t) {
                    ++lane_hits;
                });
                CustomSlotHandler<decltype(base_h), RecordingSlot> h{
                    std::move(base_h), RecordingSlot{&slot_rec}};
                sluice::asio::async_with_permit(
                    lane, nullptr, 0, SLC_LANE_FAST,
                    [&leaf_hits](uint32_t, void*) noexcept -> slc_err_t {
                        ++leaf_hits;
                        return SLC_OK;
                    },
                    std::move(h));
            } catch (const asio::system_error& e) {
                threw = true;
                SLC_CHECK(e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                SLC_CHECK(e.code().value() == SLC_ERR_ENGINE_CLOSING);
                SLC_CHECK(e.code().category() == sluice::asio::error_category());
            }
            SLC_CHECK(threw);
            SLC_CHECK(g_mock.lane_calls.load(std::memory_order_acquire) == 0);
            SLC_CHECK(g_mock.total_leaf_calls.load(std::memory_order_acquire) == 0);
            SLC_CHECK(leaf_hits == 0);
            SLC_CHECK(g_mock.last_op() == nullptr);
            SLC_CHECK(slot_rec.assign_calls == 0);
            SLC_CHECK(slot_rec.clear_calls == 0);
            SLC_CHECK(lane_hits == 0);
        };

        /* (a) Direct sluice::asio::executor + forwarding adapter ProbeExecutor<sluice::asio::executor> */
        {
            sluice::Engine target;
            SLC_CHECK(sluice::Engine::create(opts, target) == SLC_OK);
            auto target_ex = sluice::asio::make_executor(target, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
            ProbeExecutor<sluice::asio::executor> wrapped(target_ex, nullptr);
            SLC_CHECK(target.request_close() == SLC_OK);

            expect_rejected_acquire(target_ex);
            expect_rejected_acquire(wrapped);
            expect_rejected_lane(wrapped);
            SLC_CHECK(target.close(0) == SLC_OK);
        }

        /* (b) Closed strand<sluice_ex> and ProbeExecutor<strand<sluice_ex>> (R5-02: never invoke handler outside strand) */
        {
            sluice::Engine target_st;
            SLC_CHECK(sluice::Engine::create(opts, target_st) == SLC_OK);
            auto st_ex = asio::make_strand(sluice::asio::make_executor(target_st));
            ProbeExecutor<decltype(st_ex)> wrapped_st(st_ex, nullptr);
            SLC_CHECK(target_st.request_close() == SLC_OK);

            expect_rejected_acquire(st_ex);
            expect_rejected_lane(st_ex);
            expect_rejected_lane(wrapped_st);
            SLC_CHECK(target_st.close(0) == SLC_OK);
        }

        /* (c) Closed any_io_executor(sluice_ex) and nested any_io_executor(strand<any_io_executor(sluice_ex)>) */
        {
            sluice::Engine target_any;
            SLC_CHECK(sluice::Engine::create(opts, target_any) == SLC_OK);
            asio::any_io_executor any_ex(sluice::asio::make_executor(target_any));
            auto nested_st = asio::make_strand(any_ex);
            asio::any_io_executor nested_any(nested_st);
            SLC_CHECK(target_any.request_close() == SLC_OK);

            expect_rejected_acquire(any_ex);
            expect_rejected_acquire(nested_st);
            expect_rejected_acquire(nested_any);
            expect_rejected_lane(nested_any);
            SLC_CHECK(target_any.close(0) == SLC_OK);
        }

        /* (d) R5-03: pre-acquired tracked executor before request_close() MUST still be rejected by begin */
        {
            sluice::Engine target_tracked;
            SLC_CHECK(sluice::Engine::create(opts, target_tracked) == SLC_OK);
            auto ex = sluice::asio::make_executor(target_tracked, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
            auto tex = asio::require(ex, asio::execution::outstanding_work.tracked);
            SLC_CHECK(tex.is_tracked());
            SLC_CHECK(target_tracked.request_close() == SLC_OK);

            expect_rejected_acquire(tex);
            expect_rejected_lane(tex);

            tex = sluice::asio::executor{};
            SLC_CHECK(target_tracked.close(0) == SLC_OK);
        }

        /* (e) Open external any_io_executor(io_context) and ProbeExecutor<io_context> MUST NOT be rejected */
        {
            g_mock.reset();
            g_mock.mode = StubMode::FastOk;
            asio::io_context ext_ioc;
            asio::any_io_executor ext_any(ext_ioc.get_executor());
            ProbeExecutor<asio::io_context::executor_type> ext_probe(ext_ioc.get_executor(), nullptr);

            int ext_acq_hits = 0;
            int ext_lane_hits = 0;
            sluice::asio::async_acquire(
                gate, nullptr, 0, SLC_LANE_FAST, 64,
                asio::bind_executor(ext_any, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                    SLC_CHECK(ec == SLC_OK);
                    SLC_CHECK(static_cast<bool>(lg));
                    ++ext_acq_hits;
                }));
            sluice::asio::async_with_permit(
                lane, nullptr, 1, SLC_LANE_FAST,
                [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
                asio::bind_executor(ext_probe, [&](slc_err_t op_ec, slc_err_t leaf_rc) {
                    SLC_CHECK(op_ec == SLC_OK);
                    SLC_CHECK(leaf_rc == SLC_OK);
                    ++ext_lane_hits;
                }));
            ext_ioc.run();
            SLC_CHECK(g_mock.acquire_calls.load(std::memory_order_acquire) == 1);
            SLC_CHECK(g_mock.lane_calls.load(std::memory_order_acquire) == 1);
            SLC_CHECK(ext_acq_hits == 1);
            SLC_CHECK(ext_lane_hits == 1);
        }
    }

    /* 3b-1. Fable N-1 reproducer: make_strand(sluice_ex) + PENDING op + request_close() + asio::post(st) */
    {
        g_mock.reset();
        sluice::EngineOptions opts;
        opts.compute_threads(2);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        auto ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        auto st = asio::make_strand(ex);
        std::atomic<int> hits{0};
        std::atomic<int> extra_post_hits{0};
        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_executor(st, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(st.running_in_this_thread());
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                hits.fetch_add(1, std::memory_order_release);
            }));
        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);

        SLC_CHECK(eng.request_close() == SLC_OK);
        asio::post(st, [&extra_post_hits]() {
            extra_post_hits.fetch_add(1, std::memory_order_release);
        });
        complete_gate_op(op, SLC_OK, 100);

        SLC_CHECK(eng.close(2000) == SLC_OK);
        SLC_CHECK(hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(extra_post_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }

    /* 3b-2. Fable N-1 reverse-order case: post(st, ...) INSIDE the LAST completion handler executes once */
    {
        g_mock.reset();
        sluice::EngineOptions opts;
        opts.compute_threads(2);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        auto ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        auto st = asio::make_strand(ex);
        std::atomic<int> hits{0};
        std::atomic<int> tail_post_hits{0};
        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_executor(st, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(st.running_in_this_thread());
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                hits.fetch_add(1, std::memory_order_release);
                asio::post(st, [&tail_post_hits]() {
                    SLC_CHECK(tail_post_hits.fetch_add(1, std::memory_order_release) == 0);
                });
            }));
        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);

        SLC_CHECK(eng.request_close() == SLC_OK);
        complete_gate_op(op, SLC_OK, 100);

        SLC_CHECK(eng.close(2000) == SLC_OK);
        SLC_CHECK(hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(tail_post_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* 3b-3. R6-03: request_close() injected deterministically between track_op_begin and
     *       clone_tracked on an UNTRACKED asio::strand<sluice::asio::executor> MUST clone
     *       tracked work from TrackedOpGuard so handler AND tail strand post execute once. */
    {
        g_mock.reset();
        sluice::EngineOptions opts;
        opts.compute_threads(2);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        auto ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        auto st = asio::make_strand(ex);
        static sluice::Engine* s_hook_eng = nullptr;
        s_hook_eng = &eng;
        sluice::asio::detail::test_before_clone_hook().store(
            []() {
                if (s_hook_eng != nullptr) {
                    (void)s_hook_eng->request_close();
                    s_hook_eng = nullptr;
                }
            },
            std::memory_order_release);

        std::atomic<int> hits{0};
        std::atomic<int> tail_post_hits{0};
        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_executor(st, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(st.running_in_this_thread());
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                hits.fetch_add(1, std::memory_order_release);
                asio::post(st, [&tail_post_hits]() {
                    SLC_CHECK(tail_post_hits.fetch_add(1, std::memory_order_release) == 0);
                });
            }));
        sluice::asio::detail::test_before_clone_hook().store(nullptr, std::memory_order_release);

        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);
        complete_gate_op(op, SLC_OK, 100);

        SLC_CHECK(eng.close(2000) == SLC_OK);
        SLC_CHECK(hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(tail_post_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }

    /* 3b-4. W2-BLK-08: any_io_executor{make_strand(any_io_executor{untracked_sluice_ex})}
     *       across request_close() injected between track_op_begin and clone MUST still
     *       clone tracked work, preserve strand identity, and run handler + tail post once. */
    {
        g_mock.reset();
        sluice::EngineOptions opts;
        opts.compute_threads(2);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        auto untracked_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        asio::any_io_executor inner_any(untracked_ex);
        auto nested_strand = asio::make_strand(inner_any);
        asio::any_io_executor outer_any(nested_strand);

        static sluice::Engine* s_hook_eng2 = nullptr;
        static std::atomic<bool> s_hook_fired{false};
        s_hook_eng2 = &eng;
        s_hook_fired.store(false, std::memory_order_release);
        sluice::asio::detail::test_before_clone_hook().store(
            []() {
                if (s_hook_eng2 != nullptr) {
                    (void)s_hook_eng2->request_close();
                    s_hook_eng2 = nullptr;
                    s_hook_fired.store(true, std::memory_order_release);
                }
            },
            std::memory_order_release);

        std::atomic<int> acq_hits{0};
        std::atomic<int> acq_tail_hits{0};
        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_executor(outer_any, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(nested_strand.running_in_this_thread());
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                acq_hits.fetch_add(1, std::memory_order_release);
                asio::post(outer_any, [&acq_tail_hits, &nested_strand]() {
                    SLC_CHECK(nested_strand.running_in_this_thread());
                    SLC_CHECK(acq_tail_hits.fetch_add(1, std::memory_order_release) == 0);
                });
            }));
        sluice::asio::detail::test_before_clone_hook().store(nullptr, std::memory_order_release);
        SLC_CHECK(s_hook_fired.load(std::memory_order_acquire));

        MockOpRecord* op_acq = g_mock.last_op();
        SLC_CHECK(op_acq != nullptr);
        complete_gate_op(op_acq, SLC_OK, 100);

        /* verify_tracked_sluice_work MUST detect untracked erased Sluice executors (while eng is live) */
        SLC_CHECK(eng.native_handle() != nullptr);
        SLC_CHECK(!sluice::asio::detail::verify_tracked_sluice_work(outer_any, eng.native_handle()));
        SLC_CHECK(!sluice::asio::detail::verify_tracked_sluice_work(inner_any, eng.native_handle()));

        SLC_CHECK(eng.close(2000) == SLC_OK);
        SLC_CHECK(acq_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(acq_tail_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }
    {
        /* Also verify async_with_permit on the nested erased strand across request_close() */
        g_mock.reset();
        sluice::EngineOptions opts;
        opts.compute_threads(2);
        sluice::Engine eng2;
        SLC_CHECK(sluice::Engine::create(opts, eng2) == SLC_OK);

        auto untracked_ex2 = sluice::asio::make_executor(eng2, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        asio::any_io_executor inner_any2(untracked_ex2);
        auto nested_strand2 = asio::make_strand(inner_any2);
        asio::any_io_executor outer_any2(nested_strand2);

        static sluice::Engine* s_hook_eng3 = nullptr;
        static std::atomic<bool> s_hook_fired3{false};
        s_hook_eng3 = &eng2;
        s_hook_fired3.store(false, std::memory_order_release);
        sluice::asio::detail::test_before_clone_hook().store(
            []() {
                if (s_hook_eng3 != nullptr) {
                    (void)s_hook_eng3->request_close();
                    s_hook_eng3 = nullptr;
                    s_hook_fired3.store(true, std::memory_order_release);
                }
            },
            std::memory_order_release);

        std::atomic<int> lane_hits{0};
        std::atomic<int> lane_tail_hits{0};
        sluice::asio::async_with_permit(
            lane, nullptr, 1, SLC_LANE_FAST,
            [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
            asio::bind_executor(outer_any2, [&](slc_err_t op_ec, slc_err_t leaf_rc) {
                SLC_CHECK(nested_strand2.running_in_this_thread());
                SLC_CHECK(op_ec == SLC_OK);
                SLC_CHECK(leaf_rc == SLC_OK);
                lane_hits.fetch_add(1, std::memory_order_release);
                asio::post(outer_any2, [&lane_tail_hits, &nested_strand2]() {
                    SLC_CHECK(nested_strand2.running_in_this_thread());
                    SLC_CHECK(lane_tail_hits.fetch_add(1, std::memory_order_release) == 0);
                });
            }));
        sluice::asio::detail::test_before_clone_hook().store(nullptr, std::memory_order_release);
        SLC_CHECK(s_hook_fired3.load(std::memory_order_acquire));

        MockOpRecord* op_lane = g_mock.last_op();
        SLC_CHECK(op_lane != nullptr);
        complete_lane_op(op_lane, SLC_OK, 0u, nullptr);

        SLC_CHECK(eng2.native_handle() != nullptr);
        SLC_CHECK(!sluice::asio::detail::verify_tracked_sluice_work(outer_any2, eng2.native_handle()));
        SLC_CHECK(!sluice::asio::detail::verify_tracked_sluice_work(inner_any2, eng2.native_handle()));

        SLC_CHECK(eng2.close(2000) == SLC_OK);
        SLC_CHECK(lane_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(lane_tail_hits.load(std::memory_order_acquire) == 1);
    }
#endif

    /* 3c. Concurrent destroy() waiting in Phase 1 Quiesce while direct, strand, and any_io_executor drain */
    {
        g_mock.reset();
        sluice::EngineOptions opts;
        opts.compute_threads(2);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        auto strand_ex = asio::make_strand(p1_ex);
        asio::any_io_executor any_ex(p1_ex);

        std::atomic<int> acq_direct_hits{0};
        std::atomic<int> acq_strand_hits{0};
        std::atomic<int> lane_any_hits{0};

        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_executor(p1_ex, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(p1_ex.running_in_this_thread());
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                acq_direct_hits.fetch_add(1, std::memory_order_release);
            }));
        MockOpRecord* op1 = g_mock.last_op();

        sluice::asio::async_acquire(
            gate, nullptr, 1, SLC_LANE_FAST, 64,
            asio::bind_executor(strand_ex, [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(strand_ex.running_in_this_thread());
                SLC_CHECK(p1_ex.running_in_this_thread());
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                acq_strand_hits.fetch_add(1, std::memory_order_release);
            }));
        MockOpRecord* op2 = g_mock.last_op();

        sluice::asio::async_with_permit(
            lane, nullptr, 2, SLC_LANE_FAST,
            [](uint32_t, void*) noexcept -> slc_err_t { return SLC_ERR_TIMEOUT; },
            asio::bind_executor(any_ex, [&](slc_err_t op_ec, slc_err_t leaf_rc) {
                SLC_CHECK(p1_ex.running_in_this_thread());
                SLC_CHECK(op_ec == SLC_OK);
                SLC_CHECK(leaf_rc == SLC_ERR_TIMEOUT);
                lane_any_hits.fetch_add(1, std::memory_order_release);
            }));
        MockOpRecord* op3 = g_mock.last_op();
        SLC_CHECK(op1 && op2 && op3);

        SLC_CHECK(eng.request_close() == SLC_OK);
        SLC_CHECK(eng.close(20) == SLC_ERR_BUSY);
        SLC_CHECK(eng.valid());

        /* Start waiting destroy() on closer thread BEFORE completing accepted ops (R3-04 / R5-05 overlap) */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        const uint64_t wait_enter_before = g_quiesce_wait_enter_count.load(std::memory_order_acquire);
#else
        std::atomic<bool> closer_entered{false};
#endif
        std::atomic<slc_err_t> close_rc{SLC_ERR_INTERNAL};
        std::thread closer_thread([&]() {
#if !defined(SLUICE_ENABLE_TEST_HOOKS)
            closer_entered.store(true, std::memory_order_release);
#endif
            close_rc.store(eng.close(5000), std::memory_order_release);
        });
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        while (g_quiesce_wait_enter_count.load(std::memory_order_acquire) == wait_enter_before) {
            std::this_thread::yield();
        }
#else
        while (!closer_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
#endif

        std::thread l0_thread([op1, op2, op3]() {
            complete_gate_op(op1, SLC_OK, 100);
            complete_gate_op(op2, SLC_OK, 101);
            complete_lane_op(op3, SLC_OK, 3u, nullptr);
        });
        l0_thread.join();
        closer_thread.join();

        SLC_CHECK(close_rc.load(std::memory_order_acquire) == SLC_OK);
        SLC_CHECK(acq_direct_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(acq_strand_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(lane_any_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
        SLC_CHECK(g_mock.release_counts[101].load(std::memory_order_acquire) == 1);
    }

    std::printf("  [ok] test_b3_m7_shutdown_drain\n");
}

/* 4. Astra B4 + F-02 + M2 + S-3: Lease zero-leak & exception safety */
void test_b4_f02_m2_lease_and_exceptions() {
    sluice::ByteGate gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));

    /* 4a. Fast-path SLC_OK + normal io_context::run() => 1 release */
    {
        g_mock.reset();
        g_mock.mode = StubMode::FastOk;
        asio::io_context ioc;
        int ran = 0;
        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_executor(ioc.get_executor(), [&](slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(lg.token() == 100);
                ++ran;
            }));
        ioc.run();
        SLC_CHECK(ran == 1);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }

    /* 4b. Fast-path SLC_OK + io_context destroyed WITHOUT run() => 1 release */
    {
        g_mock.reset();
        g_mock.mode = StubMode::FastOk;
        int ran = 0;
        {
            asio::io_context ioc;
            sluice::asio::async_acquire(
                gate, nullptr, 0, SLC_LANE_FAST, 64,
                asio::bind_executor(ioc.get_executor(), [&](slc_err_t, sluice::LeaseGuard) {
                    ++ran;
                }));
            SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 0);
        }
        SLC_CHECK(ran == 0);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }

    /* 4c. Async PENDING + long-lived cancellation_signal + unrun io_context destroyed =>
     *     lease returned once, handler shared_ptr freed, no UAF/cycle BEFORE signal dies (R3-03 / N-2) */
    {
        g_mock.reset();
        asio::cancellation_signal long_lived_sig; /* MUST outlive all assertions below */
        int ran = 0;
        auto session = std::make_shared<int>(42);
        std::weak_ptr<int> weak_session = session;
        {
            asio::io_context ioc;
            sluice::asio::async_acquire(
                gate, nullptr, 0, SLC_LANE_FAST, 64,
                asio::bind_cancellation_slot(
                    long_lived_sig.slot(),
                    asio::bind_executor(ioc.get_executor(),
                        [&, s = session](slc_err_t, sluice::LeaseGuard) {
                            (void)s;
                            ++ran;
                        })));
            session.reset();
            SLC_CHECK(!weak_session.expired());
            MockOpRecord* op = g_mock.last_op();
            SLC_CHECK(op != nullptr);
            complete_gate_op(op, SLC_OK, 100);
            SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 0);
        }
        /* Even while long_lived_sig is STILL alive: handler & lease MUST already be released */
        SLC_CHECK(ran == 0);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
        SLC_CHECK(weak_session.expired());
    }

    /* 4d-1. post throws std::bad_alloc WITHOUT slot => OpBox & assoc_ex freed, 1 release (R3-01) */
    {
        g_mock.reset();
        asio::io_context ioc;
        auto armed_throw = std::make_shared<std::atomic<bool>>(false);
        auto ex_state = std::make_shared<LifetimeState>();
        SlotRecord slot_rec;
        slot_rec.underlying = nullptr;
        slot_rec.opbox_state = std::make_shared<LifetimeState>();

        int ran = 0;
        {
            ProbeExecutor<asio::io_context::executor_type> pex(
                ioc.get_executor(), std::make_shared<LifetimeProbe>(ex_state), armed_throw);
            auto base_h = asio::bind_executor(pex, [&](slc_err_t, sluice::LeaseGuard) { ++ran; });
            CustomSlotHandler<decltype(base_h), RecordingSlot> h{
                std::move(base_h), RecordingSlot{&slot_rec}};
            sluice::asio::async_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, std::move(h));
        }

        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);

        armed_throw->store(true, std::memory_order_release);
        complete_gate_op(op, SLC_OK, 100);
        armed_throw->store(false, std::memory_order_release);

        SLC_CHECK(ran == 0);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
        SLC_CHECK(ex_state->alive.load(std::memory_order_acquire) == 0);
        SLC_CHECK(slot_rec.opbox_state->alive.load(std::memory_order_acquire) == 0);
        SLC_CHECK(slot_rec.opbox_state->destroyed_seq.load(std::memory_order_acquire) > 0);
    }

    /* 4d-2. post throws std::bad_alloc WITH two independent long-lived cancellation_signals on sluice::Engine =>
     *       lease returned once, handler & leaf shared_ptr freed, tracked_ops_ == 0 (R3-03 / N-2 / M2) */
    {
        g_mock.reset();
        asio::cancellation_signal long_lived_sig_acq;  /* MUST outlive all assertions below */
        asio::cancellation_signal long_lived_sig_lane; /* Independent slot for lane (no single-slot reuse) */
        sluice::ResourceLane lane(reinterpret_cast<slc_lane_t>(uintptr_t{0x1}));

        sluice::EngineOptions opts;
        opts.compute_threads(1);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        auto armed_throw = std::make_shared<std::atomic<bool>>(false);
        auto ex_state = std::make_shared<LifetimeState>();
        auto session_acq = std::make_shared<int>(1);
        auto session_lane_h = std::make_shared<int>(2);
        auto session_lane_leaf = std::make_shared<int>(3);
        std::weak_ptr<int> weak_acq = session_acq;
        std::weak_ptr<int> weak_lane_h = session_lane_h;
        std::weak_ptr<int> weak_lane_leaf = session_lane_leaf;
        int ran = 0;

        {
            ProbeExecutor<sluice::asio::executor> pex(
                sluice::asio::make_executor(eng), std::make_shared<LifetimeProbe>(ex_state), armed_throw);
            sluice::asio::async_acquire(
                gate, nullptr, 0, SLC_LANE_FAST, 64,
                asio::bind_cancellation_slot(
                    long_lived_sig_acq.slot(),
                    asio::bind_executor(pex, [&, s = session_acq](slc_err_t, sluice::LeaseGuard) {
                        (void)s;
                        ++ran;
                    })));
            sluice::asio::async_with_permit(
                lane, nullptr, 1, SLC_LANE_FAST,
                [s = session_lane_leaf](uint32_t, void*) noexcept -> slc_err_t {
                    (void)s;
                    return SLC_OK;
                },
                asio::bind_cancellation_slot(
                    long_lived_sig_lane.slot(),
                    asio::bind_executor(pex, [&, s = session_lane_h](slc_err_t, slc_err_t) {
                        (void)s;
                        ++ran;
                    })));
        }
        session_acq.reset();
        session_lane_h.reset();
        session_lane_leaf.reset();
        SLC_CHECK(!weak_acq.expired());
        SLC_CHECK(!weak_lane_h.expired());
        SLC_CHECK(!weak_lane_leaf.expired());
        SLC_CHECK(g_mock.ops.size() == 2);

        MockOpRecord* op_acq = g_mock.ops[0].get();
        MockOpRecord* op_lane = g_mock.ops[1].get();

        armed_throw->store(true, std::memory_order_release);
        complete_gate_op(op_acq, SLC_OK, 100);
        complete_lane_op(op_lane, SLC_OK, 1u, nullptr);
        armed_throw->store(false, std::memory_order_release);

        /* Assert BEFORE long_lived_sig_* are destroyed! */
        SLC_CHECK(ran == 0);
        SLC_CHECK(op_lane->leaf_calls.load(std::memory_order_acquire) == 1);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
        SLC_CHECK(weak_acq.expired());
        SLC_CHECK(weak_lane_h.expired());
        SLC_CHECK(weak_lane_leaf.expired());
        SLC_CHECK(ex_state->alive.load(std::memory_order_acquire) == 0);
        SLC_CHECK(eng.close(0) == SLC_OK);
    }

    /* 4e. slot.assign throws before L0 call => OpBox cleaned up with zero leaked references */
    {
        g_mock.reset();
        asio::io_context ioc;
        auto state = std::make_shared<LifetimeState>();

        bool threw = false;
        try {
            ProbeExecutor<asio::io_context::executor_type> pex(
                ioc.get_executor(), std::make_shared<LifetimeProbe>(state));
            auto base_h = asio::bind_executor(pex, [](slc_err_t, sluice::LeaseGuard) {});
            CustomSlotHandler<decltype(base_h), ThrowingSlot> h{std::move(base_h), ThrowingSlot{}};
            sluice::asio::async_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, std::move(h));
        } catch (const std::runtime_error&) {
            threw = true;
        }
        SLC_CHECK(threw);
        SLC_CHECK(g_mock.last_op() == nullptr);
        SLC_CHECK(state->alive.load(std::memory_order_acquire) == 0);
    }

    /* 4f. Astra M1: Handler whose move constructor throws std::bad_alloc AFTER pending initiation
     *     completes MUST NOT call std::terminate() and MUST leak zero sessions/leases/work. */
    {
        struct ThrowingMoveHandler {
            using executor_type = asio::io_context::executor_type;
            executor_type ex;
            std::shared_ptr<std::atomic<bool>> throw_on_move;
            std::shared_ptr<int> session;
            int* ran_ptr = nullptr;

            ThrowingMoveHandler(executor_type e,
                                std::shared_ptr<std::atomic<bool>> arm,
                                std::shared_ptr<int> s,
                                int* r) noexcept
                : ex(std::move(e)),
                  throw_on_move(std::move(arm)),
                  session(std::move(s)),
                  ran_ptr(r) {}

            ThrowingMoveHandler(const ThrowingMoveHandler& other)
                : ex(other.ex),
                  throw_on_move(other.throw_on_move),
                  session(other.session),
                  ran_ptr(other.ran_ptr) {
                if (throw_on_move && throw_on_move->load(std::memory_order_acquire)) {
                    throw std::bad_alloc();
                }
            }

            ThrowingMoveHandler(ThrowingMoveHandler&& other)
                : ex(std::move(other.ex)),
                  throw_on_move(std::move(other.throw_on_move)),
                  session(std::move(other.session)),
                  ran_ptr(other.ran_ptr) {
                if (this->throw_on_move && this->throw_on_move->load(std::memory_order_acquire)) {
                    throw std::bad_alloc();
                }
            }

            executor_type get_executor() const noexcept { return ex; }

            void operator()(slc_err_t ec, sluice::LeaseGuard lg) noexcept {
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                ++(*ran_ptr);
            }
        };

        g_mock.reset();
        asio::io_context ioc;
        asio::cancellation_signal long_lived_sig;
        auto throw_on_move = std::make_shared<std::atomic<bool>>(false);
        auto session = std::make_shared<int>(77);
        std::weak_ptr<int> weak_session = session;
        int ran = 0;

        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_cancellation_slot(
                long_lived_sig.slot(),
                ThrowingMoveHandler(ioc.get_executor(), throw_on_move, session, &ran)));
        session.reset();
        SLC_CHECK(!weak_session.expired());

        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);

        /* Arm throwing move constructor ONLY after pending op was accepted */
        throw_on_move->store(true, std::memory_order_release);
        complete_gate_op(op, SLC_OK, 100);
        ioc.run();
        throw_on_move->store(false, std::memory_order_release);

        SLC_CHECK(ran == 1);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
        SLC_CHECK(weak_session.expired());
    }

    std::printf("  [ok] test_b4_f02_m2_lease_and_exceptions\n");
}

/* 5. Astra M1 + F-03 + MINOR: Cancellation handshake & counting allocator */
void test_m1_f03_cancel_handshake_and_allocator() {
    sluice::ByteGate gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));

    /* 5a. cancellation_type::none MUST NOT trigger slc_op_cancel */
    {
        g_mock.reset();
        asio::io_context ioc;
        asio::cancellation_signal sig;
        int ran = 0;
        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_cancellation_slot(
                sig.slot(),
                asio::bind_executor(ioc.get_executor(), [&](slc_err_t ec, sluice::LeaseGuard) {
                    SLC_CHECK(ec == SLC_OK);
                    ++ran;
                })));
        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);

        sig.emit(asio::cancellation_type::none);
        SLC_CHECK(op->cancel_calls.load(std::memory_order_acquire) == 0);

        complete_gate_op(op, SLC_OK, 100);
        ioc.run();
        SLC_CHECK(ran == 1);
        SLC_CHECK(op->cancel_calls.load(std::memory_order_acquire) == 0);
        SLC_CHECK(g_mock.release_counts[100].load(std::memory_order_acquire) == 1);
    }

    /* 5b. Early cancel during initiation (Init -> CancelRequested -> Cancelled) */
    {
        g_mock.reset();
        asio::io_context ioc;
        asio::cancellation_signal sig;
        g_mock.invoke_cancel_during_init = true;
        g_mock.init_cancel_sig = &sig;

        int ran = 0;
        sluice::asio::async_acquire(
            gate, nullptr, 0, SLC_LANE_FAST, 64,
            asio::bind_cancellation_slot(
                sig.slot(),
                asio::bind_executor(ioc.get_executor(), [&](slc_err_t ec, sluice::LeaseGuard) {
                    SLC_CHECK(ec == SLC_ERR_CANCELLED);
                    ++ran;
                })));
        MockOpRecord* op = g_mock.last_op();
        SLC_CHECK(op != nullptr);
        SLC_CHECK(op->cancel_calls.load(std::memory_order_acquire) == 1);

        /* Second emit must still result in total cancel_calls == 1 */
        sig.emit(asio::cancellation_type::terminal);
        SLC_CHECK(op->cancel_calls.load(std::memory_order_acquire) == 1);

        complete_gate_op(op, SLC_ERR_CANCELLED, 0);
        ioc.run();
        SLC_CHECK(ran == 1);
        SLC_CHECK(op->cancel_calls.load(std::memory_order_acquire) == 1);
    }

    /* 5c. Counting allocator + Failing allocator on basic_executor::execute + lvalue preservation (R3-09 / m-2) */
    {
        sluice::EngineOptions opts;
        opts.compute_threads(1);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        AllocStats stats;
        CountingAllocator<int> ca(&stats);
        auto ex_base = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        auto ex_alloc = asio::require(ex_base, asio::execution::allocator(ca));
        auto ex_alloc_pref = asio::prefer(ex_base, asio::execution::allocator(ca));
        SLC_CHECK(ex_alloc == ex_alloc_pref);

        std::atomic<int> hits{0};
        ex_alloc.execute([&hits]() {
            hits.fetch_add(1, std::memory_order_release);
        });
        SLC_CHECK(eng.close(5000) == SLC_OK);
        SLC_CHECK(hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(stats.allocs.load(std::memory_order_acquire) >= 1);
        SLC_CHECK(stats.deallocs.load(std::memory_order_acquire) ==
                  stats.allocs.load(std::memory_order_acquire));

        /* R3-09(1): empty executor does not consume named lvalue callable */
        auto sp_empty = std::make_shared<int>(7);
        auto empty_fn = [sp_empty]() { (void)sp_empty; };
        sluice::asio::executor empty_ex;
        empty_ex.execute(empty_fn);
        SLC_CHECK(sp_empty.use_count() == 2);

        /* R3-09(2): ThrowingAllocator on basic_executor::execute propagates bad_alloc without consuming lvalue */
        auto armed = std::make_shared<std::atomic<bool>>(true);
        ThrowingAllocator<int> ta(armed);
        sluice::Engine eng_throw;
        SLC_CHECK(sluice::Engine::create(opts, eng_throw) == SLC_OK);
        auto ex_throw = asio::require(sluice::asio::make_executor(eng_throw), asio::execution::allocator(ta));
        auto sp_throw = std::make_shared<int>(9);
        auto throw_fn = [sp_throw]() { (void)sp_throw; };
        bool caught_bad_alloc = false;
        try {
            ex_throw.execute(throw_fn);
        } catch (const std::bad_alloc&) {
            caught_bad_alloc = true;
        }
        SLC_CHECK(caught_bad_alloc);
        SLC_CHECK(sp_throw.use_count() == 2);

        /* R3-09(3): L0 rejection after closing destroys TaskBox synchronously via rebound allocator */
        AllocStats reject_stats;
        CountingAllocator<int> ca_rej(&reject_stats);
        auto ex_rej = asio::require(sluice::asio::make_executor(eng_throw), asio::execution::allocator(ca_rej));
        SLC_CHECK(eng_throw.request_close() == SLC_OK);
        auto sp_rej = std::make_shared<int>(11);
        std::weak_ptr<int> weak_rej = sp_rej;
        ex_rej.execute([s = std::move(sp_rej)]() { (void)s; });
        SLC_CHECK(weak_rej.expired());
        SLC_CHECK(reject_stats.allocs.load(std::memory_order_acquire) == 1);
        SLC_CHECK(reject_stats.deallocs.load(std::memory_order_acquire) == 1);
        SLC_CHECK(eng_throw.close(5000) == SLC_OK);
    }

    /* 5d. Fable m-2: lvalue completion handlers passed to async_acquire / async_with_permit are copied */
    {
        g_mock.reset();
        g_mock.mode = StubMode::FastOk;
        asio::io_context ioc;
        sluice::ResourceLane lane(reinterpret_cast<slc_lane_t>(uintptr_t{0x1}));

        struct LvalAcquireHandler {
            using executor_type = asio::io_context::executor_type;
            executor_type ex;
            std::shared_ptr<int> sp;
            executor_type get_executor() const noexcept { return ex; }
            void operator()(slc_err_t ec, sluice::LeaseGuard lg) const {
                SLC_CHECK(ec == SLC_OK);
                SLC_CHECK(static_cast<bool>(lg));
                SLC_CHECK(sp != nullptr);
            }
        };

        auto sp_acq = std::make_shared<int>(21);
        LvalAcquireHandler lval_acq{ioc.get_executor(), sp_acq};
        sluice::asio::async_acquire(gate, nullptr, 0, SLC_LANE_FAST, 64, lval_acq);
        SLC_CHECK(sp_acq.use_count() == 3);

        auto sp_lane = std::make_shared<int>(22);
        const auto const_lval_lane = asio::bind_executor(ioc.get_executor(),
            [sp_lane](slc_err_t op_ec, slc_err_t leaf_rc) {
                SLC_CHECK(op_ec == SLC_OK);
                SLC_CHECK(leaf_rc == SLC_OK);
                SLC_CHECK(sp_lane != nullptr);
            });
        sluice::asio::async_with_permit(
            lane, nullptr, 1, SLC_LANE_FAST,
            [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
            const_lval_lane);
        SLC_CHECK(sp_lane.use_count() == 3);

        ioc.run();
        SLC_CHECK(sp_acq.use_count() == 2);
        SLC_CHECK(sp_lane.use_count() == 2);
    }

    /* 5e. R3-07 + Fable N-3: Exercise all 5 L1 RAII destructors cleanly under -UNDEBUG */
    {
        const int g_before = g_gate_destroy_calls.load(std::memory_order_acquire);
        const int l_before = g_lane_destroy_calls.load(std::memory_order_acquire);
        const int c_before = g_committer_destroy_calls.load(std::memory_order_acquire);
        {
            sluice::EngineOptions opts;
            opts.compute_threads(1);
            sluice::Engine ra_eng;
            SLC_CHECK(sluice::Engine::create(opts, ra_eng) == SLC_OK);
            sluice::TaskGroup ra_grp;
            SLC_CHECK(sluice::TaskGroup::create(ra_eng, SLC_LANE_FAST, 0, ra_grp) == SLC_OK);
            SLC_CHECK(ra_grp.seal() == SLC_OK);
            SLC_CHECK(ra_grp.wait_sync() == SLC_OK);
            sluice::ByteGate ra_gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
            sluice::ResourceLane ra_lane(reinterpret_cast<slc_lane_t>(uintptr_t{0x1}));
            sluice::OrderedCommitter ra_comm(reinterpret_cast<slc_committer_t>(uintptr_t{0x1}));
        }
        SLC_CHECK(g_gate_destroy_calls.load(std::memory_order_acquire) == g_before + 1);
        SLC_CHECK(g_lane_destroy_calls.load(std::memory_order_acquire) == l_before + 1);
        SLC_CHECK(g_committer_destroy_calls.load(std::memory_order_acquire) == c_before + 1);
    }

    std::printf("  [ok] test_m1_f03_cancel_handshake_and_allocator\n");
}

} // namespace

int main() {
    std::printf("Running test_asio_l2_contract...\n");
    test_b1_storage_lifetime();
    test_b2_f01_slot_thread_domain();
    test_b3_m7_shutdown_drain();
    test_b4_f02_m2_lease_and_exceptions();
    test_m1_f03_cancel_handshake_and_allocator();
    std::printf("test_asio_l2_contract passed\n");
    return 0;
}
