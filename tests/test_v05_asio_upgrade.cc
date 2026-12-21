// v0.5.0 Wave B comprehensive unit, lifetime, allocator, and negative-control suite
// (C++17 & C++20, shared across real Standalone Asio and clean-room tests/asio_mock).
#include <sluice/asio.hpp>
#include <sluice/cxx.hpp>

#include <asio/any_io_executor.hpp>
#include <asio/bind_allocator.hpp>
#include <asio/bind_cancellation_slot.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/deferred.hpp>
#include <asio/io_context.hpp>
#include <asio/strand.hpp>
#include <asio/use_future.hpp>
#if (defined(SLUICE_REQUIRE_CO_AWAIT) || (defined(__cplusplus) && __cplusplus >= 202002L)) && \
    !defined(ASIO_HAS_CO_AWAIT)
#  error "C++20 test_v05_asio_upgrade build requires ASIO_HAS_CO_AWAIT"
#endif
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/as_tuple.hpp>
#  include <asio/co_spawn.hpp>
#  if !defined(SLUICE_INTERNAL_ASIO_MOCK)
#    include <asio/detached.hpp>
#  endif
#  include <asio/redirect_error.hpp>
#  include <asio/use_awaitable.hpp>
#endif

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#define U_CHECK(cond)                                                            \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "test_v05_asio_upgrade FAILED at %d: %s\n",     \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

using namespace sluice::cxx;

// ---------------------------------------------------------------------------
// 1. Fixed-slot thread-safe recycling pool for associated_allocator (B#3 / M5)
// ---------------------------------------------------------------------------
template <std::size_t NumSlots, std::size_t SlotBytes = 1024u>
struct RecyclingPool {
    struct alignas(std::max_align_t) Slot {
        unsigned char buf[SlotBytes];
        std::atomic<bool> in_use{false};
    };

    std::array<Slot, NumSlots> slots{};
    std::atomic<std::size_t> live_blocks{0u};
    std::atomic<std::size_t> peak_live_blocks{0u};
    std::atomic<std::size_t> upstream_fallbacks{0u};

    void* alloc(std::size_t bytes, std::size_t align) {
        if (bytes <= SlotBytes && align <= alignof(std::max_align_t)) {
            for (std::size_t i = 0u; i < NumSlots; ++i) {
                bool exp = false;
                if (slots[i].in_use.compare_exchange_strong(exp, true, std::memory_order_acq_rel)) {
                    const std::size_t cur = live_blocks.fetch_add(1u, std::memory_order_acq_rel) + 1u;
                    std::size_t pk = peak_live_blocks.load(std::memory_order_relaxed);
                    while (cur > pk && !peak_live_blocks.compare_exchange_weak(pk, cur, std::memory_order_relaxed)) {}
                    return slots[i].buf;
                }
            }
        }
        upstream_fallbacks.fetch_add(1u, std::memory_order_relaxed);
        return ::operator new(bytes, std::align_val_t{align});
    }

    void dealloc(void* p, std::size_t /*bytes*/, std::size_t align) noexcept {
        for (std::size_t i = 0u; i < NumSlots; ++i) {
            if (p == static_cast<void*>(slots[i].buf)) {
                slots[i].in_use.store(false, std::memory_order_release);
                live_blocks.fetch_sub(1u, std::memory_order_acq_rel);
                return;
            }
        }
        ::operator delete(p, std::align_val_t{align});
    }
};

template <typename T, std::size_t NumSlots, std::size_t SlotBytes = 1024u>
struct PoolAlloc {
    using value_type = T;
    template <typename U>
    struct rebind {
        using other = PoolAlloc<U, NumSlots, SlotBytes>;
    };
    RecyclingPool<NumSlots, SlotBytes>* pool = nullptr;

    PoolAlloc() noexcept = default;
    explicit PoolAlloc(RecyclingPool<NumSlots, SlotBytes>* p) noexcept : pool(p) {}
    template <typename U>
    PoolAlloc(const PoolAlloc<U, NumSlots, SlotBytes>& o) noexcept : pool(o.pool) {}

    T* allocate(std::size_t n) {
        return static_cast<T*>(pool->alloc(n * sizeof(T), alignof(T)));
    }
    void deallocate(T* p, std::size_t n) noexcept {
        pool->dealloc(p, n * sizeof(T), alignof(T));
    }
    template <typename U>
    bool operator==(const PoolAlloc<U, NumSlots, SlotBytes>& o) const noexcept { return pool == o.pool; }
    template <typename U>
    bool operator!=(const PoolAlloc<U, NumSlots, SlotBytes>& o) const noexcept { return pool != o.pool; }
};

// ---------------------------------------------------------------------------
// 2. B#1 Session PMR destruction order & static allocator negative controls
// ---------------------------------------------------------------------------
struct SessionSeqTracker {
    std::atomic<uint64_t> seq{1u};
    std::atomic<uint64_t> dealloc_seq{0u};
    std::atomic<uint64_t> pool_dtor_seq{0u};
};

struct SessionOwnedPool {
    SessionSeqTracker* tr = nullptr;
    explicit SessionOwnedPool(SessionSeqTracker* t) noexcept : tr(t) {}
    ~SessionOwnedPool() noexcept {
        tr->pool_dtor_seq.store(tr->seq.fetch_add(1u, std::memory_order_acq_rel), std::memory_order_release);
    }
};

template <typename T>
struct SessionTrackingAlloc {
    using value_type = T;
    SessionSeqTracker* tr = nullptr;

    SessionTrackingAlloc() noexcept = default;
    explicit SessionTrackingAlloc(SessionSeqTracker* t) noexcept : tr(t) {}
    template <typename U>
    SessionTrackingAlloc(const SessionTrackingAlloc<U>& o) noexcept : tr(o.tr) {}

    T* allocate(std::size_t n) {
        return static_cast<T*>(::operator new(n * sizeof(T), std::align_val_t{alignof(T)}));
    }
    void deallocate(T* p, std::size_t) noexcept {
        if (tr != nullptr) {
            tr->dealloc_seq.store(tr->seq.fetch_add(1u, std::memory_order_acq_rel), std::memory_order_release);
        }
        ::operator delete(p, std::align_val_t{alignof(T)});
    }
    template <typename U>
    bool operator==(const SessionTrackingAlloc<U>& o) const noexcept { return tr == o.tr; }
    template <typename U>
    bool operator!=(const SessionTrackingAlloc<U>& o) const noexcept { return tr != o.tr; }
};

// R4 MAJOR #6 static negative control 1: const lvalue conversion is noexcept(true), non-const is noexcept(false).
template <typename T>
struct SplitConstLvalueConvertAlloc {
    using value_type = T;
    SplitConstLvalueConvertAlloc() noexcept = default;
    SplitConstLvalueConvertAlloc(const SplitConstLvalueConvertAlloc&) noexcept = default;
    SplitConstLvalueConvertAlloc(SplitConstLvalueConvertAlloc&&) noexcept = default;
    template <typename U>
    SplitConstLvalueConvertAlloc(const SplitConstLvalueConvertAlloc<U>&) noexcept {}
    template <typename U>
    SplitConstLvalueConvertAlloc(SplitConstLvalueConvertAlloc<U>&) noexcept(false) {}

    T* allocate(std::size_t n) { return std::allocator<T>{}.allocate(n); }
    void deallocate(T* p, std::size_t n) noexcept { std::allocator<T>{}.deallocate(p, n); }
    template <typename U>
    bool operator==(const SplitConstLvalueConvertAlloc<U>&) const noexcept { return true; }
    template <typename U>
    bool operator!=(const SplitConstLvalueConvertAlloc<U>&) const noexcept { return false; }
};

// R4 MAJOR #6 + v0.5.1: fancy pointer allocator -> PayloadOwner uses HandlerAlloc via
// to_raw_address, while Asio internal post closure falls back to std::allocator<void>.
template <typename T>
struct FancyPtr {
    T* raw = nullptr;
    using element_type = T;
    using difference_type = std::ptrdiff_t;
    using value_type = T;
    using pointer = FancyPtr;
    using reference = T&;
    using iterator_category = std::random_access_iterator_tag;
    FancyPtr() noexcept = default;
    explicit FancyPtr(T* p) noexcept : raw(p) {}
    T& operator*() const noexcept { return *raw; }
    T* operator->() const noexcept { return raw; }
    explicit operator bool() const noexcept { return raw != nullptr; }
    static FancyPtr pointer_to(T& r) noexcept { return FancyPtr(&r); }
};

template <typename T>
struct FancyPointerAlloc {
    using value_type = T;
    using pointer = FancyPtr<T>;
    std::atomic<uint64_t>* alloc_cnt = nullptr;
    std::atomic<uint64_t>* dealloc_cnt = nullptr;

    FancyPointerAlloc() noexcept = default;
    FancyPointerAlloc(std::atomic<uint64_t>* a, std::atomic<uint64_t>* d) noexcept
        : alloc_cnt(a), dealloc_cnt(d) {}
    template <typename U>
    FancyPointerAlloc(const FancyPointerAlloc<U>& o) noexcept
        : alloc_cnt(o.alloc_cnt), dealloc_cnt(o.dealloc_cnt) {}
    pointer allocate(std::size_t n) {
        if (alloc_cnt != nullptr) {
            alloc_cnt->fetch_add(1u, std::memory_order_relaxed);
        }
        return pointer(std::allocator<T>{}.allocate(n));
    }
    void deallocate(pointer p, std::size_t n) noexcept {
        if (dealloc_cnt != nullptr) {
            dealloc_cnt->fetch_add(1u, std::memory_order_relaxed);
        }
        std::allocator<T>{}.deallocate(p.raw, n);
    }
    template <typename U>
    bool operator==(const FancyPointerAlloc<U>& o) const noexcept {
        return alloc_cnt == o.alloc_cnt && dealloc_cnt == o.dealloc_cnt;
    }
    template <typename U>
    bool operator!=(const FancyPointerAlloc<U>& o) const noexcept {
        return !(*this == o);
    }
};

// ThrowingPayloadRebindAlloc: rebind copy constructor is noexcept(false) -> must fall back to global storage.
template <typename T>
struct ThrowingPayloadRebindAlloc {
    using value_type = T;
    ThrowingPayloadRebindAlloc() noexcept = default;
    ThrowingPayloadRebindAlloc(const ThrowingPayloadRebindAlloc&) noexcept = default;
    ThrowingPayloadRebindAlloc(ThrowingPayloadRebindAlloc&&) noexcept = default;
    template <typename U>
    ThrowingPayloadRebindAlloc(const ThrowingPayloadRebindAlloc<U>&) noexcept(false) {}

    T* allocate(std::size_t n) { return std::allocator<T>{}.allocate(n); }
    void deallocate(T* p, std::size_t n) noexcept { std::allocator<T>{}.deallocate(p, n); }
    template <typename U>
    bool operator==(const ThrowingPayloadRebindAlloc<U>&) const noexcept { return true; }
    template <typename U>
    bool operator!=(const ThrowingPayloadRebindAlloc<U>&) const noexcept { return false; }
};

// Static checks for PayloadOwner::kUseAssocAlloc (R4 MAJOR #6 & R3 Part B #1)
struct DummyHandler {
    void operator()(std::error_code, Lease) noexcept {}
};
static_assert(
    sluice::asio::detail::PayloadOwner<
        DummyHandler, ::asio::io_context::executor_type,
        SplitConstLvalueConvertAlloc<char>>::kUseAssocAlloc == true,
    "SplitConstLvalueConvertAlloc must qualify for kUseAssocAlloc and use std::as_const");
static_assert(
    sluice::asio::detail::PayloadOwner<
        DummyHandler, ::asio::io_context::executor_type,
        FancyPointerAlloc<char>>::kUseAssocAlloc == true,
    "FancyPointerAlloc with nothrow FancyPtr must enable kUseAssocAlloc");
static_assert(
    sluice::asio::detail::PayloadOwner<
        DummyHandler, ::asio::io_context::executor_type,
        ThrowingPayloadRebindAlloc<char>>::kUseAssocAlloc == false,
    "ThrowingPayloadRebindAlloc must fall back to global storage (!kUseAssocAlloc)");

// ---------------------------------------------------------------------------
// 3. R4 MAJOR #7: RvalueThrowingTrackedEx & ThrowingMoveEx + OneShot static_asserts
// ---------------------------------------------------------------------------
struct ThrowingMoveEx {
    ::asio::io_context::executor_type inner;
    ThrowingMoveEx() = delete;
    explicit ThrowingMoveEx(::asio::io_context::executor_type e) noexcept : inner(e) {}
    ThrowingMoveEx(const ThrowingMoveEx& o) noexcept(false) : inner(o.inner) {}
    ThrowingMoveEx(ThrowingMoveEx&& o) noexcept(false) : inner(o.inner) {}
    ThrowingMoveEx& operator=(const ThrowingMoveEx&) = default;
    ThrowingMoveEx& operator=(ThrowingMoveEx&&) = default;

    template <typename F>
    void execute(F&& f) const { inner.execute(std::forward<F>(f)); }
    bool operator==(const ThrowingMoveEx& b) const noexcept { return inner == b.inner; }
    bool operator!=(const ThrowingMoveEx& b) const noexcept { return inner != b.inner; }
};

// FinalEx itself AND lvalue prefer(ex, tracked) are nothrow-movable,
// ONLY rvalue prefer(std::move(ex), tracked) returns ThrowingMoveEx!
struct RvalueThrowingTrackedEx {
    ::asio::io_context::executor_type inner;
    RvalueThrowingTrackedEx() = delete;
    explicit RvalueThrowingTrackedEx(::asio::io_context::executor_type e) noexcept : inner(e) {}
    RvalueThrowingTrackedEx(const RvalueThrowingTrackedEx&) noexcept = default;
    RvalueThrowingTrackedEx(RvalueThrowingTrackedEx&&) noexcept = default;
    RvalueThrowingTrackedEx& operator=(const RvalueThrowingTrackedEx&) noexcept = default;
    RvalueThrowingTrackedEx& operator=(RvalueThrowingTrackedEx&&) noexcept = default;

    RvalueThrowingTrackedEx prefer(::asio::execution::outstanding_work_t::tracked_t) const & noexcept {
        return *this;
    }
    ThrowingMoveEx prefer(::asio::execution::outstanding_work_t::tracked_t) && noexcept {
        return ThrowingMoveEx(inner);
    }

    template <typename F>
    void execute(F&& f) const { inner.execute(std::forward<F>(f)); }
    bool operator==(const RvalueThrowingTrackedEx& b) const noexcept { return inner == b.inner; }
    bool operator!=(const RvalueThrowingTrackedEx& b) const noexcept { return inner != b.inner; }
};

// 6 compile-time assertions for OneShotAcquireExInitiation (B#12 / R4 MAJOR #7)
using GoodOneShot = sluice::asio::detail::OneShotAcquireExInitiation<::asio::io_context::executor_type>;
using BadOneShot = sluice::asio::detail::OneShotAcquireExInitiation<ThrowingMoveEx>;
using RvalVerifiedEx = std::decay_t<decltype(::asio::prefer(
    std::declval<RvalueThrowingTrackedEx&&>(), ::asio::execution::outstanding_work.tracked))>;
static_assert(!std::is_copy_constructible_v<GoodOneShot>, "OneShot must be move-only");
static_assert(std::is_nothrow_move_constructible_v<GoodOneShot>, "Valid OneShot must be nothrow movable");
static_assert(std::is_invocable_v<GoodOneShot&&, DummyHandler>, "OneShot must be rvalue-invocable");
static_assert(!std::is_invocable_v<const GoodOneShot&, DummyHandler>, "OneShot must NOT be const-lvalue-invocable");
static_assert(!std::is_nothrow_move_constructible_v<BadOneShot>, "Conditional noexcept must reflect ThrowingMoveEx");
static_assert(std::is_nothrow_move_constructible_v<RvalueThrowingTrackedEx>, "RvalueThrowingTrackedEx itself is nothrow");
static_assert(!std::is_nothrow_move_constructible_v<RvalVerifiedEx>, "Rvalue tracked result must be throwing-move");
static_assert(!std::is_nothrow_move_constructible_v<
                  sluice::asio::detail::OneShotAcquireExInitiation<RvalVerifiedEx>>,
              "OneShot<RvalVerifiedEx> must not be nothrow movable");

// ---------------------------------------------------------------------------
// 4. B6 SFINAE compile-time verification: all 4 owner rvalue overloads deleted
// ---------------------------------------------------------------------------
template <typename T, typename = void>
struct can_try_acquire_gate : std::false_type {};
template <typename T>
struct can_try_acquire_gate<T, std::void_t<decltype(sluice::asio::try_acquire(
    std::declval<T>(), LaneClass::fast, 64))>> : std::true_type {};

template <typename T, typename = void>
struct can_async_acquire_ex_gate : std::false_type {};
template <typename T>
struct can_async_acquire_ex_gate<T, std::void_t<decltype(sluice::asio::async_acquire_ex(
    std::declval<T>(), LaneClass::fast, 64,
    std::declval<const sluice::asio::AcquireExOptions&>(),
    std::declval<DummyHandler>()))>> : std::true_type {};

template <typename T, typename = void>
struct can_async_with_permit_ex_lane : std::false_type {};
template <typename T>
struct can_async_with_permit_ex_lane<T, std::void_t<decltype(sluice::asio::async_with_permit_ex(
    std::declval<T>(), LaneClass::fast,
    std::declval<const sluice::asio::LaneExOptions&>(),
    std::declval<void (*)(uint32_t, void*) noexcept>(),
    std::declval<void (*)(std::error_code, slc_err_t)>()))>> : std::true_type {};

template <typename T, typename = void>
struct can_try_acquire_permit_lane : std::false_type {};
template <typename T>
struct can_try_acquire_permit_lane<T, std::void_t<decltype(sluice::asio::try_acquire_permit(
    std::declval<T>(), LaneClass::fast))>> : std::true_type {};

struct DummyPermit {
    int x = 0;
};

// Integ-T01: SFINAE positive/negative controls for bridge async_acquire_ex and untyped/typed async_acquire_permit
template <typename T, typename = void>
struct can_async_acquire_ex_bridge : std::false_type {};
template <typename T>
struct can_async_acquire_ex_bridge<T, std::void_t<decltype(sluice::asio::async_acquire_ex(
    std::declval<T>(), std::declval<sluice::asio::CqAsioBridge&>(),
    LaneClass::fast, 64,
    std::declval<const sluice::asio::AcquireExOptions&>(),
    std::declval<DummyHandler>()))>> : std::true_type {};

template <typename T, typename = void>
struct can_async_acquire_permit_untyped : std::false_type {};
template <typename T>
struct can_async_acquire_permit_untyped<T, std::void_t<decltype(sluice::asio::async_acquire_permit(
    std::declval<T>(), std::declval<sluice::asio::CqAsioBridge&>(),
    LaneClass::fast,
    std::declval<const sluice::asio::PermitAcquireOptions&>(),
    std::declval<void (*)(std::error_code, PermitGuard)>()))>> : std::true_type {};

template <typename T, typename = void>
struct can_async_acquire_permit_typed : std::false_type {};
template <typename T>
struct can_async_acquire_permit_typed<T, std::void_t<decltype(sluice::asio::async_acquire_permit(
    std::declval<T>(), std::declval<sluice::asio::CqAsioBridge&>(),
    LaneClass::fast,
    std::declval<const sluice::asio::PermitAcquireOptions&>(),
    std::declval<void (*)(std::error_code, TypedPermitGuard<DummyPermit>)>()))>> : std::true_type {};

static_assert(can_try_acquire_gate<const ByteGate&>::value, "const ByteGate& must be accepted");
static_assert(!can_try_acquire_gate<const ByteGate&&>::value, "const ByteGate&& must be deleted");
static_assert(!can_try_acquire_gate<ByteGate&&>::value, "ByteGate&& must be deleted");
static_assert(can_async_acquire_ex_gate<const ByteGate&>::value, "const ByteGate& must be accepted");
static_assert(!can_async_acquire_ex_gate<const ByteGate&&>::value, "const ByteGate&& must be deleted");
static_assert(can_async_acquire_ex_bridge<const ByteGate&>::value, "const ByteGate& (bridge) must be accepted");
static_assert(!can_async_acquire_ex_bridge<ByteGate&&>::value, "ByteGate&& (bridge) must be deleted");
static_assert(!can_async_acquire_ex_bridge<const ByteGate&&>::value, "const ByteGate&& (bridge) must be deleted");
static_assert(can_async_with_permit_ex_lane<const ResourceLane&>::value, "const ResourceLane& must be accepted");
static_assert(!can_async_with_permit_ex_lane<const ResourceLane&&>::value, "const ResourceLane&& must be deleted");
static_assert(can_try_acquire_permit_lane<const TokenResourceLane&>::value, "const TokenResourceLane& must be accepted");
static_assert(!can_try_acquire_permit_lane<const TokenResourceLane&&>::value, "const TokenResourceLane&& must be deleted");
static_assert(can_try_acquire_permit_lane<const TypedTokenResourceLane<DummyPermit>&>::value,
              "const TypedTokenResourceLane& must be accepted");
static_assert(!can_try_acquire_permit_lane<const TypedTokenResourceLane<DummyPermit>&&>::value,
              "const TypedTokenResourceLane&& must be deleted");
static_assert(can_async_acquire_permit_untyped<const TokenResourceLane&>::value,
              "const TokenResourceLane& async_acquire_permit must be accepted");
static_assert(!can_async_acquire_permit_untyped<TokenResourceLane&&>::value,
              "TokenResourceLane&& async_acquire_permit must be deleted");
static_assert(!can_async_acquire_permit_untyped<const TokenResourceLane&&>::value,
              "const TokenResourceLane&& async_acquire_permit must be deleted");
static_assert(can_async_acquire_permit_typed<const TypedTokenResourceLane<DummyPermit>&>::value,
              "const TypedTokenResourceLane& async_acquire_permit must be accepted");
static_assert(!can_async_acquire_permit_typed<TypedTokenResourceLane<DummyPermit>&&>::value,
              "TypedTokenResourceLane&& async_acquire_permit must be deleted");
static_assert(!can_async_acquire_permit_typed<const TypedTokenResourceLane<DummyPermit>&&>::value,
              "const TypedTokenResourceLane&& async_acquire_permit must be deleted");

// ---------------------------------------------------------------------------
// Test 1: B#1 Dual executors (basic_executor & basic_intrusive_executor)
//         session PMR destruction order (dealloc_seq < pool_dtor_seq)
//         for both normal execute AND synchronous rejection, throwing-move callable!
// ---------------------------------------------------------------------------
void test_b1_executor_pmr_dtor_order() {
    auto run_for_executor = [](bool intrusive) {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng_r = Engine::create(ecfg);
        U_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);

        // Normal execution with throwing-move callable holding last shared_ptr<SessionOwnedPool>
        {
            SessionSeqTracker tr;
            std::atomic<bool> ran{false};
            struct ThrowingCallable {
                std::shared_ptr<SessionOwnedPool> sess;
                std::atomic<bool>* ran;
                ThrowingCallable(std::shared_ptr<SessionOwnedPool> s, std::atomic<bool>* r)
                    : sess(std::move(s)), ran(r) {}
                ThrowingCallable(const ThrowingCallable& o) noexcept(false) : sess(o.sess), ran(o.ran) {}
                ThrowingCallable(ThrowingCallable&& o) noexcept(false) : sess(std::move(o.sess)), ran(o.ran) {}
                void operator()() const {
                    ran->store(true, std::memory_order_release);
                }
            };
            auto sess = std::make_shared<SessionOwnedPool>(&tr);
            SessionTrackingAlloc<char> alloc(&tr);
            if (intrusive) {
                auto ex = sluice::asio::make_intrusive_executor(eng).require(::asio::execution::allocator(alloc));
                ex.execute(ThrowingCallable(std::move(sess), &ran));
            } else {
                auto ex = sluice::asio::make_executor(eng).require(::asio::execution::allocator(alloc));
                ex.execute(ThrowingCallable(std::move(sess), &ran));
            }
            while (tr.pool_dtor_seq.load(std::memory_order_acquire) == 0u) {
                std::this_thread::yield();
            }
            U_CHECK(ran.load(std::memory_order_acquire));
            U_CHECK(tr.dealloc_seq.load(std::memory_order_acquire) > 0u);
            U_CHECK(tr.dealloc_seq.load(std::memory_order_acquire) <
                    tr.pool_dtor_seq.load(std::memory_order_acquire));
        }

        // Synchronous rejection after engine request_close() (tracked_ops == 0)
        U_CHECK(eng.request_close().has_value());
        {
            SessionSeqTracker tr;
            struct ThrowingCallable {
                std::shared_ptr<SessionOwnedPool> sess;
                explicit ThrowingCallable(std::shared_ptr<SessionOwnedPool> s) : sess(std::move(s)) {}
                ThrowingCallable(const ThrowingCallable& o) noexcept(false) : sess(o.sess) {}
                ThrowingCallable(ThrowingCallable&& o) noexcept(false) : sess(std::move(o.sess)) {}
                void operator()() const { U_CHECK(false && "rejected task must not run"); }
            };
            auto sess = std::make_shared<SessionOwnedPool>(&tr);
            SessionTrackingAlloc<char> alloc(&tr);
            if (intrusive) {
                auto ex = sluice::asio::make_intrusive_executor(eng).require(::asio::execution::allocator(alloc));
                ex.execute(ThrowingCallable(std::move(sess)));
            } else {
                auto ex = sluice::asio::make_executor(eng).require(::asio::execution::allocator(alloc));
                ex.execute(ThrowingCallable(std::move(sess)));
            }
            U_CHECK(tr.dealloc_seq.load(std::memory_order_acquire) > 0u);
            U_CHECK(tr.pool_dtor_seq.load(std::memory_order_acquire) > 0u);
            U_CHECK(tr.dealloc_seq.load(std::memory_order_acquire) <
                    tr.pool_dtor_seq.load(std::memory_order_acquire));
        }
        U_CHECK(eng.close().has_value());
    };

    run_for_executor(false);
    run_for_executor(true);
    std::printf("[PASS] test_b1_executor_pmr_dtor_order\n");
}

// ---------------------------------------------------------------------------
// Test 2: B#3 Strict 1-slot direct executor chained re-entry & 2-slot strand
// ---------------------------------------------------------------------------
void test_b3_single_slot_and_strand_pool() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    U_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    // 2a. Direct io_context::executor_type with STRICT 1-slot pool -> peak == 1, fallbacks == 0
    {
        ::asio::io_context ioc;
        RecyclingPool<1u, 1024u> pool1;
        PoolAlloc<char, 1u, 1024u> alloc1(&pool1);
        int ran = 0;
        sluice::asio::AcquireExOptions opts{};

        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_executor(
                ioc.get_executor(),
                ::asio::bind_allocator(alloc1, [&](std::error_code ec1, Lease l1) {
                    U_CHECK(!ec1 && l1.valid());
                    U_CHECK(pool1.live_blocks.load(std::memory_order_acquire) == 0u);
                    ++ran;
                    U_CHECK(l1.reset().has_value());
                    // Re-enter immediately from inside handler with the same 1-slot pool!
                    sluice::asio::async_acquire_ex(
                        gate, LaneClass::fast, 64, opts,
                        ::asio::bind_executor(
                            ioc.get_executor(),
                            ::asio::bind_allocator(alloc1, [&](std::error_code ec2, Lease l2) {
                                U_CHECK(!ec2 && l2.valid());
                                U_CHECK(pool1.live_blocks.load(std::memory_order_acquire) == 0u);
                                ++ran;
                                U_CHECK(l2.reset().has_value());
                            })));
                })));
        ioc.run();
        U_CHECK(ran == 2);
        U_CHECK(pool1.peak_live_blocks.load(std::memory_order_acquire) == 1u);
        U_CHECK(pool1.upstream_fallbacks.load(std::memory_order_acquire) == 0u);
        U_CHECK(pool1.live_blocks.load(std::memory_order_acquire) == 0u);
    }

    // 2b. asio::strand with 2-slot pool -> peak <= 2, fallbacks == 0
    {
        ::asio::io_context ioc;
        auto st = ::asio::make_strand(ioc.get_executor());
        RecyclingPool<2u, 1024u> pool2;
        PoolAlloc<char, 2u, 1024u> alloc2(&pool2);
        int ran = 0;
        sluice::asio::AcquireExOptions opts{};

        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_executor(
                st,
                ::asio::bind_allocator(alloc2, [&](std::error_code ec, Lease l) {
                    U_CHECK(!ec && l.valid());
                    ++ran;
                    U_CHECK(l.reset().has_value());
                })));
        ioc.run();
        U_CHECK(ran == 1);
        U_CHECK(pool2.peak_live_blocks.load(std::memory_order_acquire) <= 2u);
        U_CHECK(pool2.upstream_fallbacks.load(std::memory_order_acquire) == 0u);
        U_CHECK(pool2.live_blocks.load(std::memory_order_acquire) == 0u);
    }

    // 2c. ThrowingPayloadRebindAlloc & FancyPointerAlloc runtime smoke (fallback global storage, 0 crash)
    {
        ::asio::io_context ioc;
        int ran = 0;
        sluice::asio::AcquireExOptions opts{};
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_executor(
                ioc.get_executor(),
                ::asio::bind_allocator(ThrowingPayloadRebindAlloc<char>{}, [&](std::error_code ec, Lease l) {
                    U_CHECK(!ec && l.valid());
                    U_CHECK(l.reset().has_value());
                    ++ran;
                })));
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_executor(
                ioc.get_executor(),
                ::asio::bind_allocator(FancyPointerAlloc<char>{}, [&](std::error_code ec, Lease l) {
                    U_CHECK(!ec && l.valid());
                    U_CHECK(l.reset().has_value());
                    ++ran;
                })));
        ioc.run();
        U_CHECK(ran == 2);
    }

    U_CHECK(gate.close().has_value());
    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_b3_single_slot_and_strand_pool\n");
}

// ---------------------------------------------------------------------------
// Test 3: B#4 OpControlAllocator (half-filled INVALID_ARG, bounded pool NO_MEM)
// ---------------------------------------------------------------------------
struct BoundedCtrlPool {
    alignas(std::max_align_t) unsigned char slot[1024]{};
    std::atomic<bool> in_use{false};
    std::atomic<uint64_t> allocs{0u};
    std::atomic<uint64_t> deallocs{0u};

    static void* alloc_fn(void* ctx, std::size_t sz, std::size_t al) noexcept {
        auto* self = static_cast<BoundedCtrlPool*>(ctx);
        if (sz > sizeof(self->slot) || al > alignof(std::max_align_t)) {
            return nullptr;
        }
        bool exp = false;
        if (!self->in_use.compare_exchange_strong(exp, true, std::memory_order_acq_rel)) {
            return nullptr;
        }
        self->allocs.fetch_add(1u, std::memory_order_relaxed);
        return self->slot;
    }

    static void dealloc_fn(void* ctx, void* p, std::size_t, std::size_t) noexcept {
        auto* self = static_cast<BoundedCtrlPool*>(ctx);
        U_CHECK(p == static_cast<void*>(self->slot));
        self->deallocs.fetch_add(1u, std::memory_order_relaxed);
        self->in_use.store(false, std::memory_order_release);
    }

    sluice::asio::OpControlAllocator make() noexcept {
        return {&alloc_fn, &dealloc_fn, this};
    }
};

void test_b4_op_control_allocator() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    U_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    ::asio::io_context ioc;

    // 3a. Half-filled OpControlAllocator -> INVALID_ARG
    {
        sluice::asio::AcquireExOptions bad_opts{};
        bad_opts.op_pool.allocate = &BoundedCtrlPool::alloc_fn;
        bad_opts.op_pool.deallocate = nullptr;
        bool threw = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, bad_opts,
                ::asio::bind_executor(ioc.get_executor(), [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& ex) {
            U_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw = true;
        }
        U_CHECK(threw);
    }

    // 3b. Bounded 1-slot pool occupied by pending op -> 2nd op returns SLC_ERR_NO_MEM cleanly
    {
        BoundedCtrlPool cpool;
        auto hold = sluice::asio::try_acquire(gate, LaneClass::fast, 1024);
        U_CHECK(hold.has_value());

        sluice::asio::AcquireExOptions opts{};
        opts.op_pool = cpool.make();

        bool op1_done = false;
        bool op2_nomem = false;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 512, opts,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                U_CHECK(!ec && l.valid());
                U_CHECK(l.reset().has_value());
                op1_done = true;
            }));
        U_CHECK(cpool.in_use.load(std::memory_order_acquire));

        // 2nd op sees exhausted pool -> delivers SLC_ERR_NO_MEM without touching L0
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 512, opts,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                U_CHECK(sluice::asio::to_slc_err(ec) == SLC_ERR_NO_MEM && !l.valid());
                op2_nomem = true;
            }));

        U_CHECK(hold->reset().has_value());
        ioc.run();
        U_CHECK(op1_done && op2_nomem);
        U_CHECK(cpool.allocs.load(std::memory_order_acquire) == 1u);
        U_CHECK(cpool.deallocs.load(std::memory_order_acquire) == 1u);
        U_CHECK(!cpool.in_use.load(std::memory_order_acquire));
    }

    U_CHECK(gate.close().has_value());
    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_b4_op_control_allocator\n");
}

// ---------------------------------------------------------------------------
// Test 4: B#5 / R4 MAJOR #7 (RvalueThrowingTrackedEx & ThrowingMoveEx 4 paths +
//         void(error_code) 3 coroutine tokens + unused awaitable destruction)
// ---------------------------------------------------------------------------
void test_b5_rvalue_throwing_ex_and_coro_matrix() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    U_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    ::asio::io_context ioc;
    RvalueThrowingTrackedEx rval_ex(ioc.get_executor());
    ThrowingMoveEx throw_ex(ioc.get_executor());
    sluice::asio::AcquireExOptions ext_opts{};
    ext_opts.assume_external_executor = true;

    // 4a. Callback path rejects both ThrowingMoveEx and RvalueThrowingTrackedEx with INVALID_ARG
    {
        struct ThrowingExBoundHandler {
            using executor_type = ThrowingMoveEx;
            ThrowingMoveEx ex;
            executor_type get_executor() const { return ex; }
            void operator()(std::error_code, Lease) {}
        };
        bool threw1 = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, ext_opts,
                ThrowingExBoundHandler{throw_ex});
        } catch (const ::asio::system_error& ex) {
            U_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw1 = true;
        }
        U_CHECK(threw1);

        bool threw2 = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, ext_opts,
                ::asio::bind_executor(rval_ex, [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& ex) {
            U_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw2 = true;
        }
        U_CHECK(threw2);
    }

#if defined(ASIO_HAS_CO_AWAIT)
    // 4b. Unused awaitable destroyed without co_await -> 0 tracked_ops leak
    {
        auto aw = sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, sluice::asio::AcquireExOptions{}, ::asio::use_awaitable);
        (void)aw;
    }

    // 4c. 3 coroutine tokens (use_awaitable, as_tuple, redirect_error) reject RvalueThrowingTrackedEx
    //     and ThrowingMoveEx cleanly with INVALID_ARG
    {
        bool done = false;
#if defined(__GNUC__) && !defined(__clang__) && (__GNUC__ >= 16)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
        ::asio::co_spawn(
            ioc,
            [&]() -> ::asio::awaitable<void> {
                // use_awaitable throws system_error(INVALID_ARG)
                bool caught = false;
                try {
                    (void)co_await sluice::asio::async_acquire_ex(
                        gate, LaneClass::fast, 64, ext_opts,
                        ::asio::bind_executor(rval_ex, ::asio::use_awaitable));
                } catch (const ::asio::system_error& ex) {
                    U_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
                    caught = true;
                }
                U_CHECK(caught);

                // as_tuple
                auto [ec2, l2] = co_await sluice::asio::async_acquire_ex(
                    gate, LaneClass::fast, 64, ext_opts,
                    ::asio::bind_executor(rval_ex, ::asio::as_tuple(::asio::use_awaitable)));
                U_CHECK(sluice::asio::to_slc_err(ec2) == SLC_ERR_INVALID_ARG && !l2.valid());

                // redirect_error
                std::error_code ec3;
                Lease l3 = co_await sluice::asio::async_acquire_ex(
                    gate, LaneClass::fast, 64, ext_opts,
                    ::asio::bind_executor(rval_ex, ::asio::redirect_error(::asio::use_awaitable, ec3)));
                U_CHECK(sluice::asio::to_slc_err(ec3) == SLC_ERR_INVALID_ARG && !l3.valid());

                // Also test void(error_code) 3 coroutine tokens via CqAsioBridge::async_close_and_quiesce
                auto br_r = sluice::asio::make_cq_bridge(ioc);
                U_CHECK(br_r.has_value());
                auto br = std::move(*br_r);
                auto [ec4] = co_await br.async_close_and_quiesce(::asio::as_tuple(::asio::use_awaitable));
                U_CHECK(!ec4);
                std::error_code ec5;
                co_await br.async_shutdown(::asio::redirect_error(::asio::use_awaitable, ec5));
                U_CHECK(!ec5);

                done = true;
            },
            ::asio::detached);
#if defined(__GNUC__) && !defined(__clang__) && (__GNUC__ >= 16)
#pragma GCC diagnostic pop
#endif
        ioc.run();
        U_CHECK(done);
    }
#endif

    U_CHECK(gate.close().has_value());
    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_b5_rvalue_throwing_ex_and_coro_matrix\n");
}

// ---------------------------------------------------------------------------
// Test 5: B#6 / B#7 M5 Steady-state zero system alloc + 65th lease neg +
//         cancel_table_ overflow neg + Token Lane w/ GroupRef zero alloc +
//         fixed B=2048 concurrent backlog positive/negative controls
// ---------------------------------------------------------------------------
void test_m5_zero_alloc_and_backlog_controls() {
    const bool interpose_on = (sluice_test_alloc_interpose_active() != 0);

    // 5a. Aligned ::operator new/delete positive calibration
    if (interpose_on) {
        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        void* volatile p = ::operator new(128u, std::align_val_t{64u});
        ::operator delete(p, std::align_val_t{64u});
        U_CHECK(sluice_test_malloc_calls() > m0);
        U_CHECK(sluice_test_free_calls() > f0);
    }

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // Warm up every compute worker so Darwin pthread_setname_np / TLS initialization
    // completes before the process-global malloc/free interposition windows below.
    {
        struct WorkerWarmupState {
            std::atomic<int> entered{0};
            std::atomic<bool> release{false};
            std::atomic<int> done{0};
        } warmup;
        constexpr int kWorkers = 2;
        auto warmup_fn = [](uint32_t, void*, void* ctx) noexcept {
            auto* st = static_cast<WorkerWarmupState*>(ctx);
            st->entered.fetch_add(1, std::memory_order_release);
            while (!st->release.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            st->done.fetch_add(1, std::memory_order_release);
        };
        for (int i = 0; i < kWorkers; ++i) {
            U_CHECK(slc_engine_post(eng.native_handle(), SLC_PRIO_P0_EGRESS, SLC_LANE_FAST,
                                    warmup_fn, &warmup, nullptr) == SLC_OK);
        }
        while (warmup.entered.load(std::memory_order_acquire) < kWorkers) {
            std::this_thread::yield();
        }
        warmup.release.store(true, std::memory_order_release);
        while (warmup.done.load(std::memory_order_acquire) < kWorkers) {
            std::this_thread::yield();
        }
    }

    // 5b. Steady-state async_acquire_ex with op_pool + 1-slot assoc alloc -> delta_malloc == 0 && delta_free == 0
    {
        GateConfig gcfg{};
        gcfg.total_bytes = 64 * 64;
        gcfg.fast_reserve_bytes = 512;
        gcfg.prealloc_lease_slots = 64u;
        auto gate_r = ByteGate::create_ex(eng, gcfg);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        ::asio::io_context ioc;
        BoundedCtrlPool cpool;
        RecyclingPool<1u, 1024u> hpool;
        PoolAlloc<char, 1u, 1024u> halloc(&hpool);
        sluice::asio::AcquireExOptions opts{};
        opts.op_pool = cpool.make();

        // Warmup 1 iteration
        {
            bool ok = false;
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts,
                ::asio::bind_executor(
                    ioc.get_executor(),
                    ::asio::bind_allocator(halloc, [&](std::error_code ec, Lease l) {
                        U_CHECK(!ec && l.valid());
                        U_CHECK(l.reset().has_value());
                        ok = true;
                    })));
            ioc.run();
            U_CHECK(ok);
        }

        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        for (int i = 0; i < 32; ++i) {
            ioc.restart();
            bool ok = false;
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts,
                ::asio::bind_executor(
                    ioc.get_executor(),
                    ::asio::bind_allocator(halloc, [&](std::error_code ec, Lease l) {
                        U_CHECK(!ec && l.valid());
                        U_CHECK(l.reset().has_value());
                        ok = true;
                    })));
            ioc.run();
            U_CHECK(ok);
        }
        const uint64_t dm = sluice_test_malloc_calls() - m0;
        const uint64_t df = sluice_test_free_calls() - f0;
        U_CHECK(hpool.upstream_fallbacks.load(std::memory_order_acquire) == 0u);
        if (interpose_on) {
            U_CHECK(dm == 0u && df == 0u);
        }

        // Negative control 1: 65th concurrent lease via async_acquire_ex overflows prealloc_lease_slots(64) -> delta_malloc > 0
        {
            std::vector<Lease> held;
            held.reserve(65u);
            for (int i = 0; i < 64; ++i) {
                auto lr = sluice::asio::try_acquire(gate, LaneClass::fast, 32);
                U_CHECK(lr.has_value());
                held.push_back(std::move(*lr));
            }
            ioc.restart();
            Lease l65{};
            bool got65 = false;
            const uint64_t m_neg0 = sluice_test_malloc_calls();
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 32, opts,
                ::asio::bind_executor(
                    ioc.get_executor(),
                    ::asio::bind_allocator(halloc, [&](std::error_code ec, Lease l) {
                        U_CHECK(!ec && l.valid());
                        l65 = std::move(l);
                        got65 = true;
                    })));
            ioc.run();
            const uint64_t m_neg1 = sluice_test_malloc_calls();
            U_CHECK(got65 && l65.valid());
            if (interpose_on) {
                U_CHECK(m_neg1 > m_neg0);
            }
            U_CHECK(l65.reset().has_value());
            for (auto& l : held) {
                U_CHECK(l.reset().has_value());
            }
        }

        // v0.7.0 Opt-2: within lease capacity (64), un-warmed GroupRef queued op uses preallocated cancel_table_ -> delta_malloc == 0
        {
            auto grp_r = TaskGroup::create(eng, LaneClass::fast);
            U_CHECK(grp_r.has_value());
            TaskGroup grp = std::move(*grp_r);
            auto hold_all = sluice::asio::try_acquire(gate, LaneClass::fast, 64 * 64);
            U_CHECK(hold_all.has_value());

            const uint64_t m_ct0 = sluice_test_malloc_calls();
            OpStorage st{};
            auto out = gate.ref().acquire_async(
                LaneClass::fast, 64, st,
                [](void*, slc_err_t, slc_lease_token_t) noexcept {}, nullptr, 0u, grp.ref());
            U_CHECK(out.has_value() && out->is_pending());
            const uint64_t m_ct1 = sluice_test_malloc_calls();
            if (interpose_on) {
                U_CHECK(m_ct1 == m_ct0);
            }
            (void)out->op().cancel();
            U_CHECK(hold_all->reset().has_value());
            U_CHECK(grp.close().has_value());
        }

        U_CHECK(gate.close().has_value());
    }

    // 5c. TokenResourceLane with GroupRef queued op: L0 skips cancel_table_ -> 0 alloc!
    {
        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        lcfg.fast_reserve_k = 1u;
        auto lane_r = TokenResourceLane::create_ex(eng, lcfg);
        U_CHECK(lane_r.has_value());
        TokenResourceLane tlane = std::move(*lane_r);

        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        U_CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);

        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        U_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto hold_p = sluice::asio::try_acquire_permit(tlane, LaneClass::fast);
        U_CHECK(hold_p.has_value());

        // Pre-warm bridge timer once
        {
            sluice::asio::PermitAcquireOptions po{};
            po.group = grp.ref();
            bool ok = false;
            sluice::asio::async_acquire_permit(
                tlane, br, LaneClass::fast, po,
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, PermitGuard pg) {
                    U_CHECK(!ec && pg.valid());
                    U_CHECK(pg.reset().has_value());
                    ok = true;
                }));
            U_CHECK(hold_p->reset().has_value());
            ioc.run();
            U_CHECK(ok);
        }

        // Steady-state queued permit with GroupRef + op_pool + assoc alloc -> 0 system malloc/free
        // Integ-R3-M01: Pool assertions run unconditionally; L0 queueing + release window asserts
        // strict dm == 0 && df == 0 (never discarding dm/df).
        BoundedCtrlPool cpool;
        RecyclingPool<2u, 1024u> hpool;
        PoolAlloc<char, 2u, 1024u> halloc(&hpool);
        hold_p = sluice::asio::try_acquire_permit(tlane, LaneClass::fast);
        U_CHECK(hold_p.has_value());
        ioc.restart();

        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        sluice::asio::PermitAcquireOptions po{};
        po.group = grp.ref();
        po.op_pool = cpool.make();
        bool done = false;
        sluice::asio::async_acquire_permit(
            tlane, br, LaneClass::fast, po,
            ::asio::bind_executor(
                ioc.get_executor(),
                ::asio::bind_allocator(halloc, [&](std::error_code ec, PermitGuard pg) {
                    U_CHECK(!ec && pg.valid());
                    U_CHECK(pg.reset().has_value());
                    done = true;
                })));
        U_CHECK(hold_p->reset().has_value());
        const uint64_t dm_l0 = sluice_test_malloc_calls() - m0;
        const uint64_t df_l0 = sluice_test_free_calls() - f0;

        U_CHECK(br.trigger_pump());
        ioc.run();
        U_CHECK(done);
        // integ-I-M02: Also measure full end-to-end steady-state window (initiate -> release ->
        // fallback timer drain -> handler delivery -> permit release) with zero system allocations!
        {
            hold_p = sluice::asio::try_acquire_permit(tlane, LaneClass::fast);
            U_CHECK(hold_p.has_value());
            ioc.restart();
            const uint64_t m_full0 = sluice_test_malloc_calls();
            const uint64_t f_full0 = sluice_test_free_calls();
            bool done_full = false;
            sluice::asio::async_acquire_permit(
                tlane, br, LaneClass::fast, po,
                ::asio::bind_executor(
                    ioc.get_executor(),
                    ::asio::bind_allocator(halloc, [&](std::error_code ec, PermitGuard pg) {
                        U_CHECK(!ec && pg.valid());
                        U_CHECK(pg.reset().has_value());
                        done_full = true;
                    })));
            U_CHECK(hold_p->reset().has_value());
            ioc.run();
            const uint64_t dm_full = sluice_test_malloc_calls() - m_full0;
            const uint64_t df_full = sluice_test_free_calls() - f_full0;
            U_CHECK(done_full);
            if (interpose_on) {
                U_CHECK(dm_full == 0u);
                U_CHECK(df_full == 0u);
            }
        }
        // Pool invariants always hold regardless of interposer platform support.
        U_CHECK(hpool.upstream_fallbacks.load(std::memory_order_acquire) == 0u);
        U_CHECK(cpool.allocs.load(std::memory_order_acquire) == 2u);
        if (interpose_on) {
            U_CHECK(dm_l0 == 0u);
            U_CHECK(df_l0 == 0u);
        } else {
#if (defined(__APPLE__) || defined(__linux__)) && !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
            // On non-sanitizer macOS/Linux builds linked with test_v02_alloc_interpose,
            // interpose calibration MUST be active — never silently skip!
            U_CHECK(interpose_on);
#    endif
#  else
            U_CHECK(interpose_on);
#  endif
#endif
        }

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) {
            U_CHECK(!ec);
            shut = true;
        });
        ioc.run();
        U_CHECK(shut);
        U_CHECK(grp.close().has_value());
        U_CHECK(tlane.close().has_value());
    }

    // 5d. Fixed B=2048 concurrent backlog: intrusive_executor (0 L0 alloc) vs basic_executor (>0 L0 alloc)
    {
        constexpr std::size_t kBacklog = 2048u;
        RecyclingPool<2060u, 256u> task_pool;
        PoolAlloc<char, 2060u, 256u> task_alloc(&task_pool);

        auto run_backlog = [&](bool use_intrusive) -> uint64_t {
            std::atomic<int> pinned{0};
            std::atomic<int> unpinned{0};
            std::atomic<bool> release_workers{false};
            std::atomic<std::size_t> completed{0u};

            // Pin both compute workers so all 2048 tasks genuinely sit in the L0 queue simultaneously!
            auto pin_ex = sluice::asio::make_intrusive_executor(eng);
            for (int w = 0; w < 2; ++w) {
                pin_ex.execute([&]() noexcept {
                    pinned.fetch_add(1, std::memory_order_acq_rel);
                    while (!release_workers.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    unpinned.fetch_add(1, std::memory_order_acq_rel);
                });
            }
            while (pinned.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }

            const uint64_t m0 = sluice_test_malloc_calls();
            if (use_intrusive) {
                auto iex = sluice::asio::make_intrusive_executor(eng)
                               .require(::asio::execution::allocator(task_alloc));
                for (std::size_t i = 0u; i < kBacklog; ++i) {
                    iex.execute([&completed]() noexcept {
                        completed.fetch_add(1u, std::memory_order_release);
                    });
                }
            } else {
                auto bex = sluice::asio::make_executor(eng)
                               .require(::asio::execution::allocator(task_alloc));
                for (std::size_t i = 0u; i < kBacklog; ++i) {
                    bex.execute([&completed]() noexcept {
                        completed.fetch_add(1u, std::memory_order_release);
                    });
                }
            }
            const uint64_t dm = sluice_test_malloc_calls() - m0;
            release_workers.store(true, std::memory_order_release);
            while (unpinned.load(std::memory_order_acquire) < 2 ||
                   completed.load(std::memory_order_acquire) < kBacklog) {
                std::this_thread::yield();
            }
            return dm;
        };

        const uint64_t dm_intrusive = run_backlog(true);
        const uint64_t dm_basic = run_backlog(false);
        U_CHECK(task_pool.upstream_fallbacks.load(std::memory_order_acquire) == 0u);
        if (interpose_on) {
            U_CHECK(dm_intrusive == 0u);
            U_CHECK(dm_basic > 0u);
        }
    }

    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_m5_zero_alloc_and_backlog_controls (interpose=%d)\n",
                interpose_on ? 1 : 0);
}

// ---------------------------------------------------------------------------
// Test 6: TypedTokenResourceLane<P> async_acquire_permit + TYPE_MISMATCH zero leak
// ---------------------------------------------------------------------------
void test_typed_permit_and_type_mismatch() {
    struct alignas(64) OverAlignedPermit {
        uint64_t magic = 0xCAFEBABEULL;
    };

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // 6a. Normal TypedTokenResourceLane<OverAlignedPermit>
    {
        auto lops = LaneOps::for_permit<OverAlignedPermit>();
        LaneConfig lcfg{};
        lcfg.capacity_k = 2u;
        lcfg.fast_reserve_k = 1u;
        auto lane_r = TypedTokenResourceLane<OverAlignedPermit>::create_ex(eng, lcfg, lops);
        U_CHECK(lane_r.has_value());
        auto lane = std::move(*lane_r);

        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        U_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto p0 = sluice::asio::try_acquire_permit(lane, LaneClass::fast);
        U_CHECK(p0.has_value() && p0->valid() && p0->get()->magic == 0xCAFEBABEULL);

        bool got = false;
        sluice::asio::PermitAcquireOptions opts{};
        sluice::asio::async_acquire_permit(
            lane, br, LaneClass::fast, opts,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, TypedPermitGuard<OverAlignedPermit> pg) {
                U_CHECK(!ec && pg.valid() && pg.get()->magic == 0xCAFEBABEULL);
                U_CHECK(pg.reset().has_value());
                got = true;
            }));
        U_CHECK(p0->reset().has_value());
        ioc.run();
        U_CHECK(got);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { U_CHECK(!ec); shut = true; });
        ioc.run();
        U_CHECK(shut);
        auto st = lane.stats();
        U_CHECK(st.has_value() && st->active_permits == 0u);
        U_CHECK(lane.close().has_value());
    }

    // 6b. TYPE_MISMATCH (null permit_ctx) must immediately release permit -> active_permits == 0
    {
        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        lcfg.fast_reserve_k = 1u;
        auto raw_lane_r = TokenResourceLane::create_ex(eng, lcfg);
        U_CHECK(raw_lane_r.has_value());
        auto raw_lane = std::move(*raw_lane_r);

        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        U_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto typed_ref = TypedTokenLaneRef<OverAlignedPermit>::from_native_unchecked(raw_lane.native_handle());
        bool mismatch_seen = false;
        sluice::asio::PermitAcquireOptions opts{};
        sluice::asio::async_acquire_permit(
            typed_ref, br, LaneClass::fast, opts,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, TypedPermitGuard<OverAlignedPermit> pg) {
                U_CHECK(sluice::asio::to_slc_err(ec) == SLC_ERR_TYPE_MISMATCH);
                U_CHECK(!pg.valid());
                mismatch_seen = true;
            }));
        ioc.run();
        U_CHECK(mismatch_seen);

        auto st = raw_lane.stats();
        U_CHECK(st.has_value() && st->active_permits == 0u);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { U_CHECK(!ec); shut = true; });
        ioc.run();
        U_CHECK(shut);
        U_CHECK(raw_lane.close().has_value());
    }

    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_typed_permit_and_type_mismatch\n");
}

// ---------------------------------------------------------------------------
// Test 7: R1 Review Regressions (P1-B01, P1-B02+Integ-B01, P1-B03, P1-B04,
//         P1-M01, P1-M02, P1-M03, P1-M04)
// ---------------------------------------------------------------------------
void test_r1_p1_block_regressions() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // P1-B01: Throwing-move callable that moves out last shared_ptr<Session> THEN throws.
    // Both basic_executor and basic_intrusive_executor must construct DecayFn BEFORE
    // Traits::allocate, so deallocate is NEVER called after Session dies!
    for (int mode = 0; mode < 2; ++mode) {
        SessionSeqTracker tr{};
        auto sess = std::make_shared<SessionOwnedPool>(&tr);
        struct ActuallyThrowingMoveCallable {
            std::shared_ptr<SessionOwnedPool> s;
            explicit ActuallyThrowingMoveCallable(std::shared_ptr<SessionOwnedPool> p) : s(std::move(p)) {}
            ActuallyThrowingMoveCallable(const ActuallyThrowingMoveCallable&) = delete;
            ActuallyThrowingMoveCallable(ActuallyThrowingMoveCallable&& o) noexcept(false)
                : s(std::move(o.s)) {
                throw std::runtime_error("p1-b01-move-throw");
            }
            void operator()() const noexcept {}
        };
        SessionTrackingAlloc<char> alloc(&tr);
        ActuallyThrowingMoveCallable fn(std::move(sess));
        bool caught = false;
        try {
            if (mode == 0) {
                auto ex = ::asio::require(sluice::asio::make_executor(eng), ::asio::execution::allocator(alloc));
                ex.execute(std::move(fn));
            } else {
                auto ex = ::asio::require(sluice::asio::make_intrusive_executor(eng), ::asio::execution::allocator(alloc));
                ex.execute(std::move(fn));
            }
        } catch (const std::runtime_error&) {
            caught = true;
        }
        U_CHECK(caught);
        U_CHECK(tr.pool_dtor_seq.load(std::memory_order_acquire) > 0);
        // Because DecayFn was constructed BEFORE Traits::allocate, dealloc never ran at all!
        U_CHECK(tr.dealloc_seq.load(std::memory_order_acquire) == 0);
    }

    // P1-B02 + Integ-B01: Pending 1.0 async_with_permit & 1.3 async_with_permit_ex
    // MUST NOT destroy leaf or invoke user HandlerAlloc::destroy/deallocate inside L0 done_cb!
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    {
        auto lane_r = ResourceLane::create(eng, 1u, 0u);
        U_CHECK(lane_r.has_value());
        ResourceLane lane = std::move(*lane_r);

        struct L0CheckLeaf {
            std::shared_ptr<std::atomic<int>> dtor_count;
            std::shared_ptr<std::atomic<bool>> dtor_in_l0;
            L0CheckLeaf(std::shared_ptr<std::atomic<int>> c, std::shared_ptr<std::atomic<bool>> f)
                : dtor_count(std::move(c)), dtor_in_l0(std::move(f)) {}
            L0CheckLeaf(L0CheckLeaf&& o) noexcept = default;
            ~L0CheckLeaf() noexcept {
                if (dtor_count) {
                    if (sluice::asio::detail::test_in_l0_done_cb_tls()) {
                        dtor_in_l0->store(true, std::memory_order_release);
                    }
                    dtor_count->fetch_add(1, std::memory_order_release);
                }
            }
            slc_err_t operator()(uint32_t, void*) noexcept { return SLC_OK; }
        };

        // Hold the sole lane permit on a worker thread so the next op is forced SLC_PENDING
        std::atomic<bool> holder_entered{false};
        std::atomic<bool> release_holder{false};
        std::thread holder([&]() {
            (void)lane.run_sync(LaneClass::fast, [&](uint32_t, void*) noexcept -> slc_err_t {
                holder_entered.store(true, std::memory_order_release);
                while (!release_holder.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                return SLC_OK;
            });
        });
        while (!holder_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        // 1.3 async_with_permit_ex pending completion
        ::asio::io_context ioc;
        auto dtor_cnt = std::make_shared<std::atomic<int>>(0);
        auto dtor_l0 = std::make_shared<std::atomic<bool>>(false);
        bool done13 = false;
        sluice::asio::LaneExOptions lopts{};
        sluice::asio::async_with_permit_ex(
            lane, LaneClass::fast, lopts,
            L0CheckLeaf(dtor_cnt, dtor_l0),
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, slc_err_t lrc) {
                U_CHECK(!ec && lrc == SLC_OK);
                U_CHECK(dtor_cnt->load(std::memory_order_acquire) >= 1);
                done13 = true;
            }));

        // 1.0 async_with_permit pending completion
        auto dtor_cnt10 = std::make_shared<std::atomic<int>>(0);
        auto dtor_l0_10 = std::make_shared<std::atomic<bool>>(false);
        bool done10 = false;
        sluice::ResourceLane legacy_lane(lane.native_handle());
        sluice::asio::async_with_permit(
            legacy_lane, nullptr, 0u, SLC_LANE_FAST,
            L0CheckLeaf(dtor_cnt10, dtor_l0_10),
            ::asio::bind_executor(ioc.get_executor(), [&](slc_err_t ec, slc_err_t lrc) {
                U_CHECK(ec == SLC_OK && lrc == SLC_OK);
                U_CHECK(dtor_cnt10->load(std::memory_order_acquire) >= 1);
                done10 = true;
            }));
        (void)legacy_lane.release();

        release_holder.store(true, std::memory_order_release);
        holder.join();
        ioc.run();
        U_CHECK(done13 && done10);
        U_CHECK(!dtor_l0->load(std::memory_order_acquire));
        U_CHECK(!dtor_l0_10->load(std::memory_order_acquire));
        U_CHECK(lane.close().has_value());
    }

    // P1-B03: Immediate completion ::asio::post failure MUST propagate std::bad_alloc
    // (NOT swallowed) and MUST release the acquired lease cleanly!
    {
        auto gate_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        bool handler_ran = false;
        bool threw = false;
        sluice::asio::AcquireExOptions opts{};
        sluice::asio::detail::test_fail_next_op_post_count().store(1, std::memory_order_release);
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 256, opts,
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code, Lease) {
                    handler_ran = true;
                }));
        } catch (const std::bad_alloc&) {
            threw = true;
        }
        U_CHECK(threw);
        U_CHECK(!handler_ran);
        // Full 256B capacity must have been released back to gate!
        auto probe = sluice::asio::try_acquire(gate, LaneClass::fast, 256);
        U_CHECK(probe.has_value() && probe->valid());
        U_CHECK(probe->reset().has_value());
        U_CHECK(gate.close().has_value());
    }
#endif

    // P1-B04: Cross-thread 1-slot OpControlAllocator re-entry on pending completions!
    {
        auto gate_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        auto work = ::asio::make_work_guard(ioc);
        std::thread io_thr([&]() { ioc.run(); });

        BoundedCtrlPool cpool; // 1-slot pool!
        sluice::asio::AcquireExOptions opts{};
        opts.op_pool = cpool.make();

        std::atomic<int> completed{0};
        std::atomic<int> oom_errors{0};
        constexpr int kRounds = 48;

        std::function<void(int)> start_next = [&](int rem) {
            if (rem <= 0) {
                return;
            }
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts,
                ::asio::bind_executor(ioc.get_executor(), [&, rem](std::error_code ec, Lease l) {
                    if (ec == sluice::asio::make_error_code(SLC_ERR_NO_MEM)) {
                        oom_errors.fetch_add(1, std::memory_order_relaxed);
                    }
                    U_CHECK(!ec && l.valid());
                    U_CHECK(l.reset().has_value());
                    completed.fetch_add(1, std::memory_order_release);
                    start_next(rem - 1);
                }));
        };
        start_next(kRounds);
        while (completed.load(std::memory_order_acquire) < kRounds) {
            std::this_thread::yield();
        }
        work.reset();
        io_thr.join();
        U_CHECK(oom_errors.load(std::memory_order_acquire) == 0);
        U_CHECK(gate.close().has_value());
    }

    // P1-M01: Pool-exhausted direct error MUST NOT clear a newly installed cancel slot listener!
    {
        auto gate_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        BoundedCtrlPool cpool;
        sluice::asio::AcquireExOptions opts{};
        opts.op_pool = cpool.make();
        // Exhaust the 1-slot pool manually so async_acquire_ex takes the direct-error path
        void* held = opts.op_pool.allocate(opts.op_pool.ctx, 64u, 8u);
        U_CHECK(held != nullptr);

        ::asio::cancellation_signal sig;
        bool err_cb_ran = false;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_cancellation_slot(
                sig.slot(),
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                    U_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_NO_MEM));
                    U_CHECK(!l.valid());
                    err_cb_ran = true;
                })));
        // Install a brand-new unrelated listener on sig.slot() BEFORE running ioc
        bool unrelated_listener_called = false;
        sig.slot().assign([&](::asio::cancellation_type_t) {
            unrelated_listener_called = true;
        });
        ioc.run();
        U_CHECK(err_cb_ran);
        // Unrelated listener MUST STILL be connected and fire on emit!
        sig.emit(::asio::cancellation_type::terminal);
        U_CHECK(unrelated_listener_called);
        opts.op_pool.deallocate(opts.op_pool.ctx, held, 64u, 8u);
        U_CHECK(gate.close().has_value());
    }

    // P1-M02: Real std::pmr::polymorphic_allocator<std::byte> executor copy & move assignment
#if defined(__has_include)
#  if __has_include(<memory_resource>)
    {
        auto base_ex = sluice::asio::make_executor(eng);
        std::pmr::polymorphic_allocator<std::byte> pa(std::pmr::get_default_resource());
        auto x = ::asio::require(base_ex, ::asio::execution::allocator(pa));
        auto y = x;
        y = x;
        auto z = x;
        y = std::move(z);
        std::atomic<bool> ran{false};
        y.execute([&]() noexcept { ran.store(true, std::memory_order_release); });
        while (!ran.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
#  endif
#endif

    // P1-M03: FancyPointerAlloc with basic_executor & basic_intrusive_executor
    {
        FancyPointerAlloc<char> fa{};
        auto ex1 = ::asio::require(sluice::asio::make_executor(eng), ::asio::execution::allocator(fa));
        auto ex2 = ::asio::require(sluice::asio::make_intrusive_executor(eng), ::asio::execution::allocator(fa));
        std::atomic<int> done{0};
        ex1.execute([&]() noexcept { done.fetch_add(1, std::memory_order_release); });
        ex2.execute([&]() noexcept { done.fetch_add(1, std::memory_order_release); });
        while (done.load(std::memory_order_acquire) < 2) {
            std::this_thread::yield();
        }
    }

    // P1-M04: Non-default allocator basic_executor erased into any_io_executor MUST be
    // recognized and rejected on a closing engine (NOT silently dropped!).
    {
        auto eng2_r = Engine::create(ecfg);
        U_CHECK(eng2_r.has_value());
        Engine eng2 = std::move(*eng2_r);
        auto gate2_r = ByteGate::create(eng2, 256, 64, true);
        U_CHECK(gate2_r.has_value());
        ByteGate gate2 = std::move(*gate2_r);

        auto ex_char = ::asio::require(
            sluice::asio::make_executor(eng2),
            ::asio::execution::allocator(std::allocator<char>{}));
        ::asio::any_io_executor erased(ex_char);

        U_CHECK(eng2.request_close().has_value());
        bool rejected = false;
        sluice::ByteGate legacy_g(gate2.native_handle());
        try {
            sluice::asio::async_acquire(
                legacy_g, nullptr, 0u, SLC_LANE_FAST, 64,
                ::asio::bind_executor(erased, [](slc_err_t, sluice::LeaseGuard) {}));
        } catch (const ::asio::system_error&) {
            rejected = true;
        }
        (void)legacy_g.release();
        U_CHECK(rejected);
        U_CHECK(gate2.close().has_value());
        U_CHECK(eng2.close().has_value());
    }

    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_r1_p1_block_regressions\n");
}

// ============================================================================
// R2 Regressions (P1-R2-B02, B03, M01, M03, M04, M05, Integ-B-01)
// ============================================================================
struct L0ObserveExecState {
    ::asio::io_context* ioc = nullptr;
    std::atomic<int> exec_calls{0};
    std::atomic<bool> exec_in_l0{false};
};

struct L0ObserveExecutor {
    L0ObserveExecState* st = nullptr;
    bool operator==(const L0ObserveExecutor& o) const noexcept { return st == o.st; }
    bool operator!=(const L0ObserveExecutor& o) const noexcept { return st != o.st; }
    template <typename F>
    void execute(F&& f) const {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (sluice::asio::detail::test_in_l0_done_cb_tls()) {
            st->exec_in_l0.store(true, std::memory_order_release);
        }
#endif
        st->exec_calls.fetch_add(1, std::memory_order_release);
        ::asio::post(st->ioc->get_executor(), std::forward<F>(f));
    }
    auto query(::asio::execution::outstanding_work_t) const noexcept {
        return ::asio::execution::outstanding_work.tracked;
    }
    L0ObserveExecutor require(::asio::execution::blocking_t::never_t) const noexcept {
        return *this;
    }
    L0ObserveExecutor prefer(::asio::execution::outstanding_work_t::tracked_t) const noexcept {
        return *this;
    }
};

struct ThrowingPostExecState {
    ::asio::io_context* ioc = nullptr;
    std::atomic<int> fail_remaining{0};
    std::atomic<int> execute_calls{0};
};

struct ThrowingPostExecutor {
    ThrowingPostExecState* st = nullptr;

    bool operator==(const ThrowingPostExecutor& o) const noexcept { return st == o.st; }
    bool operator!=(const ThrowingPostExecutor& o) const noexcept { return st != o.st; }

    template <typename F>
    void execute(F&& f) const {
        st->execute_calls.fetch_add(1, std::memory_order_relaxed);
        int cur = st->fail_remaining.load(std::memory_order_acquire);
        while (cur > 0) {
            if (st->fail_remaining.compare_exchange_weak(cur, cur - 1, std::memory_order_acq_rel)) {
                throw std::bad_alloc();
            }
        }
        ::asio::post(st->ioc->get_executor(), std::forward<F>(f));
    }

    auto query(::asio::execution::outstanding_work_t) const noexcept {
        return ::asio::execution::outstanding_work.tracked;
    }
    ThrowingPostExecutor require(::asio::execution::blocking_t::never_t) const noexcept {
        return *this;
    }
    ThrowingPostExecutor prefer(::asio::execution::outstanding_work_t::tracked_t) const noexcept {
        return *this;
    }
};

struct MinimalErasedExecutor {
    struct VTable {
        std::function<void(std::function<void()>)> exec_fn;
        std::function<MinimalErasedExecutor()> norm_alloc_fn;
    };
    std::shared_ptr<void> obj;
    const std::type_info* ti = &typeid(void);
    std::shared_ptr<VTable> vt;

    MinimalErasedExecutor() noexcept = default;

    template <typename Ex,
              typename = std::enable_if_t<!std::is_same_v<std::decay_t<Ex>, MinimalErasedExecutor>>>
    explicit MinimalErasedExecutor(Ex ex) {
        using D = std::decay_t<Ex>;
        auto sp = std::make_shared<D>(std::move(ex));
        obj = sp;
        ti = &typeid(D);
        vt = std::make_shared<VTable>();
        vt->exec_fn = [sp](std::function<void()> fn) {
            ::asio::post(*sp, std::move(fn));
        };
        if constexpr (::asio::can_prefer_v<const D&, ::asio::execution::allocator_t<void>>) {
            vt->norm_alloc_fn = [sp]() -> MinimalErasedExecutor {
                return MinimalErasedExecutor(::asio::prefer(*sp, ::asio::execution::allocator));
            };
        }
    }

    explicit operator bool() const noexcept { return static_cast<bool>(obj); }
    const std::type_info& target_type() const noexcept { return *ti; }
    template <typename T>
    const T* target() const noexcept {
        return (obj && *ti == typeid(T)) ? static_cast<const T*>(obj.get()) : nullptr;
    }
    bool operator==(const MinimalErasedExecutor& o) const noexcept { return obj == o.obj; }
    bool operator!=(const MinimalErasedExecutor& o) const noexcept { return obj != o.obj; }

    template <typename F>
    void execute(F&& f) const {
        auto sp_f = std::make_shared<std::decay_t<F>>(std::forward<F>(f));
        vt->exec_fn([sp_f = std::move(sp_f)]() mutable { (*sp_f)(); });
    }

    ::asio::execution_context& context() const noexcept {
        static ::asio::io_context dummy_ctx;
        return dummy_ctx;
    }

    MinimalErasedExecutor require(::asio::execution::blocking_t::never_t) const noexcept {
        return *this;
    }

    MinimalErasedExecutor prefer(::asio::execution::allocator_t<void>) const {
        return (vt && vt->norm_alloc_fn) ? vt->norm_alloc_fn() : MinimalErasedExecutor{};
    }
};

struct NonForwardingMinimalErasedExecutor {
    std::shared_ptr<void> obj;
    const std::type_info* ti = &typeid(void);
    std::shared_ptr<std::function<void(std::function<void()>)>> exec_fn;

    NonForwardingMinimalErasedExecutor() noexcept = default;

    template <typename Ex,
              typename = std::enable_if_t<!std::is_same_v<std::decay_t<Ex>, NonForwardingMinimalErasedExecutor>>>
    explicit NonForwardingMinimalErasedExecutor(Ex ex) {
        using D = std::decay_t<Ex>;
        auto sp = std::make_shared<D>(std::move(ex));
        obj = sp;
        ti = &typeid(D);
        exec_fn = std::make_shared<std::function<void(std::function<void()>)>>(
            [sp](std::function<void()> fn) { ::asio::post(*sp, std::move(fn)); });
    }

    explicit operator bool() const noexcept { return static_cast<bool>(obj); }
    const std::type_info& target_type() const noexcept { return *ti; }
    template <typename T>
    const T* target() const noexcept {
        return (obj && *ti == typeid(T)) ? static_cast<const T*>(obj.get()) : nullptr;
    }
    bool operator==(const NonForwardingMinimalErasedExecutor& o) const noexcept { return obj == o.obj; }
    bool operator!=(const NonForwardingMinimalErasedExecutor& o) const noexcept { return obj != o.obj; }

    ::asio::execution_context& context() const noexcept {
        static ::asio::io_context dummy_ctx;
        return dummy_ctx;
    }

    NonForwardingMinimalErasedExecutor require(::asio::execution::blocking_t::never_t) const noexcept {
        return *this;
    }

    template <typename F>
    void execute(F&& f) const {
        auto sp_f = std::make_shared<std::decay_t<F>>(std::forward<F>(f));
        (*exec_fn)([sp_f = std::move(sp_f)]() mutable { (*sp_f)(); });
    }
};

} // namespace

namespace sluice {
namespace asio {
namespace detail {
template <>
struct is_erased_asio_executor<MinimalErasedExecutor> : std::true_type {};
template <>
struct is_erased_asio_executor<NonForwardingMinimalErasedExecutor> : std::true_type {};
} // namespace detail
} // namespace asio
} // namespace sluice

namespace {

template <typename T>
struct StatefulNoPropAlloc {
    using value_type = T;
    using propagate_on_container_copy_assignment = std::false_type;
    using propagate_on_container_move_assignment = std::false_type;
    int id = 0;

    explicit StatefulNoPropAlloc(int i = 0) noexcept : id(i) {}
    template <typename U>
    StatefulNoPropAlloc(const StatefulNoPropAlloc<U>& o) noexcept : id(o.id) {}
    StatefulNoPropAlloc(const StatefulNoPropAlloc&) noexcept = default;
    StatefulNoPropAlloc(StatefulNoPropAlloc&&) noexcept = default;
    StatefulNoPropAlloc& operator=(const StatefulNoPropAlloc&) = delete;
    StatefulNoPropAlloc& operator=(StatefulNoPropAlloc&&) = delete;

    T* allocate(std::size_t n) { return std::allocator<T>{}.allocate(n); }
    void deallocate(T* p, std::size_t n) noexcept { std::allocator<T>{}.deallocate(p, n); }

    template <typename U>
    bool operator==(const StatefulNoPropAlloc<U>& o) const noexcept { return id == o.id; }
    template <typename U>
    bool operator!=(const StatefulNoPropAlloc<U>& o) const noexcept { return id != o.id; }
};

struct ThreadSafeSlotState {
    std::mutex mu;
    std::function<void(::asio::cancellation_type_t)> fn;
    std::atomic<bool> assigned{false};
};

struct ThreadSafeSlot {
    ThreadSafeSlotState* st = nullptr;
    bool is_connected() const noexcept { return st != nullptr; }
    template <typename F>
    void assign(F&& f) {
        std::lock_guard<std::mutex> lk(st->mu);
        st->fn = std::forward<F>(f);
        st->assigned.store(true, std::memory_order_release);
    }
    void clear() noexcept {
        std::lock_guard<std::mutex> lk(st->mu);
        st->fn = nullptr;
    }
    void emit(::asio::cancellation_type_t t) {
        std::function<void(::asio::cancellation_type_t)> copy;
        {
            std::lock_guard<std::mutex> lk(st->mu);
            copy = st->fn;
        }
        if (copy) {
            copy(t);
        }
    }
};

struct SilentRejectExecutor {
    std::atomic<int>* calls = nullptr;
    bool operator==(const SilentRejectExecutor& o) const noexcept { return calls == o.calls; }
    bool operator!=(const SilentRejectExecutor& o) const noexcept { return calls != o.calls; }
    auto require(::asio::execution::blocking_t::never_t) const noexcept { return *this; }
    auto prefer(::asio::execution::blocking_t::never_t) const noexcept { return *this; }
    auto prefer(::asio::execution::outstanding_work_t::tracked_t) const noexcept { return *this; }
    auto prefer(::asio::execution::allocator_t<void>) const noexcept { return *this; }
    template <typename F>
    void execute(F&& f) const noexcept {
        calls->fetch_add(1, std::memory_order_acq_rel);
        // Silently drop/destroy f without throwing (mimics slc_engine_post != SLC_OK)
        auto dropped = std::forward<F>(f);
        (void)dropped;
    }
};

struct ClearTrackSlotState {
    std::atomic<int> clear_calls{0};
    std::function<void(::asio::cancellation_type_t)> fn;
};

struct ClearTrackSlot {
    ClearTrackSlotState* st = nullptr;
    bool is_connected() const noexcept { return st != nullptr; }
    template <typename F>
    void assign(F&& f) { st->fn = std::forward<F>(f); }
    void clear() noexcept {
        st->clear_calls.fetch_add(1, std::memory_order_acq_rel);
        st->fn = nullptr;
    }
};

void test_r2_p1_and_integ_regressions() {
    using namespace sluice::cxx;
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // P1-R2-B02: Real ::asio::post throwing inside L0 handoff MUST NOT UAF op or destroy
    // user leaf/payload on the L0 callback stack!
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    {
        auto lane_r = ResourceLane::create(eng, 1u, 0u);
        U_CHECK(lane_r.has_value());
        ResourceLane lane = std::move(*lane_r);

        struct L0ThrowCheckLeaf {
            std::shared_ptr<std::atomic<int>> dtor_count;
            std::shared_ptr<std::atomic<bool>> dtor_in_l0;
            L0ThrowCheckLeaf(std::shared_ptr<std::atomic<int>> c, std::shared_ptr<std::atomic<bool>> f)
                : dtor_count(std::move(c)), dtor_in_l0(std::move(f)) {}
            L0ThrowCheckLeaf(L0ThrowCheckLeaf&&) noexcept = default;
            ~L0ThrowCheckLeaf() noexcept {
                if (dtor_count) {
                    if (sluice::asio::detail::test_in_l0_done_cb_tls()) {
                        dtor_in_l0->store(true, std::memory_order_release);
                    }
                    dtor_count->fetch_add(1, std::memory_order_release);
                }
            }
            slc_err_t operator()(uint32_t, void*) noexcept { return SLC_OK; }
        };

        std::atomic<bool> holder_entered{false};
        std::atomic<bool> release_holder{false};
        std::thread holder([&]() {
            (void)lane.run_sync(LaneClass::fast, [&](uint32_t, void*) noexcept -> slc_err_t {
                holder_entered.store(true, std::memory_order_release);
                while (!release_holder.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                return SLC_OK;
            });
        });
        while (!holder_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        ::asio::io_context ioc;
        ThrowingPostExecState ex_st{&ioc, 1, 0};
        ThrowingPostExecutor throw_ex{&ex_st};

        auto dtor_cnt = std::make_shared<std::atomic<int>>(0);
        auto dtor_l0 = std::make_shared<std::atomic<bool>>(false);
        sluice::asio::LaneExOptions lopts{};
        lopts.assume_external_executor = true;
        sluice::asio::async_with_permit_ex(
            lane, LaneClass::fast, lopts,
            L0ThrowCheckLeaf(dtor_cnt, dtor_l0),
            ::asio::bind_executor(throw_ex, [](std::error_code, slc_err_t) {}));

        release_holder.store(true, std::memory_order_release);
        holder.join();
        // Zero-background-thread two-level delivery: attempt 1 throws, attempt 2 (default allocator)
        // succeeds on the same target executor -> handler & leaf destroy on ioc's domain!
        ioc.run();
        U_CHECK(!dtor_l0->load(std::memory_order_acquire));
        U_CHECK(dtor_cnt->load(std::memory_order_acquire) >= 1);
        U_CHECK(lane.close().has_value());
    }

    // p1a-B01: Silent rejection by executor::execute() (returns normally while destroying dispatch)
    // MUST still reclaim OpRef, lease, and payload via rollback slot!
    {
        auto gate_r = ByteGate::create(eng, 128, 128, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        auto hold = gate.try_acquire(LaneClass::fast, 128);
        U_CHECK(hold.has_value());

        std::atomic<int> reject_calls{0};
        SilentRejectExecutor rej_ex{&reject_calls};
        auto payload_alive = std::make_shared<int>(99);
        std::weak_ptr<int> weak_pl = payload_alive;
        BoundedCtrlPool cpool;
        sluice::asio::AcquireExOptions opts{};
        opts.op_pool = cpool.make();
        opts.assume_external_executor = true;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_executor(rej_ex, [p = payload_alive](std::error_code, Lease) { (void)p; }));
        payload_alive.reset();
        U_CHECK(!weak_pl.expired());

        // Release hold -> pending completion hits silent reject x2 -> MUST reclaim lease & payload!
        U_CHECK(hold->reset().has_value());
        U_CHECK(reject_calls.load(std::memory_order_acquire) == 2);
        U_CHECK(weak_pl.expired());
        // Lease MUST have been returned to gate!
        auto verify_hold = gate.try_acquire(LaneClass::fast, 128);
        U_CHECK(verify_hold.has_value());
        U_CHECK(verify_hold->reset().has_value());
        U_CHECK(gate.close().has_value());
    }

    // p1a-B05: Unexecuted dispatch destroyed on abandoned queue outside target domain MUST NOT
    // invoke foreign-domain slot.clear()!
    {
        auto gate_r = ByteGate::create(eng, 128, 128, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        auto hold = gate.try_acquire(LaneClass::fast, 128);
        U_CHECK(hold.has_value());

        ClearTrackSlotState cts{};
        {
            ::asio::io_context abandoned_ioc;
            auto inner_h = ::asio::bind_executor(
                abandoned_ioc.get_executor(), [](std::error_code, Lease) {});
            struct CustomSlotH {
                decltype(inner_h) inner;
                ClearTrackSlot s;
                using executor_type = ::asio::associated_executor_t<decltype(inner_h)>;
                using cancellation_slot_type = ClearTrackSlot;
                executor_type get_executor() const noexcept { return ::asio::get_associated_executor(inner); }
                cancellation_slot_type get_cancellation_slot() const noexcept { return s; }
                void operator()(std::error_code ec, Lease l) { inner(ec, std::move(l)); }
            };
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
                CustomSlotH{std::move(inner_h), ClearTrackSlot{&cts}});
            // Complete pending -> posted onto abandoned_ioc, then abandoned_ioc destroyed WITHOUT run()!
            U_CHECK(hold->reset().has_value());
        }
        // Foreign-domain slot.clear() MUST NOT have been called when abandoned_ioc dropped queued op!
        U_CHECK(cts.clear_calls.load(std::memory_order_acquire) == 0);
        // Lease MUST still have been returned to gate!
        auto verify_hold = gate.try_acquire(LaneClass::fast, 128);
        U_CHECK(verify_hold.has_value());
        U_CHECK(verify_hold->reset().has_value());
        cts.fn = nullptr;
        U_CHECK(gate.close().has_value());
    }

    // P1-R4-B04: Dual-context isolation — op A's fallback completion & slot.clear()
    // MUST execute on context A's thread, NEVER on unrelated thread B!
    {
        auto gate_r = ByteGate::create(eng, 128, 128, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        auto hold = gate.try_acquire(LaneClass::fast, 128);
        U_CHECK(hold.has_value());

        ::asio::io_context ioc_a;
        ThrowingPostExecState ex_a_st{&ioc_a, 1, 0};
        ThrowingPostExecutor ex_a{&ex_a_st};

        std::atomic<std::thread::id> dtor_tid{};
        std::atomic<bool> dtor_ran{false};
        struct DomainTracker {
            std::atomic<std::thread::id>* tid;
            std::atomic<bool>* ran;
            DomainTracker(std::atomic<std::thread::id>* t, std::atomic<bool>* r) noexcept : tid(t), ran(r) {}
            DomainTracker(DomainTracker&& o) noexcept : tid(o.tid), ran(o.ran) { o.tid = nullptr; o.ran = nullptr; }
            ~DomainTracker() noexcept {
                if (tid != nullptr && ran != nullptr) {
                    tid->store(std::this_thread::get_id(), std::memory_order_release);
                    ran->store(true, std::memory_order_release);
                }
            }
        };

        ::asio::cancellation_signal sig_a;
        BoundedCtrlPool cpool_a;
        sluice::asio::AcquireExOptions opts_a{};
        opts_a.op_pool = cpool_a.make();
        opts_a.assume_external_executor = true;
        bool a_completed = false;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts_a,
            ::asio::bind_cancellation_slot(
                sig_a.slot(),
                ::asio::bind_executor(
                    ex_a,
                    [&, tr = DomainTracker(&dtor_tid, &dtor_ran)](std::error_code ec, Lease l) mutable {
                        U_CHECK(!ec && l.valid());
                        U_CHECK(l.reset().has_value());
                        a_completed = true;
                    })));

        // Release hold so op A completes pending, hits 1st throwing post, and falls back to 2nd post on ioc_a.
        U_CHECK(hold->reset().has_value());
        U_CHECK(ex_a_st.execute_calls.load(std::memory_order_acquire) == 2);

        // Unrelated thread B runs an immediate completion on its own gate/io_context: MUST NOT touch op A!
        std::atomic<bool> b_finished{false};
        std::atomic<bool> allow_b_exit{false};
        std::thread::id tid_b{};
        std::thread thread_b([&]() {
            tid_b = std::this_thread::get_id();
            auto g_b = ByteGate::create(eng, 256, 64, true);
            U_CHECK(g_b.has_value());
            ::asio::io_context ioc_b;
            bool b_ok = false;
            sluice::asio::async_acquire_ex(
                *g_b, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
                ::asio::bind_executor(ioc_b.get_executor(), [&](std::error_code ec, Lease l) {
                    U_CHECK(!ec && l.valid());
                    (void)l.reset();
                    b_ok = true;
                }));
            ioc_b.run();
            U_CHECK(b_ok);
            U_CHECK(g_b->close().has_value());
            b_finished.store(true, std::memory_order_release);
            while (!allow_b_exit.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        });
        while (!b_finished.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        // Op A MUST NOT have been destroyed by thread B!
        U_CHECK(!dtor_ran.load(std::memory_order_acquire));

        // Now run ioc_a on thread A (while thread_b is still alive so pthread_t cannot be reused)
        // -> op A's completion & slot.clear() execute on thread A!
        std::thread::id tid_a{};
        std::thread thread_a([&]() {
            tid_a = std::this_thread::get_id();
            ioc_a.run();
        });
        thread_a.join();
        allow_b_exit.store(true, std::memory_order_release);
        thread_b.join();
        U_CHECK(a_completed);
        U_CHECK(dtor_ran.load(std::memory_order_acquire));
        U_CHECK(dtor_tid.load(std::memory_order_acquire) == tid_a);
        U_CHECK(dtor_tid.load(std::memory_order_acquire) != tid_b);
        U_CHECK(!sig_a.slot().has_handler());
        // Gate token was returned and 1-slot pool was freed!
        auto verify_hold = gate.try_acquire(LaneClass::fast, 128);
        U_CHECK(verify_hold.has_value());
        U_CHECK(verify_hold->reset().has_value());
        U_CHECK(gate.close().has_value());
    }
#endif

    // P1-R3-M02: Retained ThreadSafeSlot snapshot MUST NOT cause Op A cleanup to clear Op B's proxy!
    {
        auto gate_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        ThreadSafeSlotState tss{};
        ThreadSafeSlot ts_slot{&tss};

        bool a_done = false;
        auto h_a = ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
            U_CHECK(!ec && l.valid());
            (void)l.reset();
            a_done = true;
        });
        struct CustomTsHandler {
            decltype(h_a) inner;
            ThreadSafeSlot s;
            using executor_type = ::asio::associated_executor_t<decltype(h_a)>;
            using cancellation_slot_type = ThreadSafeSlot;
            executor_type get_executor() const noexcept { return ::asio::get_associated_executor(inner); }
            cancellation_slot_type get_cancellation_slot() const noexcept { return s; }
            void operator()(std::error_code ec, Lease l) { inner(ec, std::move(l)); }
        };
        sluice::asio::async_acquire_ex(gate, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
                                       CustomTsHandler{std::move(h_a), ts_slot});
        // Take a snapshot of Op A's CancelProxy (as ThreadSafeSlot::emit does), then rebind slot to B!
        std::function<void(::asio::cancellation_type_t)> snapshot_a;
        {
            std::lock_guard<std::mutex> lk(tss.mu);
            snapshot_a = tss.fn;
        }
        std::atomic<bool> b_called{false};
        ts_slot.assign([&](::asio::cancellation_type_t) { b_called.store(true, std::memory_order_release); });
        // Run Op A completion while snapshot_a is STILL alive!
        ioc.run();
        U_CHECK(a_done);
        // Op A MUST NOT have cleared B's handler in ts_slot!
        ts_slot.emit(::asio::cancellation_type::terminal);
        U_CHECK(b_called.load(std::memory_order_acquire));
        snapshot_a = nullptr;
        U_CHECK(gate.close().has_value());
    }

    // P1-R2-B03: Real ::asio::post throwing on immediate completion MUST clear CancelProxy
    // so 1-slot OpControlAllocator is immediately reusable!
    {
        auto gate_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        ::asio::io_context ioc;
        ThrowingPostExecState ex_st{&ioc, 1, 0};
        ThrowingPostExecutor throw_ex{&ex_st};

        BoundedCtrlPool cpool;
        sluice::asio::AcquireExOptions opts{};
        opts.op_pool = cpool.make();
        opts.assume_external_executor = true;

        ::asio::cancellation_signal sig;
        bool threw = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts,
                ::asio::bind_cancellation_slot(
                    sig.slot(),
                    ::asio::bind_executor(throw_ex, [](std::error_code, Lease) {})));
        } catch (const std::bad_alloc&) {
            threw = true;
        }
        U_CHECK(threw);
        U_CHECK(ex_st.execute_calls.load(std::memory_order_acquire) == 1);
        bool second_ok = false;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_cancellation_slot(
                sig.slot(),
                ::asio::bind_executor(throw_ex, [&](std::error_code ec, Lease l) {
                    U_CHECK(!ec && l.valid());
                    U_CHECK(l.reset().has_value());
                    second_ok = true;
                })));
        ioc.run();
        U_CHECK(second_ok);
        U_CHECK(gate.close().has_value());
    }

    // P1-R2-M01: Immediate completion racing with concurrent CancelProxy::operator()
    // using a mutex-protected custom cancel slot (TSan clean, exercises handoff holder drain).
    {
        auto gate_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        for (int i = 0; i < 64; ++i) {
            ioc.restart();
            ThreadSafeSlotState slot_st;
            ThreadSafeSlot ts_slot{&slot_st};
            std::atomic<bool> stop_canceller{false};
            std::thread canceller([&]() {
                while (!slot_st.assigned.load(std::memory_order_acquire) &&
                       !stop_canceller.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                ts_slot.emit(::asio::cancellation_type::terminal);
            });
            bool done = false;
            sluice::asio::AcquireExOptions opts{};
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts,
                ::asio::bind_cancellation_slot(
                    ts_slot,
                    ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                        if (!ec && l.valid()) {
                            U_CHECK(l.reset().has_value());
                        }
                        done = true;
                    })));
            stop_canceller.store(true, std::memory_order_release);
            canceller.join();
            ioc.run();
            U_CHECK(done);
        }
        U_CHECK(gate.close().has_value());
    }

    // P1-R3-M03: True erased executors without query(outstanding_work_t):
    // (1) MinimalErasedExecutor wrapping non-default-allocator tracked sluice::asio::executor
    //     MUST hit the prefer(allocator) normalization branch (asio.hpp:is_tracked_sluice_executor).
    // (2) NonForwardingMinimalErasedExecutor (cannot prefer allocator) -> default reject,
    //     assume_external accept.
    {
        static_assert(sluice::asio::detail::is_erased_asio_executor<MinimalErasedExecutor>::value);
        static_assert(sluice::asio::detail::is_erased_asio_executor<NonForwardingMinimalErasedExecutor>::value);
#if defined(SLUICE_INTERNAL_ASIO_MOCK)
        static_assert(!::asio::can_query_v<const MinimalErasedExecutor&, ::asio::execution::outstanding_work_t>);
        static_assert(!::asio::can_query_v<const NonForwardingMinimalErasedExecutor&, ::asio::execution::outstanding_work_t>);
#endif

        auto slc_base = sluice::asio::make_executor(eng);
        auto slc_custom_tracked = ::asio::require(
            ::asio::require(slc_base, ::asio::execution::allocator(StatefulNoPropAlloc<char>(7))),
            ::asio::execution::outstanding_work.tracked);
        MinimalErasedExecutor erased_slc_tracked(slc_custom_tracked);
        U_CHECK(sluice::asio::detail::is_tracked_sluice_executor(erased_slc_tracked));

        auto slc_custom_untracked = ::asio::require(
            slc_base, ::asio::execution::allocator(StatefulNoPropAlloc<char>(7)));
        MinimalErasedExecutor erased_slc_untracked(slc_custom_untracked);
        U_CHECK(!sluice::asio::detail::is_tracked_sluice_executor(erased_slc_untracked));

        NonForwardingMinimalErasedExecutor nonfwd_slc_tracked(slc_custom_tracked);
        U_CHECK(!sluice::asio::detail::is_tracked_sluice_executor(nonfwd_slc_tracked));

        auto gate_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        auto custom_ioc_ex = ::asio::require(
            ioc.get_executor(), ::asio::execution::allocator(StatefulNoPropAlloc<char>(9)));
        NonForwardingMinimalErasedExecutor unk_ex(custom_ioc_ex);

        bool default_rej = false;
        sluice::asio::AcquireExOptions opts_def{};
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts_def,
                ::asio::bind_executor(unk_ex, [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& e) {
            default_rej = (e.code() == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
        }
        U_CHECK(default_rej);

        bool ext_ok = false;
        sluice::asio::AcquireExOptions opts_ext{};
        opts_ext.assume_external_executor = true;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts_ext,
            ::asio::bind_executor(unk_ex, [&](std::error_code ec, Lease l) {
                U_CHECK(!ec && l.valid());
                U_CHECK(l.reset().has_value());
                ext_ok = true;
            }));
        ioc.run();
        U_CHECK(ext_ok);
        U_CHECK(gate.close().has_value());
    }

    // P1-R3-M01: PayloadOwner actually uses FancyPointerAlloc (kUseAssocAlloc == true)
    // and routes payload allocate/deallocate through FancyPointerAlloc!
    {
        auto gate_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        std::atomic<uint64_t> fancy_allocs{0u};
        std::atomic<uint64_t> fancy_deallocs{0u};
        FancyPointerAlloc<char> fa(&fancy_allocs, &fancy_deallocs);

        bool ok = false;
        auto inner_h = ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
            U_CHECK(!ec && l.valid());
            U_CHECK(l.reset().has_value());
            ok = true;
        });
        auto bound_h = ::asio::bind_allocator(fa, std::move(inner_h));
        using TestPayloadOwner = sluice::asio::detail::PayloadOwner<
            decltype(bound_h),
            std::decay_t<decltype(::asio::prefer(ioc.get_executor(), ::asio::execution::outstanding_work.tracked))>,
            FancyPointerAlloc<char>>;
        static_assert(TestPayloadOwner::kUseAssocAlloc,
                      "FancyPointerAlloc with nothrow FancyPtr must enable kUseAssocAlloc");

        sluice::asio::AcquireExOptions opts{};
        sluice::asio::async_acquire_ex(gate, LaneClass::fast, 64, opts, std::move(bound_h));
        ioc.run();
        U_CHECK(ok);
        U_CHECK(fancy_allocs.load(std::memory_order_acquire) >= 1u);
        U_CHECK(fancy_deallocs.load(std::memory_order_acquire) == fancy_allocs.load(std::memory_order_acquire));
        U_CHECK(gate.close().has_value());
    }

    // P1-R2-M05: Two unequal stateful allocators with POCCA=false / POCMA=false
    {
        auto base = sluice::asio::make_executor(eng);
        auto ex1 = ::asio::require(base, ::asio::execution::allocator(StatefulNoPropAlloc<char>(11)));
        auto ex2 = ::asio::require(base, ::asio::execution::allocator(StatefulNoPropAlloc<char>(22)));
        auto ex3 = ::asio::require(base, ::asio::execution::allocator(StatefulNoPropAlloc<char>(33)));
        U_CHECK(::asio::query(ex1, ::asio::execution::allocator).id == 11);
        ex1 = ex2;
        U_CHECK(::asio::query(ex1, ::asio::execution::allocator).id == 22);
        ex1 = std::move(ex3);
        U_CHECK(::asio::query(ex1, ::asio::execution::allocator).id == 33);
    }

    // Integ-B-01: Legacy try_acquire(..., LeaseGuard& out_lease) MUST reject non-empty out_lease
    // with SLC_ERR_INVALID_ARG without releasing old lease or changing original gate occupancy!
    {
        auto g1_r = ByteGate::create(eng, 256, 64, true);
        auto g2_r = ByteGate::create(eng, 256, 64, true);
        U_CHECK(g1_r.has_value() && g2_r.has_value());
        ByteGate g1 = std::move(*g1_r);
        ByteGate g2 = std::move(*g2_r);
        sluice::ByteGate lg1(g1.native_handle());
        sluice::ByteGate lg2(g2.native_handle());

        sluice::LeaseGuard held;
        U_CHECK(sluice::asio::try_acquire(lg1, nullptr, 0u, SLC_LANE_FAST, 256, held) == SLC_OK);
        U_CHECK(static_cast<bool>(held));
        const slc_lease_token_t orig_tok = held.token();

        U_CHECK(sluice::asio::try_acquire(lg2, nullptr, 0u, SLC_LANE_FAST, 64, held) == SLC_ERR_INVALID_ARG);
        U_CHECK(static_cast<bool>(held));
        U_CHECK(held.token() == orig_tok);
        auto g1_probe = sluice::asio::try_acquire(g1, LaneClass::fast, 64);
        U_CHECK(!g1_probe.has_value() && g1_probe.error() == Error::busy);

        held.reset();
        (void)lg1.release();
        (void)lg2.release();
        U_CHECK(g1.close().has_value());
        U_CHECK(g2.close().has_value());
    }

    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_r2_p1_and_integ_regressions\n");
}

struct PreferBlockingNeverThrowExecutor {
    ::asio::io_context* ioc = nullptr;

    ::asio::io_context& context() const noexcept { return *ioc; }
    ::asio::io_context& query(::asio::execution::context_t) const noexcept { return *ioc; }
    PreferBlockingNeverThrowExecutor prefer(::asio::execution::outstanding_work_t::tracked_t) const noexcept {
        return *this;
    }
    PreferBlockingNeverThrowExecutor require(::asio::execution::blocking_t::never_t) const {
        throw std::bad_alloc();
    }
    PreferBlockingNeverThrowExecutor prefer(::asio::execution::blocking_t::never_t) const {
        throw std::bad_alloc();
    }
    template <typename Fn>
    void execute(Fn&& f) const {
        ioc->get_executor().execute(std::forward<Fn>(f));
    }
    [[maybe_unused]] friend bool operator==(const PreferBlockingNeverThrowExecutor& a,
                           const PreferBlockingNeverThrowExecutor& b) noexcept {
        return a.ioc == b.ioc;
    }
    [[maybe_unused]] friend bool operator!=(const PreferBlockingNeverThrowExecutor& a,
                           const PreferBlockingNeverThrowExecutor& b) noexcept {
        return a.ioc != b.ioc;
    }
};

void test_r5_p1_block_regressions() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

#if defined(SLUICE_INTERNAL_ASIO_MOCK)
    // p1-B1: Idle gate (immediate path) + executor that silently drops ONLY the 1st submission
    // MUST NOT silently return success; it MUST report an explicit synchronous failure, clear
    // owned cancel slot, invoke handler 0 times, and return the full acquired gate quota!
    {
        auto gate_r = ByteGate::create(eng, 128, 128, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        ioc.test_set_silent_drop_next(1); // Only rejects 1st submit; 2nd would succeed!

        ::asio::cancellation_signal sig;
        int handler_calls = 0;
        bool threw = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 128, sluice::asio::AcquireExOptions{},
                ::asio::bind_cancellation_slot(
                    sig.slot(),
                    ::asio::bind_executor(ioc.get_executor(), [&](std::error_code, Lease) {
                        ++handler_calls;
                    })));
        } catch (const ::asio::system_error& e) {
            threw = (e.code() == sluice::asio::make_error_code(SLC_ERR_INTERNAL));
        }
        U_CHECK(threw);
        ioc.run();
        U_CHECK(handler_calls == 0);
        // Full 128B gate quota MUST have been returned!
        auto probe = gate.try_acquire(LaneClass::fast, 128);
        U_CHECK(probe.has_value());
        U_CHECK(probe->reset().has_value());
        U_CHECK(gate.close().has_value());
    }
#endif

    // p1-B2: Executor whose prefer(blocking.never) throws MUST propagate the exception cleanly
    // (NEVER std::terminate through a noexcept OpControl constructor) and leave op_pool at baseline!
    {
        auto gate_r = ByteGate::create(eng, 128, 128, true);
        U_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        ::asio::io_context ioc;
        PreferBlockingNeverThrowExecutor bad_ex{&ioc};

        // 1.3 async_acquire_ex with BoundedCtrlPool
        BoundedCtrlPool cpool;
        sluice::asio::AcquireExOptions opts{};
        opts.op_pool = cpool.make();
        opts.assume_external_executor = true;
        bool threw_ex = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts,
                ::asio::bind_executor(bad_ex, [](std::error_code, Lease) {}));
        } catch (const std::bad_alloc&) {
            threw_ex = true;
        }
        U_CHECK(threw_ex);
        U_CHECK(!cpool.in_use.load(std::memory_order_acquire));
        U_CHECK(cpool.allocs.load(std::memory_order_acquire) ==
                cpool.deallocs.load(std::memory_order_acquire));

        // 1.0 legacy async_acquire (AsyncAcquireOp)
        sluice::ByteGate lg(gate.native_handle());
        bool threw_10 = false;
        try {
            sluice::asio::async_acquire(
                lg, nullptr, 0u, SLC_LANE_FAST, 64,
                ::asio::bind_executor(bad_ex, [](slc_err_t, sluice::LeaseGuard) {}));
        } catch (const std::bad_alloc&) {
            threw_10 = true;
        }
        U_CHECK(threw_10);
        (void)lg.release();
        U_CHECK(gate.close().has_value());
    }

#if defined(SLUICE_INTERNAL_ASIO_MOCK)
    // p1-B3: Mock steady_timer StrandDispatchBase::execute_erased() throwing AFTER impl->push(node)
    // and BEFORE DrainInvoker enqueues MUST NOT dereference a moved-from shared_ptr, MUST destroy
    // the failed node cleanly, MUST NOT drop concurrently accepted strand tasks, and MUST leave
    // the strand usable for future posts!
    {
        ::asio::io_context ioc;
        auto st = ::asio::make_strand(ioc.get_executor());
        ::asio::steady_timer timer(st);

        auto timer_payload = std::make_shared<int>(55);
        std::weak_ptr<int> weak_timer_pl = timer_payload;
        static decltype(st)* g_b3_strand = nullptr;
        static std::atomic<int>* g_b3_concurrent_ran = nullptr;
        std::atomic<int> concurrent_ran{0};
        g_b3_strand = &st;
        g_b3_concurrent_ran = &concurrent_ran;

        timer.expires_after(std::chrono::milliseconds(1));
        timer.async_wait([p = std::move(timer_payload)](const std::error_code&) { (void)p; });

        // Inject failure right after impl->push(node) when timer completion tries to enqueue DrainInvoker:
        // also push a concurrent task onto the same strand right before throwing!
        ioc.test_set_before_execute_hook([](::asio::io_context*) {
            ::asio::post(*g_b3_strand, []() {
                g_b3_concurrent_ran->fetch_add(1, std::memory_order_release);
            });
            throw std::bad_alloc();
        });

        bool caught_throw = false;
        try {
            ioc.run();
        } catch (const std::bad_alloc&) {
            caught_throw = true;
        }
        U_CHECK(caught_throw);
        // Failed timer node MUST be destroyed cleanly (no leak)!
        U_CHECK(weak_timer_pl.expired());

        // Drain remaining queued tasks -> concurrently accepted task MUST STILL run!
        ioc.restart();
        ioc.run();
        U_CHECK(concurrent_ran.load(std::memory_order_acquire) == 1);

        // Strand MUST remain healthy for subsequent posts!
        ioc.restart();
        int follow_up = 0;
        ::asio::post(st, [&]() { ++follow_up; });
        ioc.run();
        U_CHECK(follow_up == 1);
        g_b3_strand = nullptr;
        g_b3_concurrent_ran = nullptr;
    }
#endif

    // p1-F1: Mock strand handler throwing an exception MUST NOT leave running=true wedged!
    // (a) With an already-queued 2nd task before exception + newly posted 3rd task after exception -> BOTH execute.
    // (b) With an empty queue at exception -> running resets to false so a subsequent task executes.
    {
        ::asio::io_context ioc;
        auto st = ::asio::make_strand(ioc.get_executor());
        int ran_pre_queued = 0;
        int ran_post_new = 0;
        ::asio::post(st, []() { throw std::runtime_error("p1-F1 strand throw with queued"); });
        ::asio::post(st, [&]() { ++ran_pre_queued; });

        bool caught = false;
        try {
            ioc.run();
        } catch (const std::runtime_error&) {
            caught = true;
        }
        U_CHECK(caught);

        ::asio::post(st, [&]() { ++ran_post_new; });
        ioc.restart();
        ioc.run();
        U_CHECK(ran_pre_queued == 1);
        U_CHECK(ran_post_new == 1);

        // (b) Single throwing handler (empty queue on exception) -> resets running=false for later posts
        ioc.restart();
        int ran_after_empty_throw = 0;
        ::asio::post(st, []() { throw std::runtime_error("p1-F1 strand throw empty queue"); });
        bool caught2 = false;
        try {
            ioc.run();
        } catch (const std::runtime_error&) {
            caught2 = true;
        }
        U_CHECK(caught2);
        ioc.restart();
        ::asio::post(st, [&]() { ++ran_after_empty_throw; });
        ioc.run();
        U_CHECK(ran_after_empty_throw == 1);
    }

    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_r5_p1_block_regressions\n");
}

struct PreferOnlyInlineExecutor {
    std::atomic<int>* inline_calls = nullptr;
    PreferOnlyInlineExecutor prefer(::asio::execution::blocking_t::never_t) const noexcept { return *this; }
    PreferOnlyInlineExecutor prefer(::asio::execution::outstanding_work_t::tracked_t) const noexcept { return *this; }
    template <typename F>
    void execute(F&& f) const {
        if (inline_calls != nullptr) {
            inline_calls->fetch_add(1, std::memory_order_relaxed);
        }
        std::forward<F>(f)();
    }
    [[maybe_unused]] friend bool operator==(const PreferOnlyInlineExecutor& a, const PreferOnlyInlineExecutor& b) noexcept {
        return a.inline_calls == b.inline_calls;
    }
    [[maybe_unused]] friend bool operator!=(const PreferOnlyInlineExecutor& a, const PreferOnlyInlineExecutor& b) noexcept {
        return !(a == b);
    }
};

// R2 P1-F2 negative control: non-TS type with a fake .post(...) member MUST NOT bypass the gate!
struct FakeNonTsPostExecutor {
    void post(void (*f)(), std::allocator<void>) const { f(); }
    [[maybe_unused]] friend bool operator==(const FakeNonTsPostExecutor&, const FakeNonTsPostExecutor&) noexcept {
        return true;
    }
    [[maybe_unused]] friend bool operator!=(const FakeNonTsPostExecutor&, const FakeNonTsPostExecutor&) noexcept {
        return false;
    }
};

// R2 P1-F3 positive control: E -> Q distinct type on require(blocking.never), where Q has
// execute() but intentionally does NOT expose require(blocking.never) a second time!
struct DistinctBlockingNeverQ {
    ::asio::io_context* ioc = nullptr;
    template <typename F>
    void execute(F&& f) const {
        ::asio::post(ioc->get_executor(), std::forward<F>(f));
    }
    [[maybe_unused]] friend bool operator==(const DistinctBlockingNeverQ& a, const DistinctBlockingNeverQ& b) noexcept {
        return a.ioc == b.ioc;
    }
    [[maybe_unused]] friend bool operator!=(const DistinctBlockingNeverQ& a, const DistinctBlockingNeverQ& b) noexcept {
        return a.ioc != b.ioc;
    }
};

struct DistinctRequireNeverExec {
    ::asio::io_context* ioc = nullptr;
    DistinctBlockingNeverQ require(::asio::execution::blocking_t::never_t) const noexcept {
        return DistinctBlockingNeverQ{ioc};
    }
    DistinctRequireNeverExec prefer(::asio::execution::outstanding_work_t::tracked_t) const noexcept {
        return *this;
    }
    template <typename F>
    void execute(F&& f) const {
        ::asio::post(ioc->get_executor(), std::forward<F>(f));
    }
    [[maybe_unused]] friend bool operator==(const DistinctRequireNeverExec& a, const DistinctRequireNeverExec& b) noexcept {
        return a.ioc == b.ioc;
    }
    [[maybe_unused]] friend bool operator!=(const DistinctRequireNeverExec& a, const DistinctRequireNeverExec& b) noexcept {
        return a.ioc != b.ioc;
    }
};

#if !defined(SLUICE_INTERNAL_ASIO_MOCK)
// R2 P1-F2 positive control: genuine Networking TS legacy executor (asio::is_executor == true,
// no P0443 execute/require).
struct GenuineLegacyTsExecutor {
    ::asio::io_context* ioc = nullptr;
    ::asio::execution_context& context() const noexcept { return *ioc; }
    void on_work_started() const noexcept {}
    void on_work_finished() const noexcept {}
    template <typename F, typename Alloc>
    void dispatch(F&& f, const Alloc&) const {
        ::asio::post(ioc->get_executor(), std::forward<F>(f));
    }
    template <typename F, typename Alloc>
    void post(F&& f, const Alloc&) const {
        ::asio::post(ioc->get_executor(), std::forward<F>(f));
    }
    template <typename F, typename Alloc>
    void defer(F&& f, const Alloc&) const {
        ::asio::post(ioc->get_executor(), std::forward<F>(f));
    }
    [[maybe_unused]] friend bool operator==(const GenuineLegacyTsExecutor& a, const GenuineLegacyTsExecutor& b) noexcept {
        return a.ioc == b.ioc;
    }
    [[maybe_unused]] friend bool operator!=(const GenuineLegacyTsExecutor& a, const GenuineLegacyTsExecutor& b) noexcept {
        return a.ioc != b.ioc;
    }
};

// R2 P1-F1 negative control: handler with uses_executor=true whose (executor_arg_t, Ex&, T&&)
// constructor is potentially throwing while its plain move constructor is noexcept!
struct UsesExecThrowingHandler {
    UsesExecThrowingHandler() noexcept = default;
    UsesExecThrowingHandler(UsesExecThrowingHandler&&) noexcept = default;
    UsesExecThrowingHandler(const UsesExecThrowingHandler&) noexcept = default;
    template <typename Ex>
    UsesExecThrowingHandler(::asio::executor_arg_t, Ex&, UsesExecThrowingHandler&&) noexcept(false) {}
    void operator()(std::error_code, Lease) {}
};
#endif

template <typename Ex, typename Fn, typename = void>
struct can_sluice_post_or_execute : std::false_type {};

template <typename Ex, typename Fn>
struct can_sluice_post_or_execute<
    Ex, Fn,
    std::void_t<decltype(sluice::asio::detail::post_or_execute(std::declval<Ex>(), std::declval<Fn>()))>>
    : std::true_type {};

} // namespace

#if !defined(SLUICE_INTERNAL_ASIO_MOCK)
namespace asio {
template <typename Ex>
struct uses_executor<UsesExecThrowingHandler, Ex> : std::true_type {};
} // namespace asio
#endif

namespace {

void test_v051_r1_b1_b4_regressions() {
    // B4 + R2 P1-F2 compile-time negative controls: prefer-only inline executor & fake non-TS .post
    // MUST be rejected!
    static_assert(!sluice::asio::detail::is_non_inline_postable_executor_v<PreferOnlyInlineExecutor>,
                  "B4: prefer-only inline executor must NOT satisfy is_non_inline_postable_executor_v");
    static_assert(!can_sluice_post_or_execute<PreferOnlyInlineExecutor, void (*)()>::value,
                  "B4: post_or_execute must reject prefer-only inline executor at compile time");
    static_assert(!sluice::asio::detail::is_non_inline_postable_executor_v<FakeNonTsPostExecutor, void (*)()>,
                  "P1-F2: non-TS type with fake .post() must NOT satisfy is_non_inline_postable_executor_v");
    static_assert(!can_sluice_post_or_execute<FakeNonTsPostExecutor, void (*)()>::value,
                  "P1-F2: post_or_execute must reject non-TS type with fake .post()");
    static_assert(sluice::asio::detail::is_non_inline_postable_executor_v<MinimalErasedExecutor>,
                  "B4: MinimalErasedExecutor with require(blocking.never) must be accepted");
    static_assert(sluice::asio::detail::is_non_inline_postable_executor_v<NonForwardingMinimalErasedExecutor>,
                  "B4: NonForwardingMinimalErasedExecutor with require(blocking.never) must be accepted");
    static_assert(sluice::asio::detail::is_non_inline_postable_executor_v<DistinctRequireNeverExec>,
                  "P1-F3: DistinctRequireNeverExec must be accepted");
    static_assert(!::asio::can_require_v<const DistinctBlockingNeverQ&, ::asio::execution::blocking_t::never_t>,
                  "P1-F3: Q must NOT itself expose require(blocking.never)");

#if !defined(SLUICE_INTERNAL_ASIO_MOCK)
    // R2 P1-F1 negative control: executor_binder with uses_executor=true and throwing
    // T(executor_arg_t, Ex&, T&&) MUST fall back to pinned path (!kUseAssocAlloc)!
    {
        using BoundThrowingH =
            ::asio::executor_binder<UsesExecThrowingHandler, ::asio::io_context::executor_type>;
        static_assert(!sluice::asio::detail::is_effectively_nothrow_move_constructible<BoundThrowingH>::value,
                      "P1-F1: uses_executor throwing ctor must NOT be treated as nothrow movable");
        using ThrowingOwner = sluice::asio::detail::PayloadOwner<
            BoundThrowingH, ::asio::io_context::executor_type, std::allocator<void>>;
        static_assert(!ThrowingOwner::kUseAssocAlloc,
                      "P1-F1: throwing uses_executor binder must fall back to pinned path (!kUseAssocAlloc)");
    }
    // R2 P1-F2 positive control: genuine Networking TS executor satisfies is_executor & gate
    static_assert(::asio::is_executor<GenuineLegacyTsExecutor>::value,
                  "P1-F2: GenuineLegacyTsExecutor must satisfy asio::is_executor");
    static_assert(sluice::asio::detail::is_non_inline_postable_executor_v<GenuineLegacyTsExecutor, void (*)()>,
                  "P1-F2: GenuineLegacyTsExecutor must satisfy is_non_inline_postable_executor_v");
#endif

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    U_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);
    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    U_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    // B1: verify_tracked_sluice_work + public callback & awaitable paths MUST accept
    // NonForwardingMinimalErasedExecutor wrapping a tracked sluice::asio::executor
    // even when real Asio's outstanding_work_t::static_query defaults to untracked!
    {
        auto slc_tracked = ::asio::require(
            sluice::asio::make_executor(eng),
            ::asio::execution::outstanding_work.tracked);
        NonForwardingMinimalErasedExecutor erased_tracked(slc_tracked);
        U_CHECK(sluice::asio::detail::is_tracked_sluice_executor(erased_tracked));
        U_CHECK(sluice::asio::detail::verify_tracked_sluice_work(erased_tracked, eng.native_handle(), true));
        U_CHECK(!sluice::asio::detail::verify_tracked_sluice_work(erased_tracked, eng.native_handle(), false));

        // Public callback path + non-reentrant verification (callback must NOT run inline on caller stack)
        const std::thread::id caller_tid = std::this_thread::get_id();
        std::atomic<bool> in_init_call{true};
        std::atomic<bool> ran_inline{false};
        std::atomic<bool> cb_done{false};
        sluice::asio::AcquireExOptions opts{};
        opts.target_engine = eng.native_handle();
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_executor(erased_tracked, [&](std::error_code ec, Lease l) {
                if (std::this_thread::get_id() == caller_tid &&
                    in_init_call.load(std::memory_order_acquire)) {
                    ran_inline.store(true, std::memory_order_release);
                }
                U_CHECK(!ec && l.valid());
                U_CHECK(l.reset().has_value());
                cb_done.store(true, std::memory_order_release);
            }));
        in_init_call.store(false, std::memory_order_release);
        const auto cb_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!cb_done.load(std::memory_order_acquire)) {
            U_CHECK(std::chrono::steady_clock::now() < cb_deadline);
            std::this_thread::yield();
        }
        U_CHECK(!ran_inline.load(std::memory_order_acquire));

#if defined(ASIO_HAS_CO_AWAIT)
        // Public awaitable path via co_spawn on NonForwardingMinimalErasedExecutor
        std::atomic<bool> coro_done{false};
#if defined(__GNUC__) && !defined(__clang__) && (__GNUC__ >= 16)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
        auto coro_fn = [&]() -> ::asio::awaitable<void, NonForwardingMinimalErasedExecutor> {
            sluice::asio::AcquireExOptions copts{};
            copts.target_engine = eng.native_handle();
            auto [ec, lease] = co_await sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, copts,
                ::asio::as_tuple(::asio::use_awaitable_t<NonForwardingMinimalErasedExecutor>{}));
            U_CHECK(!ec && lease.valid());
            U_CHECK(lease.reset().has_value());
            coro_done.store(true, std::memory_order_release);
        };
#if defined(__GNUC__) && !defined(__clang__) && (__GNUC__ >= 16)
#pragma GCC diagnostic pop
#endif
        ::asio::co_spawn(erased_tracked, coro_fn(), ::asio::detached);
        const auto coro_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!coro_done.load(std::memory_order_acquire)) {
            U_CHECK(std::chrono::steady_clock::now() < coro_deadline);
            std::this_thread::yield();
        }
#endif
    }

    // R2 P1-F3 runtime positive control: E -> Q distinct type on require(blocking.never)
    {
        ::asio::io_context ioc;
        DistinctRequireNeverExec ex{&ioc};
        sluice::asio::AcquireExOptions ext_opts{};
        ext_opts.assume_external_executor = true;
        bool ok = false;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, ext_opts,
            ::asio::bind_executor(ex, [&](std::error_code ec, Lease l) {
                U_CHECK(!ec && l.valid());
                U_CHECK(l.reset().has_value());
                ok = true;
            }));
        ioc.run();
        U_CHECK(ok);
    }

#if !defined(SLUICE_INTERNAL_ASIO_MOCK)
    // R2 P1-F2 runtime positive control: genuine legacy TS executor via async_acquire_ex
    {
        ::asio::io_context ioc;
        GenuineLegacyTsExecutor ts_ex{&ioc};
        sluice::asio::AcquireExOptions ext_opts{};
        ext_opts.assume_external_executor = true;
        bool ok = false;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, ext_opts,
            ::asio::bind_executor(ts_ex, [&](std::error_code ec, Lease l) {
                U_CHECK(!ec && l.valid());
                U_CHECK(l.reset().has_value());
                ok = true;
            }));
        ioc.run();
        U_CHECK(ok);
    }
#endif

    U_CHECK(gate.close().has_value());
    U_CHECK(eng.request_close().has_value());
    U_CHECK(eng.close().has_value());
    std::printf("[PASS] test_v051_r1_b1_b4_regressions\n");
}

} // namespace

int main() {
    test_b1_executor_pmr_dtor_order();
    test_b3_single_slot_and_strand_pool();
    test_b4_op_control_allocator();
    test_b5_rvalue_throwing_ex_and_coro_matrix();
    test_m5_zero_alloc_and_backlog_controls();
    test_typed_permit_and_type_mismatch();
    test_r1_p1_block_regressions();
    test_r2_p1_and_integ_regressions();
    test_r5_p1_block_regressions();
    test_v051_r1_b1_b4_regressions();
    std::printf("ALL test_v05_asio_upgrade checks passed!\n");
    return 0;
}
