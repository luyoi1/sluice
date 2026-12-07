#include <sluice/cxx.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <type_traits>
#include <utility>

#define W1CXX_CHECK(cond)                                                       \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "W1CXX CHECK FAILED at %s:%d: %s\n",           \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

namespace {

using namespace sluice::cxx;

struct DemoPermit {
    uint32_t id = 0u;
    int value = 7;
    explicit DemoPermit(uint32_t pid) noexcept : id(pid) {}
};

// SFINAE negative controls (C++17 & C++20 compatible)
template <typename T, typename = void>
struct has_permit_token_mode : std::false_type {};
template <typename T>
struct has_permit_token_mode<T, std::void_t<decltype(std::declval<T&>().permit_token_mode)>> : std::true_type {};

static_assert(!has_permit_token_mode<LaneConfig>::value,
              "M2: LaneConfig must NOT expose permit_token_mode");

template <typename T, typename = void>
struct can_call_permit_ctx : std::false_type {};
template <typename T>
struct can_call_permit_ctx<T, std::void_t<decltype(std::declval<T>().permit_ctx())>> : std::true_type {};

template <typename T, typename = void>
struct can_call_raw : std::false_type {};
template <typename T>
struct can_call_raw<T, std::void_t<decltype(std::declval<T>().raw())>> : std::true_type {};

template <typename T, typename = void>
struct can_call_get : std::false_type {};
template <typename T>
struct can_call_get<T, std::void_t<decltype(std::declval<T>().get())>> : std::true_type {};

template <typename T, typename = void>
struct can_deref : std::false_type {};
template <typename T>
struct can_deref<T, std::void_t<decltype(*std::declval<T>())>> : std::true_type {};

template <typename T, typename = void>
struct can_arrow : std::false_type {};
template <typename T>
struct can_arrow<T, std::void_t<decltype(std::declval<T>().operator->())>> : std::true_type {};

template <typename T, typename = void>
struct can_borrow_permit : std::false_type {};
template <typename T>
struct can_borrow_permit<T, std::void_t<decltype(std::declval<T>().permit())>> : std::true_type {};

template <typename T, typename = void>
struct can_take_permit_val : std::false_type {};
template <typename T>
struct can_take_permit_val<T, std::void_t<decltype(std::declval<T>().take_permit())>> : std::true_type {};

template <typename T, typename = void>
struct can_call_ref : std::false_type {};
template <typename T>
struct can_call_ref<T, std::void_t<decltype(std::declval<T>().ref())>> : std::true_type {};

template <typename T, typename = void>
struct can_call_run_sync : std::false_type {};
template <typename T>
struct can_call_run_sync<T, std::void_t<decltype(std::declval<T>().run_sync_raw(LaneClass::fast, nullptr))>> : std::true_type {};

// m2: PermitGuard borrowing accessors lvalue-only
static_assert(can_call_permit_ctx<const PermitGuard&>::value, "lvalue PermitGuard::permit_ctx must work");
static_assert(!can_call_permit_ctx<PermitGuard&&>::value, "rvalue PermitGuard::permit_ctx must be deleted");
static_assert(!can_call_permit_ctx<const PermitGuard&&>::value, "const rvalue PermitGuard::permit_ctx must be deleted");
static_assert(can_call_raw<const PermitGuard&>::value, "lvalue PermitGuard::raw must work");
static_assert(!can_call_raw<PermitGuard&&>::value, "rvalue PermitGuard::raw must be deleted");

// m2: TypedPermitGuard borrowing accessors lvalue-only
static_assert(can_call_get<const TypedPermitGuard<DemoPermit>&>::value, "lvalue get() must work");
static_assert(!can_call_get<TypedPermitGuard<DemoPermit>&&>::value, "rvalue get() must be deleted");
static_assert(can_deref<const TypedPermitGuard<DemoPermit>&>::value, "lvalue operator* must work");
static_assert(!can_deref<TypedPermitGuard<DemoPermit>&&>::value, "rvalue operator* must be deleted");
static_assert(can_arrow<const TypedPermitGuard<DemoPermit>&>::value, "lvalue operator-> must work");
static_assert(!can_arrow<TypedPermitGuard<DemoPermit>&&>::value, "rvalue operator-> must be deleted");

// R5-r2-m1: PermitAcquireOutcome & TypedPermitAcquireOutcome borrowing permit() lvalue-only, take_permit() ok on rvalue
static_assert(can_borrow_permit<PermitAcquireOutcome&>::value, "lvalue permit() must work");
static_assert(can_borrow_permit<const PermitAcquireOutcome&>::value, "const lvalue permit() must work");
static_assert(!can_borrow_permit<PermitAcquireOutcome&&>::value, "rvalue permit() must be deleted");
static_assert(!can_borrow_permit<const PermitAcquireOutcome&&>::value, "const rvalue permit() must be deleted");
static_assert(can_take_permit_val<PermitAcquireOutcome&&>::value, "rvalue take_permit() must work");

static_assert(can_borrow_permit<TypedPermitAcquireOutcome<DemoPermit>&>::value, "typed lvalue permit() must work");
static_assert(can_borrow_permit<const TypedPermitAcquireOutcome<DemoPermit>&>::value, "typed const lvalue permit() must work");
static_assert(!can_borrow_permit<TypedPermitAcquireOutcome<DemoPermit>&&>::value, "typed rvalue permit() must be deleted");
static_assert(!can_borrow_permit<const TypedPermitAcquireOutcome<DemoPermit>&&>::value, "typed const rvalue permit() must be deleted");
static_assert(can_take_permit_val<TypedPermitAcquireOutcome<DemoPermit>&&>::value, "typed rvalue take_permit() must work");

// R7-M02: Temporary Expected<Permit*> from real factory expressions must reject operator->()
// while preserving lvalue operator->(), by-value extraction, and legacy Expected<Other> rvalue operator->().
template <typename LaneT, typename = void>
struct can_rvalue_try_acquire_arrow_raw : std::false_type {};
template <typename LaneT>
struct can_rvalue_try_acquire_arrow_raw<
    LaneT,
    std::void_t<decltype(std::declval<LaneT&>().try_acquire_permit(LaneClass::fast)->raw())>>
    : std::true_type {};

template <typename LaneT, typename = void>
struct can_rvalue_try_acquire_arrow_get : std::false_type {};
template <typename LaneT>
struct can_rvalue_try_acquire_arrow_get<
    LaneT,
    std::void_t<decltype(std::declval<LaneT&>().try_acquire_permit(LaneClass::fast)->get())>>
    : std::true_type {};

template <typename LaneT, typename = void>
struct can_rvalue_acquire_async_arrow_permit : std::false_type {};
template <typename LaneT>
struct can_rvalue_acquire_async_arrow_permit<
    LaneT,
    std::void_t<decltype(std::declval<LaneT&>().acquire_permit_async(
        LaneClass::fast, std::declval<const OpAttrs&>(), std::declval<OpStorage&>())->permit())>>
    : std::true_type {};

template <typename LaneT, typename = void>
struct can_rvalue_acquire_async_take_permit : std::false_type {};
template <typename LaneT>
struct can_rvalue_acquire_async_take_permit<
    LaneT,
    std::void_t<decltype((*std::declval<LaneT&>().acquire_permit_async(
        LaneClass::fast, std::declval<const OpAttrs&>(), std::declval<OpStorage&>())).take_permit())>>
    : std::true_type {};

static_assert(!can_rvalue_try_acquire_arrow_raw<TokenLaneRef>::value,
              "M02: rvalue TokenLaneRef::try_acquire_permit()->raw() must be rejected");
static_assert(!can_rvalue_try_acquire_arrow_raw<TokenResourceLane>::value,
              "M02: rvalue TokenResourceLane::try_acquire_permit()->raw() must be rejected");
static_assert(!can_rvalue_try_acquire_arrow_get<TypedTokenLaneRef<DemoPermit>>::value,
              "M02: rvalue TypedTokenLaneRef::try_acquire_permit()->get() must be rejected");
static_assert(!can_rvalue_try_acquire_arrow_get<TypedTokenResourceLane<DemoPermit>>::value,
              "M02: rvalue TypedTokenResourceLane::try_acquire_permit()->get() must be rejected");
static_assert(!can_rvalue_acquire_async_arrow_permit<TokenLaneRef>::value,
              "M02: rvalue TokenLaneRef::acquire_permit_async()->permit() must be rejected");
static_assert(!can_rvalue_acquire_async_arrow_permit<TypedTokenLaneRef<DemoPermit>>::value,
              "M02: rvalue TypedTokenLaneRef::acquire_permit_async()->permit() must be rejected");
static_assert(can_rvalue_acquire_async_take_permit<TokenLaneRef>::value,
              "M02: (*acquire_permit_async(...)).take_permit() must remain allowed");
static_assert(can_rvalue_acquire_async_take_permit<TypedTokenLaneRef<DemoPermit>>::value,
              "M02: typed (*acquire_permit_async(...)).take_permit() must remain allowed");

// Named lvalue Expected<Permit*> still supports operator->()
static_assert(can_arrow<Expected<PermitGuard, Error>&>::value, "lvalue Expected<PermitGuard>::operator-> must work");
static_assert(can_arrow<const Expected<PermitGuard, Error>&>::value, "const lvalue Expected<PermitGuard>::operator-> must work");
static_assert(!can_arrow<Expected<PermitGuard, Error>&&>::value, "rvalue Expected<PermitGuard>::operator-> must be deleted");
static_assert(!can_arrow<const Expected<PermitGuard, Error>&&>::value, "const rvalue Expected<PermitGuard>::operator-> must be deleted");
static_assert(!can_arrow<Expected<TypedPermitGuard<DemoPermit>, Error>&&>::value, "rvalue Expected<TypedPermitGuard>::operator-> must be deleted");
static_assert(!can_arrow<Expected<PermitAcquireOutcome, Error>&&>::value, "rvalue Expected<PermitAcquireOutcome>::operator-> must be deleted");
static_assert(!can_arrow<Expected<TypedPermitAcquireOutcome<DemoPermit>, Error>&&>::value, "rvalue Expected<TypedPermitAcquireOutcome>::operator-> must be deleted");
// Backward compatibility: non-permit Expected<T, E> preserves original non-template operator->()
// member function pointer signatures as well as rvalue operator->().
static_assert(can_arrow<Expected<DemoPermit, Error>&&>::value, "legacy Expected<Other>::operator-> on rvalue must remain allowed");
constexpr auto kLegacyArrowMut = static_cast<int* (Expected<int>::*)() noexcept>(&Expected<int>::operator->);
constexpr auto kLegacyArrowConst = static_cast<const int* (Expected<int>::*)() const noexcept>(&Expected<int>::operator->);
static_assert(std::is_same_v<decltype(kLegacyArrowMut), int* (Expected<int>::* const)() noexcept> &&
                  std::is_same_v<decltype(kLegacyArrowConst), const int* (Expected<int>::* const)() const noexcept>,
              "M02: Expected<int>::operator-> must preserve exact legacy member pointer signatures");
static_assert(std::is_trivially_copyable_v<Expected<int>>,
              "M02: Expected<int> must remain trivially copyable");

// Rvalue owner ref() deleted & cross-mode API blocked at compile time
static_assert(can_call_ref<const TokenResourceLane&>::value, "lvalue TokenResourceLane::ref must work");
static_assert(!can_call_ref<TokenResourceLane&&>::value, "rvalue TokenResourceLane::ref must be deleted");
static_assert(can_call_ref<const TypedTokenResourceLane<DemoPermit>&>::value, "lvalue TypedTokenResourceLane::ref must work");
static_assert(!can_call_ref<TypedTokenResourceLane<DemoPermit>&&>::value, "rvalue TypedTokenResourceLane::ref must be deleted");
static_assert(!can_call_run_sync<TokenLaneRef>::value, "TokenLaneRef must not expose run_sync");
static_assert(!can_call_run_sync<TokenResourceLane>::value, "TokenResourceLane must not expose run_sync");

// Layout pins
static_assert(sizeof(TaskNode) == 128u && alignof(TaskNode) >= 8u, "TaskNode layout pin");
static_assert(sizeof(CqEvent) == 40u, "CqEvent must remain 40 bytes");
static_assert(sizeof(TokenLaneRef) == sizeof(slc_lane_t), "TokenLaneRef layout pin");
static_assert(sizeof(TokenResourceLane) == sizeof(slc_lane_t), "TokenResourceLane layout pin");
static_assert(sizeof(TypedTokenLaneRef<DemoPermit>) == sizeof(slc_lane_t), "TypedTokenLaneRef layout pin");
static_assert(sizeof(TypedTokenResourceLane<DemoPermit>) == sizeof(slc_lane_t), "TypedTokenResourceLane layout pin");

} // namespace

int main() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    W1CXX_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // 1. TaskNode + Engine::post_node + TaskGroup::submit_node (under SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    {
        TaskNode node{};
        std::atomic<int> count{0};
        InPlaceTaskStorage<64u> slot{};
        W1CXX_CHECK(eng.post_node(node, slot, Priority::p1_compute, LaneClass::fast,
                                  [&count]() noexcept { count.fetch_add(1, std::memory_order_release); }).has_value());
        while (count.load(std::memory_order_acquire) == 0 || !slot.is_retired()) {
        }

        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        W1CXX_CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);

        GateConfig gcfg{};
        gcfg.total_bytes = 256;
        gcfg.prealloc_lease_slots = 4u;
        auto gate_r = ByteGate::create_ex(eng, gcfg);
        W1CXX_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        auto lease_r = gate.try_acquire(LaneClass::fast, 128);
        W1CXX_CHECK(lease_r.has_value());
        Lease lease = std::move(*lease_r);

        W1CXX_CHECK(grp.submit_node(node, slot, 0u, Priority::p1_compute, lease,
                                    [&count]() noexcept { count.fetch_add(1, std::memory_order_release); }).has_value());
        W1CXX_CHECK(!lease.valid());
        W1CXX_CHECK(grp.seal().has_value());
        W1CXX_CHECK(grp.wait_sync().has_value());
        W1CXX_CHECK(count.load() == 2);
        W1CXX_CHECK(gate.stats()->active_leases == 0u);
    }

    // 2. TypedTokenResourceLane + CheckedOpStorage + CqEvent::take_permit_unchecked failure safety
    {
        auto cq_r = CompletionQueue::create();
        W1CXX_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        auto ops = LaneOps::for_permit_with_id<DemoPermit>();
        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        auto lane_r = TypedTokenResourceLane<DemoPermit>::create_ex(eng, lcfg, ops);
        W1CXX_CHECK(lane_r.has_value());
        TypedTokenResourceLane<DemoPermit> lane = std::move(*lane_r);

        auto p0 = lane.try_acquire_permit(LaneClass::fast);
        W1CXX_CHECK(p0.has_value() && p0->valid() && p0->get()->id == 0u && p0->get()->value == 7);

        auto p_busy = lane.try_acquire_permit(LaneClass::fast);
        W1CXX_CHECK(!p_busy.has_value() && p_busy.error() == Error::busy);

        OpAttrs attrs{};
        attrs.cq = cq.ref();
        CheckedOpStorage cst{};
        auto out = lane.acquire_permit_async(LaneClass::fast, attrs, cst);
        W1CXX_CHECK(out.has_value() && out->is_pending() && cst.is_in_flight());

        W1CXX_CHECK(p0->reset().has_value());

        CqEvent ev_buf[2];
        auto drained = cq.drain(Span<CqEvent>(ev_buf, 2u));
        W1CXX_CHECK(drained.size() == 1u);
        cst.mark_retired();

        CqEvent& ev = drained.events[0];
        W1CXX_CHECK(ev.kind() == CqEventKind::lane_permit && ev.has_permit());

        // Passing null lane MUST fail without clearing raw_.lease!
        auto bad_typed = ev.take_permit_unchecked(TypedTokenLaneRef<DemoPermit>{});
        W1CXX_CHECK(!bad_typed.valid() && ev.has_permit());

        auto good_typed = ev.take_permit_unchecked(lane.ref());
        W1CXX_CHECK(good_typed.valid() && !ev.has_permit());
        W1CXX_CHECK(good_typed.get()->id == 0u && (*good_typed).value == 7);
        W1CXX_CHECK(good_typed.reset().has_value());
    }

    W1CXX_CHECK(eng.close(5000u).has_value());
    std::printf("test_v04_wave1_cxx_noexcept passed\n");
    return 0;
}
