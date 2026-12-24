#include <sluice/cxx.hpp>

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <type_traits>
#include <utility>

#define CXX_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

using namespace sluice::cxx;

// Size, layout & triviality invariants
static_assert(sizeof(Status) == sizeof(slc_err_t), "Status size");
static_assert(std::is_trivially_copyable_v<Status>, "Status trivial copy");
static_assert(std::is_trivially_destructible_v<Status>, "Status trivial dtor");

static_assert(sizeof(Span<int>) == 2u * sizeof(void*), "Dynamic Span size");
static_assert(std::is_trivially_copyable_v<Span<int>>, "Dynamic Span trivial");
static_assert(sizeof(Span<const uint64_t, 24>) == sizeof(void*), "Fixed Span size");
static_assert(std::is_trivially_copyable_v<Span<const uint64_t, 24>>, "Fixed Span trivial");

static_assert(sizeof(CqRef) == sizeof(void*), "CqRef size");
static_assert(sizeof(GroupRef) == sizeof(void*), "GroupRef size");
static_assert(sizeof(OpHandle) == sizeof(void*), "OpHandle size");
static_assert(sizeof(Lease) == 16u, "Lease size");
static_assert(sizeof(Engine) == sizeof(detail::EngineLayoutCheck), "Engine size");
static_assert(sizeof(ByteGate) == sizeof(void*), "ByteGate size");
static_assert(sizeof(ResourceLane) == sizeof(void*), "ResourceLane size");
static_assert(sizeof(OrderedCommitter) == sizeof(void*), "OrderedCommitter size");
static_assert(sizeof(TaskGroup) == sizeof(void*), "TaskGroup size");
static_assert(sizeof(CompletionQueue) == sizeof(void*), "CompletionQueue size");
static_assert(sizeof(TrackedOpGuard) == sizeof(void*), "TrackedOpGuard size");
static_assert(sizeof(CqEvent) == 40u, "CqEvent size");
static_assert(!std::is_copy_constructible_v<CqEvent>, "CqEvent must not be copyable");
static_assert(!std::is_copy_assignable_v<CqEvent>, "CqEvent must not be copy assignable");
static_assert(!std::is_constructible_v<CqEvent, const slc_cq_event_t&>,
              "CqEvent must not allow public non-clearing construction from const raw event");
static_assert(std::is_nothrow_move_constructible_v<CqEvent>, "CqEvent nothrow move");
static_assert(std::is_nothrow_move_assignable_v<CqEvent>, "CqEvent nothrow move assign");
static_assert(std::is_trivially_copyable_v<LaneRunOutcome>, "LaneRunOutcome trivial");

static_assert(sizeof(OpStorage) == 256u, "OpStorage invariant 256B across Debug and Release");
static_assert(sizeof(CqNode) == 48u, "CqNode invariant 48B across Debug and Release");
static_assert(sizeof(CheckedOpStorage) > sizeof(OpStorage), "CheckedOpStorage wraps OpStorage");
static_assert(sizeof(CheckedCqNode) > sizeof(CqNode), "CheckedCqNode wraps CqNode");

// Expected throw-safe assignment traits (M5)
struct ThrowingCopyThrowMove {
    ThrowingCopyThrowMove() noexcept = default;
    ThrowingCopyThrowMove(const ThrowingCopyThrowMove&) {}
    ThrowingCopyThrowMove(ThrowingCopyThrowMove&&) {}
    ThrowingCopyThrowMove& operator=(const ThrowingCopyThrowMove&) { return *this; }
    ThrowingCopyThrowMove& operator=(ThrowingCopyThrowMove&&) { return *this; }
};
struct ThrowingCopyNothrowMove {
    ThrowingCopyNothrowMove() noexcept = default;
    ThrowingCopyNothrowMove(const ThrowingCopyNothrowMove&) {}
    ThrowingCopyNothrowMove(ThrowingCopyNothrowMove&&) noexcept {}
    ThrowingCopyNothrowMove& operator=(const ThrowingCopyNothrowMove&) { return *this; }
    ThrowingCopyNothrowMove& operator=(ThrowingCopyNothrowMove&&) noexcept { return *this; }
};
struct NothrowMoveCtorThrowingMoveAssign {
    NothrowMoveCtorThrowingMoveAssign() noexcept = default;
    NothrowMoveCtorThrowingMoveAssign(NothrowMoveCtorThrowingMoveAssign&&) noexcept {}
    NothrowMoveCtorThrowingMoveAssign& operator=(NothrowMoveCtorThrowingMoveAssign&&) { return *this; }
};
static_assert(!std::is_copy_assignable_v<Expected<ThrowingCopyThrowMove, int>>,
              "Expected disables cross-branch unsafe copy assignment when move can throw");
static_assert(!std::is_move_assignable_v<Expected<ThrowingCopyThrowMove, int>>,
              "Expected disables cross-branch unsafe move assignment when move can throw");
static_assert(std::is_copy_assignable_v<Expected<ThrowingCopyNothrowMove, int>>,
              "Expected allows copy assignment when move ctor is nothrow");
static_assert(std::is_nothrow_move_assignable_v<Expected<ThrowingCopyNothrowMove, int>>,
              "Expected keeps nothrow move assignment when move ctor and assign are nothrow");
static_assert(std::is_move_assignable_v<Expected<NothrowMoveCtorThrowingMoveAssign, int>> &&
                  !std::is_nothrow_move_assignable_v<Expected<NothrowMoveCtorThrowingMoveAssign, int>>,
              "Expected move assignment is not nothrow when member move assignment can throw");

// Span lifetime & pointer-pair constraints (M6)
struct SpanBase {
    int a = 0;
};
struct SpanDerived : SpanBase {
    int b = 0;
};
struct FakeContigContainer {
    int* data() noexcept { return ptr; }
    std::size_t size() const noexcept { return 1u; }
    int* ptr = nullptr;
};
static_assert(!std::is_constructible_v<Span<const int>, std::array<int, 4>&&>,
              "Span rejects rvalue std::array");
static_assert(!std::is_constructible_v<Span<const int>, const std::array<int, 4>&&>,
              "Span rejects const rvalue std::array");
static_assert(!std::is_constructible_v<Span<const int>, FakeContigContainer&&>,
              "Span rejects rvalue generic container");
static_assert(!std::is_constructible_v<Span<int>, std::nullptr_t, std::nullptr_t>,
              "Span(first, last) rejects (nullptr, nullptr)");
static_assert(std::is_constructible_v<Span<int>, int*, int*>,
              "Span(first, last) accepts raw pointer pair");
static_assert(!std::is_constructible_v<Span<SpanBase>, SpanDerived(&)[2]>,
              "Span<Base> rejects Derived[2] array");
static_assert(!std::is_constructible_v<Span<SpanBase>, SpanDerived*, std::size_t>,
              "Span<Base>(ptr, count) rejects Derived* decay");
static_assert(!std::is_constructible_v<Span<SpanBase, 2>, SpanDerived*, std::size_t>,
              "Span<Base, 2>(ptr, count) rejects Derived* decay");
static_assert(!std::is_constructible_v<Span<SpanBase>, SpanDerived*, SpanDerived*>,
              "Span<Base>(first, last) rejects Derived* decay");
static_assert(std::is_constructible_v<Span<const int>, int*, std::size_t>,
              "Span<const int>(int*, size_t) accepts qualification conversion");
static_assert(std::is_constructible_v<Span<const int>, std::nullptr_t, std::size_t>,
              "Span<const int>(nullptr, size_t) accepts nullptr");
static_assert(std::is_constructible_v<Span<int>, std::nullptr_t, std::size_t>,
              "Span<int>(nullptr, size_t) accepts nullptr");

// Expected move-only & triviality invariants
static_assert(!std::is_copy_constructible_v<Expected<Engine, Error>>,
              "Expected<move-only> not copy constructible");
static_assert(!std::is_copy_assignable_v<Expected<Engine, Error>>,
              "Expected<move-only> not copy assignable");
static_assert(std::is_move_constructible_v<Expected<Engine, Error>>,
              "Expected<move-only> move constructible");
static_assert(std::is_move_assignable_v<Expected<Engine, Error>>,
              "Expected<move-only> move assignable");
static_assert(std::is_nothrow_move_constructible_v<Expected<Engine, Error>>,
              "Expected<move-only> nothrow move");
static_assert(std::is_nothrow_move_assignable_v<Expected<Engine, Error>>,
              "Expected<move-only> nothrow move assign");
static_assert(std::is_trivially_destructible_v<Expected<int, Error>>,
              "Expected<int, Error> trivially destructible");
static_assert(std::is_aggregate_v<EngineConfig> && std::is_aggregate_v<GateConfig> &&
                  std::is_aggregate_v<LaneConfig> && std::is_aggregate_v<CqConfig> &&
                  std::is_aggregate_v<OpAttrs>,
              "Config structs must remain aggregates");

// FORBID_HEAP_ALLOC invariants
static_assert(SLUICE_CXX_HEAP_ALLOC_FORBIDDEN == 1,
              "test_cxx_noexcept_nortti must compile with SLUICE_CXX_FORBID_HEAP_ALLOC=1");

template <typename E, typename Fn, typename = void>
struct has_post_boxed : std::false_type {};

template <typename E, typename Fn>
struct has_post_boxed<
    E,
    Fn,
    std::void_t<decltype(std::declval<E&>().post_boxed(
        Priority::p1_compute, LaneClass::fast, std::declval<Fn>()))>>
    : std::true_type {};

template <typename G, typename Fn, typename = void>
struct has_submit_boxed : std::false_type {};

template <typename G, typename Fn>
struct has_submit_boxed<
    G,
    Fn,
    std::void_t<decltype(std::declval<G&>().submit_boxed(
        0u, Priority::p1_compute, std::declval<Fn>()))>>
    : std::true_type {};

template <typename G, typename Fn, typename = void>
struct has_submit_boxed_lease : std::false_type {};

template <typename G, typename Fn>
struct has_submit_boxed_lease<
    G,
    Fn,
    std::void_t<decltype(std::declval<G&>().submit_boxed(
        0u, Priority::p1_compute, std::declval<Lease&>(), std::declval<Fn>()))>>
    : std::true_type {};

struct GoodNullaryWork {
    void operator()() noexcept {}
};
struct GoodSlotWork {
    void operator()(uint32_t, void*) noexcept {}
};
struct BadThrowingWork {
    void operator()() {}
};
struct BadNonVoidWork {
    int operator()() noexcept { return 0; }
};

static_assert(!has_post_boxed<Engine, GoodNullaryWork>::value,
              "post_boxed must be deleted under SLUICE_CXX_FORBID_HEAP_ALLOC=1");
static_assert(!has_submit_boxed<TaskGroup, GoodNullaryWork>::value,
              "submit_boxed must be deleted under SLUICE_CXX_FORBID_HEAP_ALLOC=1");
static_assert(!has_submit_boxed_lease<TaskGroup, GoodNullaryWork>::value,
              "submit_boxed(lease) must be deleted under SLUICE_CXX_FORBID_HEAP_ALLOC=1");

// Callable trait positive/negative assertions
struct GoodLeafStatus {
    Status operator()(uint32_t, void*) noexcept { return Status::ok(); }
};
struct GoodLeafRaw {
    slc_err_t operator()(uint32_t, void*) noexcept { return SLC_OK; }
};
struct BadLeafVoid {
    void operator()(uint32_t, void*) noexcept {}
};
struct BadLeafThrow {
    Status operator()(uint32_t, void*) { return Status::ok(); }
};

struct GoodPollStatus {
    Status operator()() noexcept { return Status::ok(); }
};
struct BadPollVoid {
    void operator()() noexcept {}
};
struct BadPollThrow {
    slc_err_t operator()() { return SLC_OK; }
};

struct GoodSlotVoid {
    void operator()(uint32_t, int&) noexcept {}
};
struct GoodSlotStatus {
    Status operator()(uint32_t, int&) noexcept { return Status::ok(); }
};
struct BadSlotInt {
    int operator()(uint32_t, int&) noexcept { return 0; }
};
struct BadSlotThrow {
    void operator()(uint32_t, int&) {}
};

static_assert(is_nothrow_work_callable_v<GoodNullaryWork>, "GoodNullaryWork");
static_assert(is_nothrow_work_callable_v<GoodSlotWork>, "GoodSlotWork");
static_assert(!is_nothrow_work_callable_v<BadThrowingWork>, "BadThrowingWork rejected");
static_assert(!is_nothrow_work_callable_v<BadNonVoidWork>, "BadNonVoidWork rejected");

static_assert(is_nothrow_leaf_callable_v<GoodLeafStatus>, "GoodLeafStatus");
static_assert(is_nothrow_leaf_callable_v<GoodLeafRaw>, "GoodLeafRaw");
static_assert(!is_nothrow_leaf_callable_v<BadLeafVoid>, "BadLeafVoid rejected");
static_assert(!is_nothrow_leaf_callable_v<BadLeafThrow>, "BadLeafThrow rejected");

static_assert(is_nothrow_poll_callable_v<GoodPollStatus>, "GoodPollStatus");
static_assert(!is_nothrow_poll_callable_v<BadPollVoid>, "BadPollVoid rejected");
static_assert(!is_nothrow_poll_callable_v<BadPollThrow>, "BadPollThrow rejected");

static_assert(is_nothrow_slot_callable_v<GoodSlotVoid, int>, "GoodSlotVoid");
static_assert(is_nothrow_slot_callable_v<GoodSlotStatus, int>, "GoodSlotStatus");
static_assert(!is_nothrow_slot_callable_v<BadSlotInt, int>, "BadSlotInt rejected");
static_assert(!is_nothrow_slot_callable_v<BadSlotThrow, int>, "BadSlotThrow rejected");

// GroupRef must hide wait_sync and close at compile time
template <typename G, typename = void>
struct has_wait_sync : std::false_type {};
template <typename G>
struct has_wait_sync<G, std::void_t<decltype(std::declval<G&>().wait_sync())>> : std::true_type {};

template <typename G, typename = void>
struct has_close : std::false_type {};
template <typename G>
struct has_close<G, std::void_t<decltype(std::declval<G&>().close())>> : std::true_type {};

static_assert(!has_wait_sync<GroupRef>::value, "GroupRef must not expose wait_sync");
static_assert(!has_close<GroupRef>::value, "GroupRef must not expose close");

struct alignas(32) OverAlignedWork {
    alignas(32) uint64_t payload[4]{};
    void operator()() noexcept {}
};
static_assert(!is_storable_work_callable_v<OverAlignedWork, 64u, alignof(std::max_align_t)>,
              "Default InPlaceTaskStorage alignment rejects alignas(32) callable");
static_assert(is_storable_work_callable_v<OverAlignedWork, 64u, 32u>,
              "InPlaceTaskStorage<64, 32> accepts alignas(32) callable");

#if defined(__cplusplus) && (__cplusplus >= 202002L || (defined(_MSVC_LANG) && _MSVC_LANG >= 202002L))
static_assert(SLUICE_CXX_HAS_STD_SPAN == 1, "C++20 must enable SLUICE_CXX_HAS_STD_SPAN");
static_assert(SLUICE_CXX_HAS_CONCEPTS == 1, "C++20 must enable SLUICE_CXX_HAS_CONCEPTS");
#endif

#if SLUICE_CXX_HAS_CONCEPTS
static_assert(NothrowWorkCallable<GoodNullaryWork>, "Concept NothrowWorkCallable");
static_assert(!NothrowWorkCallable<BadThrowingWork>, "Concept rejects throwing work");
static_assert(!NothrowWorkCallable<BadNonVoidWork>, "Concept rejects non-void work");
static_assert(NothrowLeafCallable<GoodLeafStatus>, "Concept NothrowLeafCallable");
static_assert(!NothrowLeafCallable<BadLeafVoid>, "Concept rejects void leaf");
static_assert(NothrowPollCallable<GoodPollStatus>, "Concept NothrowPollCallable");
static_assert(!NothrowPollCallable<BadPollThrow>, "Concept rejects throwing poll");
static_assert(NothrowSlotCallable<GoodSlotStatus, int>, "Concept NothrowSlotCallable");
static_assert(!NothrowSlotCallable<BadSlotInt, int>, "Concept rejects int slot");

template <typename W>
concept can_post_in_place_with = requires(Engine& e, InPlaceTaskStorage<64>& s, W w) {
    e.post_in_place(s, Priority::p1_compute, LaneClass::fast, w);
};
template <typename W>
concept can_post_in_place_aligned_with = requires(Engine& e, InPlaceTaskStorage<64, 32>& s, W w) {
    e.post_in_place(s, Priority::p1_compute, LaneClass::fast, w);
};
template <typename F>
concept can_run_sync_with = requires(ResourceLane& l, F f) {
    l.run_sync(LaneClass::fast, f);
};

static_assert(!can_post_in_place_with<BadThrowingWork>, "C++20 requires rejects throwing work");
static_assert(!can_post_in_place_with<OverAlignedWork>, "C++20 requires rejects over-aligned work");
static_assert(can_post_in_place_aligned_with<OverAlignedWork>, "C++20 requires accepts aligned storage");
static_assert(!can_run_sync_with<BadLeafThrow>, "C++20 requires rejects throwing leaf");
#endif

struct SlotWorkspaceData {
    uint64_t magic = 0u;
    uint32_t touches = 0u;
};

} // namespace

template <>
struct sluice::cxx::slot_type_tag<SlotWorkspaceData> {
    static constexpr uint64_t value = 0x534C435F43585831ULL;
};

namespace {

slc_err_t test_ws_init(uint32_t, void*, void** out_ws) noexcept {
    static SlotWorkspaceData slots[4];
    static std::atomic<uint32_t> next{0u};
    const uint32_t idx = next.fetch_add(1u, std::memory_order_relaxed) % 4u;
    slots[idx].magic = 0xCAFEBABEULL;
    slots[idx].touches = 0u;
    *out_ws = &slots[idx];
    return SLC_OK;
}

void test_ws_destroy(uint32_t, void*, void*) noexcept {}

void test_expected_and_span() noexcept {
    Expected<int, Error> a(10);
    auto b = a.and_then([](int v) -> Expected<int, Error> { return v * 2; })
                 .transform([](int v) { return v + 5; });
    CXX_CHECK(b.has_value() && *b == 25);

    Expected<int, Error> err_res = Error::timeout;
    auto c = err_res.or_else([](Error e) -> Expected<int, Error> {
        return (e == Error::timeout) ? Expected<int, Error>(99) : Expected<int, Error>(e);
    });
    CXX_CHECK(c.has_value() && *c == 99);

    auto d = Expected<int, Error>(Error::busy)
                 .transform_error([](Error e) { return to_raw(e); });
    CXX_CHECK(!d.has_value() && d.error() == SLC_ERR_BUSY);

    Status s = Status::ok();
    auto s2 = s.transform([]() { return 7; });
    CXX_CHECK(s2.has_value() && *s2 == 7);

    // Issue #74: Expected monadic helpers support pointer-to-member-function & pointer-to-data-member
    struct MemberItem {
        int val = 0;
        Expected<int, Error> cached_next{99};
        int doubled() const noexcept { return val * 2; }
        Expected<int, Error> plus_one() const noexcept { return val + 1; }
    };
    struct MemberErr {
        int code = 0;
        Expected<int, int> fallback_int{in_place, 77};
        Expected<void, int> fallback_void{};
        int negated() const noexcept { return -code; }
        Expected<int, int> recover_int() const noexcept { return Expected<int, int>(in_place, code * 10); }
        Expected<void, int> recover_void() const noexcept { return {}; }
    };
    {
        Expected<MemberItem, Error> ok_item(in_place, MemberItem{21});
        auto t_fn = ok_item.transform(&MemberItem::doubled);
        CXX_CHECK(t_fn.has_value() && *t_fn == 42);
        auto a_fn = ok_item.and_then(&MemberItem::plus_one);
        CXX_CHECK(a_fn.has_value() && *a_fn == 22);
        auto a_data = ok_item.and_then(&MemberItem::cached_next);
        CXX_CHECK(a_data.has_value() && *a_data == 99);

        const Expected<MemberItem, Error> cok_item(in_place, MemberItem{5});
        auto ct_fn = cok_item.transform(&MemberItem::doubled);
        auto ca_fn = cok_item.and_then(&MemberItem::plus_one);
        auto ca_data = cok_item.and_then(&MemberItem::cached_next);
        CXX_CHECK(ct_fn.has_value() && *ct_fn == 10);
        CXX_CHECK(ca_fn.has_value() && *ca_fn == 6);
        CXX_CHECK(ca_data.has_value() && *ca_data == 99);

        auto rt_fn = Expected<MemberItem, Error>(in_place, MemberItem{7}).transform(&MemberItem::doubled);
        auto ra_fn = Expected<MemberItem, Error>(in_place, MemberItem{7}).and_then(&MemberItem::plus_one);
        CXX_CHECK(rt_fn.has_value() && *rt_fn == 14);
        CXX_CHECK(ra_fn.has_value() && *ra_fn == 8);

        MemberItem raw_item{11};
        Expected<MemberItem*, Error> ptr_item(in_place, &raw_item);
        auto pt_fn = ptr_item.transform(&MemberItem::doubled);
        auto pa_data = ptr_item.and_then(&MemberItem::cached_next);
        CXX_CHECK(pt_fn.has_value() && *pt_fn == 22);
        CXX_CHECK(pa_data.has_value() && *pa_data == 99);

        Expected<int, MemberErr> bad_int(unexpect, MemberErr{3});
        auto te_fn = bad_int.transform_error(&MemberErr::negated);
        CXX_CHECK(!te_fn.has_value() && te_fn.error() == -3);
        auto oe_fn = bad_int.or_else(&MemberErr::recover_int);
        CXX_CHECK(oe_fn.has_value() && *oe_fn == 30);
        auto oe_data = bad_int.or_else(&MemberErr::fallback_int);
        CXX_CHECK(oe_data.has_value() && *oe_data == 77);

        Expected<void, MemberErr> bad_void(unexpect, MemberErr{4});
        auto vte_fn = bad_void.transform_error(&MemberErr::negated);
        CXX_CHECK(!vte_fn.has_value() && vte_fn.error() == -4);
        auto voe_fn = bad_void.or_else(&MemberErr::recover_void);
        CXX_CHECK(voe_fn.has_value());
        auto voe_data = bad_void.or_else(&MemberErr::fallback_void);
        CXX_CHECK(voe_data.has_value());
    }

    // Issue #74: Conditional noexcept on Unexpected::operator==/!= and Expected::operator==/!=
    struct NothrowEq {
        int v = 0;
        bool operator==(const NothrowEq& o) const noexcept { return v == o.v; }
    };
    struct ThrowingEq {
        int v = 0;
        bool operator==(const ThrowingEq& o) const { return v == o.v; }
    };
    static_assert(noexcept(Unexpected<NothrowEq>{NothrowEq{1}} == Unexpected<NothrowEq>{NothrowEq{1}}));
    static_assert(!noexcept(Unexpected<ThrowingEq>{ThrowingEq{1}} == Unexpected<ThrowingEq>{ThrowingEq{1}}));
    static_assert(noexcept(Unexpected<NothrowEq>{NothrowEq{1}} != Unexpected<NothrowEq>{NothrowEq{1}}));
    static_assert(!noexcept(Unexpected<ThrowingEq>{ThrowingEq{1}} != Unexpected<ThrowingEq>{ThrowingEq{1}}));
    static_assert(noexcept(Expected<NothrowEq, NothrowEq>{in_place, NothrowEq{1}} == Expected<NothrowEq, NothrowEq>{in_place, NothrowEq{1}}));
    static_assert(!noexcept(Expected<ThrowingEq, NothrowEq>{in_place, ThrowingEq{1}} == Expected<ThrowingEq, NothrowEq>{in_place, ThrowingEq{1}}));
    static_assert(!noexcept(Expected<NothrowEq, ThrowingEq>{in_place, NothrowEq{1}} == Expected<NothrowEq, ThrowingEq>{in_place, NothrowEq{1}}));
    static_assert(noexcept(Expected<void, NothrowEq>{} == Expected<void, NothrowEq>{}));
    static_assert(!noexcept(Expected<void, ThrowingEq>{} == Expected<void, ThrowingEq>{}));

    std::array<uint32_t, 4> arr{{1u, 2u, 3u, 4u}};
    Span<uint32_t> dyn(arr);
    Span<uint32_t> pair_span(arr.data(), arr.data() + arr.size());
    CXX_CHECK(pair_span.size() == 4u && pair_span.data() == arr.data());
    Span<const int> null_empty(nullptr, static_cast<std::size_t>(0));
    CXX_CHECK(null_empty.empty() && null_empty.data() == nullptr);
    Span<const uint32_t, 4> fix(arr);
    CXX_CHECK(dyn.size() == 4u && dyn.front() == 1u && dyn.back() == 4u);
    auto sub = fix.subspan<1, 2>();
    CXX_CHECK(sub.size() == 2u && sub[0] == 2u && sub[1] == 3u);
    ConstByteSpan bytes = as_bytes(fix);
    ByteSpan wbytes = as_writable_bytes(dyn);
    CXX_CHECK(bytes.size() == 16u && wbytes.size() == 16u);

#if SLUICE_CXX_HAS_STD_SPAN
    std::span<uint32_t> std_dyn = dyn;
    Span<uint32_t> roundtrip = std_dyn;
    CXX_CHECK(roundtrip.data() == arr.data() && roundtrip.size() == 4u);
#endif
}

void test_zero_heap_pipeline() noexcept {
#if defined(__cplusplus) && (__cplusplus >= 202002L || (defined(_MSVC_LANG) && _MSVC_LANG >= 202002L))
    GateConfig gcfg{
        .total_bytes = 2048,
        .fast_reserve_bytes = 512,
        .clamp_oversized = true,
        .enable_latency_hist = true,
    };
    LaneConfig lcfg{
        .capacity_k = 2u,
        .fast_reserve_k = 1u,
        .enable_latency_hist = true,
    };
    CqConfig ccfg{};
    OpAttrs attrs{.priority_key = 10u, .queue_deadline_ms = 0u, .cq = {}, .user_tag = 77u};
#else
    GateConfig gcfg{};
    gcfg.total_bytes = 2048;
    gcfg.fast_reserve_bytes = 512;
    gcfg.clamp_oversized = true;
    gcfg.enable_latency_hist = true;

    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    lcfg.enable_latency_hist = true;

    CqConfig ccfg{};
    OpAttrs attrs{};
    attrs.priority_key = 10u;
    attrs.user_tag = 77u;
#endif

    SlotWorkspaceOps ws_ops;
    ws_ops.type_tag(slot_type_tag<SlotWorkspaceData>::value)
        .workspace_bytes(sizeof(SlotWorkspaceData))
        .init(&test_ws_init)
        .destroy(&test_ws_destroy);

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    ecfg.workspace_ops = ws_ops.raw();

    auto eng_r = Engine::create(ecfg);
    CXX_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create_ex(eng, gcfg);
    CXX_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    auto lane_r = ResourceLane::create_ex(eng, lcfg);
    CXX_CHECK(lane_r.has_value());
    ResourceLane lane = std::move(*lane_r);

    auto cq_r = CompletionQueue::create(ccfg);
    CXX_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);
    attrs.cq = cq.ref();

    auto grp_r = TaskGroup::create(eng, LaneClass::fast);
    CXX_CHECK(grp_r.has_value());
    TaskGroup grp = std::move(*grp_r);

    std::atomic<uint32_t> slot_checks{0u};
    auto task_fn = [&eng, &slot_checks]() noexcept {
        const Status s = with_current_slot<SlotWorkspaceData>(
            eng, [&slot_checks](uint32_t, SlotWorkspaceData& ws) noexcept {
                if (ws.magic == 0xCAFEBABEULL) {
                    ws.touches += 1u;
                    slot_checks.fetch_add(1u, std::memory_order_relaxed);
                }
            });
        CXX_CHECK(s.has_value());
    };
    InPlaceTask<decltype(task_fn)> task1(task_fn);
    CXX_CHECK(grp.submit_in_place(0u, Priority::p1_compute, task1).has_value());

    InPlaceTaskStorage<64> slot_storage;
    std::atomic<int> slot_ran{0};
    CXX_CHECK(grp.submit_in_place(slot_storage, 1u, Priority::p1_compute,
                                  [&slot_ran](uint32_t, void*) noexcept {
                                      slot_ran.fetch_add(1, std::memory_order_relaxed);
                                  }).has_value());

    CXX_CHECK(grp.seal().has_value());
    int polls = 0;
    const auto poll_fn = [&polls]() noexcept -> Status {
        polls += 1;
        return Status::ok();
    };
    CXX_CHECK(grp.wait_sync(poll_fn).has_value());
    CXX_CHECK(slot_checks.load() == 1u && slot_ran.load() == 1 && polls >= 0);

    // Async Gate via CQ
    auto held_r = gate.acquire_sync(LaneClass::fast, 2048);
    CXX_CHECK(held_r.has_value());
    Lease held = std::move(*held_r);

    CheckedOpStorage op_st;
    auto async_r = gate.acquire_async_ex(LaneClass::fast, 512, attrs, op_st, nullptr, 0u);
    CXX_CHECK(async_r.has_value() && async_r->is_pending());
    CXX_CHECK(held.reset().has_value());

    std::array<CqEvent, 4> evs{};
    CqDrainResult dr{};
    for (int i = 0; i < 1000 && dr.empty(); ++i) {
        dr = cq.drain(Span<CqEvent>(evs));
    }
    CXX_CHECK(dr.size() == 1u);
    op_st.mark_retired();
    CqEvent moved_ev = std::move(dr.events[0]);
    CXX_CHECK(!dr.events[0].has_lease());
    Lease async_lease = moved_ev.take_lease(gate);
    CXX_CHECK(async_lease.valid());
    CXX_CHECK(async_lease.shrink(128).has_value());
    CXX_CHECK(async_lease.reset().has_value());

    auto gs = gate.stats();
    CXX_CHECK(gs.has_value() && gs->total_grants >= 2u);
    auto gw = gate.wait_latency();
    CXX_CHECK(gw.has_value() && gw->buckets().size() == kLatencyBuckets);

    const auto const_leaf = [](uint32_t, void*) noexcept -> Status {
        return Status::ok();
    };
    auto lr = lane.run_sync(LaneClass::fast, const_leaf);
    CXX_CHECK(lr.has_value() && lr->leaf_ok());

    CXX_CHECK(grp.close().has_value());
    CXX_CHECK(cq.close().has_value());
    CXX_CHECK(cq.destroy().has_value());
    CXX_CHECK(lane.close().has_value());
    CXX_CHECK(gate.close().has_value());
    CXX_CHECK(eng.close().has_value());
}

} // namespace

int main() {
    test_expected_and_span();
    test_zero_heap_pipeline();
    std::printf("test_cxx_noexcept_nortti passed (C++=%ld)\n", static_cast<long>(__cplusplus));
    return 0;
}
