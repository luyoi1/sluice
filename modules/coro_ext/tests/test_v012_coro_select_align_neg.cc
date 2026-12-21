// Negative-compile guard: custom SelectBranchTraits::state_type with alignof > 64B
// must fail with static_assert.
#include <sluice/coro_ext/select.hpp>

struct OverAlignedBranch {};

namespace sluice {
namespace coro_ext {

template <>
struct SelectBranchTraits<OverAlignedBranch> {
    using result_type = ::sluice::cxx::Status;
    struct alignas(128) state_type {
        uint8_t pad[128]{};
    };
    static constexpr bool kIsDefaultBranch = false;

    static bool validate(const OverAlignedBranch&, slc_err_t&) noexcept { return true; }
    static bool try_poll_ready(OverAlignedBranch&, state_type&) noexcept { return true; }
    static SelectArmStatus arm(OverAlignedBranch&, state_type&, SelectContext) noexcept {
        return SelectArmStatus::completed_won;
    }
    static bool try_cancel(OverAlignedBranch&, state_type&) noexcept { return false; }
    static void retire(OverAlignedBranch&, state_type&) noexcept {}
    static result_type take_result(state_type&) noexcept { return result_type::ok(); }
};

} // namespace coro_ext
} // namespace sluice

void should_fail_overaligned_select_state(sluice::cxx::coro::EngineScheduler sched) noexcept {
    (void)sluice::coro_ext::select(sched, OverAlignedBranch{});
}
