// Negative-compile guard: select(sched) with 0 branches must fail with static_assert.
#include <sluice/coro_ext/select.hpp>

void should_fail_empty_select(sluice::cxx::coro::EngineScheduler sched) noexcept {
    (void)sluice::coro_ext::select(sched);
}
