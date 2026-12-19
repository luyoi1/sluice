#include <sluice/coro_ext.hpp>

// Expected static_assert failure with SLUICE_CXX_FORBID_HEAP_ALLOC=1:
// AsyncGenerator coroutine without (std::allocator_arg, Arena&).
sluice::coro_ext::AsyncGenerator<int> bad_heap_gen() noexcept {
    co_yield 1;
}
