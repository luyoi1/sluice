#include <sluice/cxx/coro_exceptions.hpp>

namespace {

// P3-02: ThrowingTask<int> without (std::allocator_arg_t, Arena&) MUST fail to compile
// when SLUICE_CXX_FORBID_HEAP_ALLOC=1 with exceptions enabled.
sluice::cxx::coro::ThrowingTask<int> bad_heap_throwing_task() {
    co_return 42;
}

} // namespace

int main() {
    auto t = bad_heap_throwing_task();
    (void)t;
    return 0;
}
