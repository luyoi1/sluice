#include <sluice/cxx/coro.hpp>

#include <memory>

namespace {

struct CopyableArenaWrapper {
    static constexpr std::size_t kAlignment = 64u;
    sluice::cxx::coro::CoroFramePool<2048u, 4u>* pool = nullptr;

    void* allocate(std::size_t bytes) noexcept {
        return pool != nullptr ? pool->allocate(bytes) : nullptr;
    }
    void deallocate(void* ptr, std::size_t bytes) noexcept {
        if (pool != nullptr) {
            pool->deallocate(ptr, bytes);
        }
    }
};

// P1-B2: Passing Arena by value MUST be rejected by std::coroutine_traits even when heap is enabled.
sluice::cxx::coro::StatusTask bad_by_value_arena(std::allocator_arg_t, CopyableArenaWrapper arena) {
    (void)arena;
    co_return sluice::cxx::Status::ok();
}

} // namespace

int main() {
    sluice::cxx::coro::CoroFramePool<2048u, 4u> pool;
    auto t = bad_by_value_arena(std::allocator_arg, CopyableArenaWrapper{&pool});
    (void)t;
    return 0;
}
