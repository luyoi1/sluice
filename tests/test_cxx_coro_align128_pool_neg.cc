#include <sluice/cxx/coro.hpp>

struct alignas(128) Align128 {
    int x = 0;
};

sluice::cxx::coro::StatusTask bad_pool_coro(std::allocator_arg_t,
                                            sluice::cxx::coro::CoroFramePool<1024, 2>&,
                                            Align128 val) {
    (void)val;
    co_return sluice::cxx::Status::ok();
}

int main() {
    sluice::cxx::coro::CoroFramePool<1024, 2> pool;
    auto t = bad_pool_coro(std::allocator_arg, pool, Align128{});
    (void)t;
    return 0;
}
