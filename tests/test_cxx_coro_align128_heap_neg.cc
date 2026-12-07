#include <sluice/cxx/coro.hpp>

struct alignas(128) Align128 {
    int x = 0;
};

sluice::cxx::coro::StatusTask bad_heap_coro(Align128 val) {
    (void)val;
    co_return sluice::cxx::Status::ok();
}

int main() {
    auto t = bad_heap_coro(Align128{});
    (void)t;
    return 0;
}
