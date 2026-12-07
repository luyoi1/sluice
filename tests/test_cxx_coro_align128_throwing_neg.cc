#include <sluice/cxx/coro_exceptions.hpp>

struct alignas(128) Align128 {
    int x = 0;
};

sluice::cxx::coro::ThrowingTask<int> bad_throwing_coro(Align128 val) {
    co_return val.x;
}

int main() {
    auto t = bad_throwing_coro(Align128{});
    (void)t;
    return 0;
}
