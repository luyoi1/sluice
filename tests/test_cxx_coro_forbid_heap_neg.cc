#include <sluice/cxx/coro.hpp>

sluice::cxx::coro::StatusTask forbidden_default_heap_coro() {
    co_return sluice::cxx::Status::ok();
}

int main() {
    auto t = forbidden_default_heap_coro();
    (void)t;
    return 0;
}
