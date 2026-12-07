#include <sluice/cxx/coro_exceptions.hpp>

sluice::cxx::coro::StatusTask bad_throw_in_task() {
    sluice::cxx::Expected<int, sluice::cxx::Error> exp(42);
    int v = co_await sluice::cxx::coro::throw_on_error(std::move(exp), "forbidden_in_task");
    (void)v;
    co_return sluice::cxx::Status::ok();
}

int main() {
    auto t = bad_throw_in_task();
    (void)t;
    return 0;
}
