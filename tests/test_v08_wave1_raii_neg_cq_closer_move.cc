#include <sluice/cxx/cq.hpp>

void test_cq_closer_neg(sluice::cxx::CompletionQueue& cq) {
    auto h = [](sluice::cxx::CqEvent&) noexcept {};
    sluice::cxx::ScopedCqCloser c1(cq, h);
    auto c2 = static_cast<decltype(c1)&&>(c1);
    (void)c2;
}
