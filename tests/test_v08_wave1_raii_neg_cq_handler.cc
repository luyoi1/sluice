#include <sluice/cxx/cq.hpp>

void test_cq_handler_neg(sluice::cxx::CompletionQueue& cq) {
    auto throwing_handler = [](sluice::cxx::CqEvent&) {};
    (void)cq.drain_and_destroy(throwing_handler);
}
