#include <sluice/cxx/group.hpp>

void test_group_neg(sluice::cxx::ScopedTaskGroup& a, sluice::cxx::ScopedTaskGroup& b) {
    sluice::cxx::ScopedTaskGroup copy(a);
    (void)copy;
    a = static_cast<sluice::cxx::ScopedTaskGroup&&>(b);
}
