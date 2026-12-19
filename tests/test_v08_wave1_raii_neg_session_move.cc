#include <sluice/cxx/committer.hpp>

void test_session_neg(sluice::cxx::ManualPullSession<int, sluice::cxx::NoopDeleter<int>>& a) {
    sluice::cxx::ManualPullSession<int, sluice::cxx::NoopDeleter<int>> moved(
        static_cast<sluice::cxx::ManualPullSession<int, sluice::cxx::NoopDeleter<int>>&&>(a));
    (void)moved;
}
