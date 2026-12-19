#include <sluice/cxx/committer.hpp>

void test_handoff_neg(sluice::cxx::ArtifactHandoff<int, sluice::cxx::NoopDeleter<int>>& h) {
    sluice::cxx::ArtifactHandoff<int, sluice::cxx::NoopDeleter<int>> copy(h);
    (void)copy;
}
