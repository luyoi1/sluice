#include <sluice/cxx/committer.hpp>

void test_sink_ret_neg(sluice::cxx::Engine& eng, sluice::cxx::CqRef cq) {
    sluice::cxx::ManualPullSession<int, sluice::cxx::NoopDeleter<int>> s;
    sluice::cxx::ManualPullConfig cfg{};
    cfg.max_reorder_window = 4u;
    auto bad_sink = [](uint64_t,
                       sluice::cxx::ArtifactHandoff<int, sluice::cxx::NoopDeleter<int>>&) noexcept
        -> sluice::cxx::CommitPullResult {
        return sluice::cxx::CommitPullResult::ok();
    };
    (void)s.start(eng, cq, cfg, bad_sink);
}
