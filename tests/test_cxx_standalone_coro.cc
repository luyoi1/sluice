#include <sluice/cxx/coro.hpp>

int sluice_cxx_standalone_coro_probe() noexcept {
    using namespace sluice::cxx;
    using namespace sluice::cxx::coro;
    CancelSource src;
    CoroFramePool<256, 2> pool;
    return (!src.is_cancelled() && pool.in_use() == 0u) ? 1 : 0;
}
