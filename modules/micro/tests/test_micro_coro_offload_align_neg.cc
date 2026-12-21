#include <sluice/micro/coro_offload.hpp>

#include <cstddef>

namespace {

struct alignas(128) OverAlignedWork {
    void operator()(std::size_t, sluice::cxx::coro::CancelToken) const noexcept {}
};

// Must fail static_assert: alignof(OverAlignedWork) == 128 > kMaxFrameAlignment (64).
using BadAwaiter = sluice::micro::MicroBatchOffloadAwaiter<4u, OverAlignedWork>;

} // namespace

std::size_t trigger_bad_awaiter_size() noexcept {
    return sizeof(BadAwaiter);
}
