#include <sluice/coro_ext.hpp>

// Expected static_assert failure: Capacity must be >= 1
sluice::coro_ext::AsyncChannel<int, 0u> g_bad_channel;
