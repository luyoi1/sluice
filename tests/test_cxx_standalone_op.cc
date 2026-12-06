#include <sluice/cxx/op.hpp>

int sluice_cxx_standalone_op_probe() noexcept {
    using namespace sluice::cxx;
    OpStorage storage;
    CheckedOpStorage checked;
    OpHandle op{};
    auto fn = []() noexcept {};
    InPlaceTask<decltype(fn)> task(fn);
    InPlaceTaskStorage<64> slot;
    return (sizeof(storage) == 256u && !checked.is_in_flight() && !op.valid() &&
            !op.cancel() && task.is_ready() && slot.is_retired() &&
            slot.capacity == 64u)
               ? 1
               : 0;
}
