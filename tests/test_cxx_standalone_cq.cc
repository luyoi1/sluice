#include <sluice/cxx/cq.hpp>

#include <utility>

int sluice_cxx_standalone_cq_probe() noexcept {
    using namespace sluice::cxx;
    CqNode node;
    CheckedCqNode checked;
    CqEvent ev;
    CqEvent moved(std::move(ev));
    CompletionQueue cq;
    return (sizeof(node) == 48u && !checked.is_in_flight() && moved.ok() &&
            !moved.has_lease() && !cq.valid())
               ? 1
               : 0;
}
