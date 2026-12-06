#include <sluice/cxx/span.hpp>

int sluice_cxx_standalone_span_probe() noexcept {
    using namespace sluice::cxx;
    int arr[4] = {1, 2, 3, 4};
    Span<int> s(arr);
    Span<const int, 4> sf(arr);
    ConstByteSpan bs = as_bytes(sf);
    ByteSpan ws = as_writable_bytes(s);
    return (s.size() == 4u && sf.size() == 4u && bs.size() == 4u * sizeof(int) &&
            ws.size() == 4u * sizeof(int))
               ? 1
               : 0;
}
