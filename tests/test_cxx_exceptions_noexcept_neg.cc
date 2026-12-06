// Deliberate negative-compile target compiled with -fno-exceptions / /EHs-c- /D_HAS_EXCEPTIONS=0.
// Must fail with #error "<sluice/cxx/exceptions.hpp> requires C++ exceptions to be enabled...".
#include <sluice/cxx/exceptions.hpp>

int main() {
    return 0;
}
