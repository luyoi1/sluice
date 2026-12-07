#include <sluice/cxx.hpp>
#include <cstdio>

int main() {
    auto eng = sluice::cxx::Engine::create({});
    if (!eng.has_value()) {
        return 1;
    }
    if (!eng->request_close().has_value() || !eng->close().has_value()) {
        return 1;
    }
    std::printf("consumer_no_asio_cxx passed\n");
    return 0;
}
