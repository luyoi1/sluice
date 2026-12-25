// Sluice C++20 Named Module interface for modules/net (`export module sluice.net;`, v1.3.0).

module;

#include <sluice/net/config.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/tcp.hpp>

export module sluice.net;

export import sluice.coro;

export namespace sluice {
namespace net {

using ::sluice::net::NetLoopConfig;
using ::sluice::net::NetLoop;
using ::sluice::net::TcpListener;
using ::sluice::net::TcpStream;

} // namespace net
} // namespace sluice
