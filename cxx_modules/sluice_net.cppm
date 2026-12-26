// Sluice C++20 Named Module interface for modules/net (`export module sluice.net;`, v1.3.0).

module;

#include <sluice/net/bio_transport.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/drain.hpp>
#include <sluice/net/framed.hpp>
#include <sluice/net/http.hpp>
#include <sluice/net/io_uring_zc.hpp>
#include <sluice/net/leased_io.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/ordered_egress.hpp>
#include <sluice/net/stream_socket.hpp>
#include <sluice/net/tcp.hpp>
#include <sluice/net/tcp_pool.hpp>
#include <sluice/net/timeout.hpp>
#include <sluice/net/udp.hpp>
#include <sluice/net/uds.hpp>

export module sluice.net;

export import sluice.coro;

export namespace sluice {
namespace net {

// Reactor configuration, addressing & capabilities
using ::sluice::net::ReactorBackendKind;
using ::sluice::net::IoVec;
using ::sluice::net::TextView;
using ::sluice::net::Endpoint;
using ::sluice::net::SocketAddr;
using ::sluice::net::UnixAddress;
using ::sluice::net::UnixPeerCreds;
using ::sluice::net::UdsBindMode;
using ::sluice::net::UdsListenOptions;
using ::sluice::net::UdpOptions;
using ::sluice::net::UdpGsoGroCapabilities;
using ::sluice::net::UdpRecvResult;
using ::sluice::net::UdpGroRecvResult;
using ::sluice::net::UdpBatchPacket;
using ::sluice::net::ListenOptions;
using ::sluice::net::TcpKeepaliveConfig;
using ::sluice::net::UringTuningConfig;
using ::sluice::net::NetLoopConfig;
using ::sluice::net::NetLoopStats;
using ::sluice::net::UringCapabilities;
using ::sluice::net::ZeroCopyConfig;
using ::sluice::net::ZeroCopyStats;

// Event loop & graceful drain
using ::sluice::net::NetLoop;
using ::sluice::net::DrainState;
using ::sluice::net::DrainCoordinator;

// TCP, UDP & Unix Domain Sockets
using ::sluice::net::StreamSocket;
using ::sluice::net::TcpListener;
using ::sluice::net::TcpStream;
using ::sluice::net::TcpPoolConfig;
using ::sluice::net::TcpPoolStats;
using ::sluice::net::PooledTcpHandle;
using ::sluice::net::TcpConnectionPool;
using ::sluice::net::UdpSocket;
using ::sluice::net::UdsStream;
using ::sluice::net::UdsListener;

// BIO transport adapter (external TLS/compression codecs)
using ::sluice::net::BioStepResult;
using ::sluice::net::BioCodec;
using ::sluice::net::AsyncByteStream;
using ::sluice::net::BioTransportAdapter;

// Minimal HTTP/1.1 metrics/health endpoint server
using ::sluice::net::HttpMethod;
using ::sluice::net::HttpParseStatus;
using ::sluice::net::HttpRequestView;
using ::sluice::net::HttpResponseWriter;
using ::sluice::net::HttpServerConfig;
using ::sluice::net::MetricsHealthRouter;
using ::sluice::net::BasicHttpEndpointServer;
using ::sluice::net::HttpEndpointServer;

// Leased I/O slabs, ordered egress & io_uring zero-copy awaiters
using ::sluice::net::FixedSlabPool;
using ::sluice::net::LeasedBuf;
using ::sluice::net::LeasedDatagram;
using ::sluice::net::OrderedFrameWriter;
using ::sluice::net::ProvidedBufRing;
using ::sluice::net::ReadFixedAwaiter;
using ::sluice::net::async_read_fixed;
using ::sluice::net::UdpPbufRecvResult;
using ::sluice::net::UdpPbufRecvAwaiter;
using ::sluice::net::async_recv_udp_pbuf;

} // namespace net
} // namespace sluice
