// Sluice C++20 Named Module interface for modules/ipc (`export module sluice.ipc;`, v1.3.0).

module;

#include <sluice/ipc/bridge.hpp>
#include <sluice/ipc/broadcast_hub.hpp>
#include <sluice/ipc/committer_pump.hpp>
#include <sluice/ipc/config.hpp>
#include <sluice/ipc/handshake.hpp>
#include <sluice/ipc/peer_liveness.hpp>
#include <sluice/ipc/ring_net_bridge.hpp>
#include <sluice/ipc/sharded_channel.hpp>
#include <sluice/ipc/shm_region.hpp>
#include <sluice/ipc/shm_ring.hpp>
#include <sluice/ipc/shm_slab.hpp>

export module sluice.ipc;

export import sluice;

export namespace sluice {
namespace ipc {

// Config, roles, liveness & handshake
using ::sluice::ipc::PeerRole;
using ::sluice::ipc::IpcConfig;
using ::sluice::ipc::IpcStats;
using ::sluice::ipc::ShmMode;
using ::sluice::ipc::PeerState;
using ::sluice::ipc::PeerLivenessProbe;
using ::sluice::ipc::ShmHandshakeMsg;
using ::sluice::ipc::ShmHandshakeFds;
using ::sluice::ipc::ShmHandshakePacket;

// Shared memory region & SPSC ring
using ::sluice::ipc::ShmRegion;
using ::sluice::ipc::ShmRing;
using ::sluice::ipc::ShmRingHeader;
using ::sluice::ipc::FrameHeader;

// Shared-memory zero-copy slab pool, sharded channel & broadcast hub
using ::sluice::ipc::ShmBufDesc;
using ::sluice::ipc::ShmSlabHeader;
using ::sluice::ipc::SlabSlotState;
using ::sluice::ipc::ShmSlabConfig;
using ::sluice::ipc::ShmSlabStats;
using ::sluice::ipc::ShmSlabPool;
using ::sluice::ipc::ShmCreditLedger;
using ::sluice::ipc::ShmShardedChannel;
using ::sluice::ipc::BroadcastPolicy;
using ::sluice::ipc::BroadcastResult;
using ::sluice::ipc::ShmBroadcastHub;

// Wakeup channels, gate bridges, committer pumps & net bridge
using ::sluice::ipc::IpcWakeChannel;
using ::sluice::ipc::ShmRingAsyncWakeBinding;
using ::sluice::ipc::IpcGateBridge;
using ::sluice::ipc::IpcCommitterPump;
using ::sluice::ipc::AntiHolCommitterPump;
using ::sluice::ipc::IpcEnvelope;
using ::sluice::ipc::IpcPumpResult;
using ::sluice::ipc::NativeWakeEvent;
using ::sluice::ipc::ShmRingNetBridge;
using ::sluice::ipc::ShmShardedNetBridge;

} // namespace ipc
} // namespace sluice
