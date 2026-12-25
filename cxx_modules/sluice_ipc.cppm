// Sluice C++20 Named Module interface for modules/ipc (`export module sluice.ipc;`, v1.3.0).

module;

#include <sluice/ipc/bridge.hpp>
#include <sluice/ipc/committer_pump.hpp>
#include <sluice/ipc/shm_region.hpp>
#include <sluice/ipc/shm_ring.hpp>

export module sluice.ipc;

export import sluice;

export namespace sluice {
namespace ipc {

using ::sluice::ipc::ShmRegion;
using ::sluice::ipc::ShmRing;
using ::sluice::ipc::ShmRingHeader;
using ::sluice::ipc::FrameHeader;
using ::sluice::ipc::IpcGateBridge;
using ::sluice::ipc::IpcCommitterPump;
using ::sluice::ipc::IpcEnvelope;
using ::sluice::ipc::IpcPumpResult;

} // namespace ipc
} // namespace sluice
