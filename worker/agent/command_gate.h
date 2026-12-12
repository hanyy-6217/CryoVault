#ifndef CRYOVAULT_WORKER_COMMAND_GATE_H_
#define CRYOVAULT_WORKER_COMMAND_GATE_H_

#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>

#include <grpcpp/grpcpp.h>

#include "worker_inventory.pb.h"

namespace cryovault {

namespace wire = cryovault::worker::v1;

bool ValidWorkerLabel(std::string_view label);

class CommandGate {
  public:
    CommandGate(wire::WorkerIdentity identity, wire::CommandFence fence, bool enabled);

    void Health(wire::HealthResponse* response);
    grpc::Status Simulate(const grpc::ServerContext& context, const wire::SimulateCommandRequest& request);
    grpc::Status Drain(const grpc::ServerContext& context, const wire::DrainRequest& request,
                       wire::DrainResponse* response);
    void Close();

  private:
    bool Matches(const wire::WorkerIdentity& identity, const wire::CommandFence& fence) const;

    const wire::WorkerIdentity identity_;
    const std::string incarnation_;
    const std::uint64_t initial_epoch_;
    const bool enabled_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::uint64_t epoch_;
    bool closed_;
    bool in_flight_ = false;
    bool completion_unknown_ = false;
};

}  // namespace cryovault

#endif
