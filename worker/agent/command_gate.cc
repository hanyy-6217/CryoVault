#include "command_gate.h"

#include <algorithm>
#include <chrono>
#include <thread>
#include <utility>

namespace cryovault {
namespace {

using namespace std::chrono_literals;

constexpr std::uint32_t kMaxCommandMillis = 2000;
constexpr auto kMaxDrainWait = 3s;

}  // namespace

bool ValidWorkerLabel(std::string_view label) {
    if (label.empty() || label.size() > 128) {
        return false;
    }
    return std::all_of(label.begin(), label.end(), [](char ch) {
        return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
               (ch >= '0' && ch <= '9') || ch == '_' || ch == '-';
    });
}

CommandGate::CommandGate(wire::WorkerIdentity identity, wire::CommandFence fence, bool enabled)
    : identity_(std::move(identity)), incarnation_(fence.incarnation()), initial_epoch_(fence.epoch()),
      enabled_(enabled), epoch_(initial_epoch_), closed_(!enabled_) {}

bool CommandGate::Matches(const wire::WorkerIdentity& identity, const wire::CommandFence& fence) const {
    return identity.node() == identity_.node() && identity.worker() == identity_.worker() &&
           identity.session() == identity_.session() && fence.incarnation() == incarnation_;
}

void CommandGate::Health(wire::HealthResponse* response) {
    std::lock_guard<std::mutex> lock(mutex_);
    *response->mutable_identity() = identity_;
    if (enabled_) {
        response->mutable_fence()->set_incarnation(incarnation_);
        response->mutable_fence()->set_epoch(epoch_);
    }
    response->set_simulator_enabled(enabled_);
    response->set_in_flight(in_flight_ ? 1 : 0);
    response->set_entrance_closed(closed_);
}

grpc::Status CommandGate::Simulate(
    const grpc::ServerContext& context, const wire::SimulateCommandRequest& request) {
    if (!enabled_) {
        return {grpc::StatusCode::UNIMPLEMENTED, "command simulator is disabled"};
    }
    if (request.duration_ms() == 0 || request.duration_ms() > kMaxCommandMillis ||
        !ValidWorkerLabel(request.operation_id())) {
        return {grpc::StatusCode::INVALID_ARGUMENT, "invalid simulated command ID or duration"};
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!Matches(request.identity(), request.fence()) || request.fence().epoch() != epoch_ || closed_) {
            return {grpc::StatusCode::FAILED_PRECONDITION, "worker identity, fence, or command entrance does not permit dispatch"};
        }
        if (context.IsCancelled()) {
            return {grpc::StatusCode::CANCELLED, "command cancelled before dispatch"};
        }
        if (in_flight_) {
            return {grpc::StatusCode::RESOURCE_EXHAUSTED, "simulator command already in flight"};
        }
        in_flight_ = true;
    }

    // Once dispatched, the work is in flight until the simulator reaches its
    // completion boundary. Loss of the RPC context only loses the response.
    try {
        std::this_thread::sleep_for(std::chrono::milliseconds(request.duration_ms()));
    } catch (...) {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
        completion_unknown_ = true;
        changed_.notify_all();
        return {grpc::StatusCode::UNKNOWN, "simulator completion could not be proved"};
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        in_flight_ = false;
        changed_.notify_all();
    }
    return grpc::Status::OK;
}

grpc::Status CommandGate::Drain(const grpc::ServerContext& context, const wire::DrainRequest& request,
                                wire::DrainResponse* response) {
    if (!enabled_) {
        return {grpc::StatusCode::UNIMPLEMENTED, "command simulator is disabled"};
    }
    std::unique_lock<std::mutex> lock(mutex_);
    const auto requested = request.fence().epoch();
    if (!Matches(request.identity(), request.fence()) || requested <= initial_epoch_ || requested < epoch_) {
        return {grpc::StatusCode::FAILED_PRECONDITION, "wrong worker identity or stale stop fence"};
    }
    // Closing entrance and classifying outstanding commands are protected by
    // the same lock as dispatch. No error path after here reopens entrance.
    closed_ = true;
    if (requested > epoch_) {
        epoch_ = requested;
        changed_.notify_all();
    }

    const auto until = std::chrono::steady_clock::now() + kMaxDrainWait;
    for (;;) {
        if (epoch_ != requested) {
            return {grpc::StatusCode::FAILED_PRECONDITION, "stop fence advanced during drain"};
        }
        if (completion_unknown_) {
            return {grpc::StatusCode::UNKNOWN, "simulator completion could not be proved"};
        }
        if (context.IsCancelled()) {
            return {grpc::StatusCode::CANCELLED, "drain wait cancelled; entrance remains closed"};
        }
        if (!in_flight_) {
            *response->mutable_identity() = identity_;
            *response->mutable_fence() = request.fence();
            response->set_queue_drained(true);
            return grpc::Status::OK;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= until) {
            return {grpc::StatusCode::DEADLINE_EXCEEDED, "drain wait ended; entrance remains closed"};
        }
        changed_.wait_until(lock, std::min(until, now + 10ms));
    }
}

void CommandGate::Close() {
    std::lock_guard<std::mutex> lock(mutex_);
    closed_ = true;
}

}  // namespace cryovault
