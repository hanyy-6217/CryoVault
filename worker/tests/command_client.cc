#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

#include <grpcpp/grpcpp.h>

#include "worker_inventory.grpc.pb.h"

namespace wire = cryovault::worker::v1;
using namespace std::chrono_literals;

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename Stub>
wire::HealthResponse health(Stub& client) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + 1s);
    wire::HealthResponse response;
    require(client.Health(&context, wire::HealthRequest{}, &response).ok(), "worker health failed");
    require(response.identity().session().size() == 32, "worker session missing");
    return response;
}

template <typename Stub, typename Conditions>
wire::HealthResponse wait_health(Stub& client, Conditions condition) {
    const auto until = std::chrono::steady_clock::now() + 3s;
    do {
        auto state = health(client);
        if (condition(state)) {
            return state;
        }
        std::this_thread::sleep_for(10ms);
    } while (std::chrono::steady_clock::now() < until);
    throw std::runtime_error("worker did not reach the required state");
}

template <typename Stub>
grpc::Status simulate(Stub& client, const wire::SimulateCommandRequest& request,
                      std::chrono::milliseconds deadline) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + deadline);
    wire::SimulateCommandResponse response;
    return client.SimulateCommand(&context, request, &response);
}

template <typename Stub>
grpc::Status drain(Stub& client, const wire::DrainRequest& request, std::chrono::milliseconds deadline,
                   wire::DrainResponse* response) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + deadline);
    return client.Drain(&context, request, response);
}

template <typename Stub>
void verify_default(Stub& client, const wire::HealthResponse& state) {
    require(!state.simulator_enabled() && state.entrance_closed() && state.in_flight() == 0,
            "default Worker enabled commands");
    wire::SimulateCommandRequest command;
    *command.mutable_identity() = state.identity();
    command.set_operation_id("read-only-test");
    command.set_duration_ms(1);
    require(simulate(client, command, 1s).error_code() == grpc::StatusCode::UNIMPLEMENTED,
            "default Worker accepted a command");
    wire::DrainResponse response;
    wire::DrainRequest stop;
    *stop.mutable_identity() = state.identity();
    stop.mutable_fence()->set_epoch(1);
    require(drain(client, stop, 1s, &response).error_code() == grpc::StatusCode::UNIMPLEMENTED,
            "default Worker reported simulator stop evidence");
}

template <typename Stub>
void verify_simulator(Stub& client, const wire::HealthResponse& state, const std::string& old_session) {
    require(state.simulator_enabled() && !state.entrance_closed() && state.in_flight() == 0 &&
            state.identity().node() == "node94" && state.fence().epoch() == 9 &&
            state.fence().incarnation() == "test-incarnation", "unexpected simulation configuration");
    require(state.identity().session() != old_session, "worker reused a prior process session");
    wire::SimulateCommandRequest command;
    *command.mutable_identity() = state.identity();
    *command.mutable_fence() = state.fence();
    command.set_operation_id("test-command");
    command.set_duration_ms(2000);
    auto stale = command;
    stale.mutable_identity()->set_session(old_session);
    require(simulate(client, stale, 1s).error_code() == grpc::StatusCode::FAILED_PRECONDITION,
            "prior session dispatched a command");
    auto oversized = command;
    oversized.set_duration_ms(2001);
    require(simulate(client, oversized, 1s).error_code() == grpc::StatusCode::INVALID_ARGUMENT,
            "overlong simulated command accepted");
    auto invalid_id = command;
    invalid_id.set_operation_id("journal.valid:worker.invalid");
    require(simulate(client, invalid_id, 1s).error_code() == grpc::StatusCode::INVALID_ARGUMENT,
            "simulated command accepted an unsupported operation ID");
    require(health(client).in_flight() == 0, "rejected commands entered the worker");

    auto original = std::async(std::launch::async, [&] { return simulate(client, command, 500ms); });
    wait_health(client, [](const wire::HealthResponse& observed) { return observed.in_flight() == 1; });
    require(simulate(client, command, 1s).error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED,
            "simulator accepted a second in-flight command");

    wire::DrainRequest stop;
    *stop.mutable_identity() = state.identity();
    *stop.mutable_fence() = state.fence();
    wire::DrainResponse response;
    require(drain(client, stop, 1s, &response).error_code() == grpc::StatusCode::FAILED_PRECONDITION,
            "startup epoch counted as new stop evidence");
    stop.mutable_fence()->set_epoch(10);
    auto wrong = stop;
    wrong.mutable_identity()->set_node("other-node");
    require(drain(client, wrong, 1s, &response).error_code() == grpc::StatusCode::FAILED_PRECONDITION &&
            !health(client).entrance_closed(), "wrong identity closed the entrance");
    wrong = stop;
    wrong.mutable_fence()->set_incarnation("old-incarnation");
    require(drain(client, wrong, 1s, &response).error_code() == grpc::StatusCode::FAILED_PRECONDITION &&
            !health(client).entrance_closed(), "wrong incarnation closed the entrance");
    auto timed_out = std::async(std::launch::async, [&] {
        wire::DrainResponse result;
        const auto status = drain(client, stop, 600ms, &result);
        return status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED && !result.queue_drained();
    });
    auto closing = wait_health(client, [](const wire::HealthResponse& observed) {
        return observed.entrance_closed();
    });
    require(closing.in_flight() == 1 && closing.fence().epoch() == 10,
            "drain did not close entrance while an actual simulator command was pending");
    require(timed_out.get(), "timed-out drain acknowledged a pending command");
    require(original.get().error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
            "injected command reply was not lost");
    closing = health(client);
    require(closing.entrance_closed() && closing.in_flight() == 1, "timeout reopened or prematurely drained the queue");
    auto fresh = command;
    fresh.mutable_fence()->set_epoch(10);
    require(simulate(client, fresh, 1s).error_code() == grpc::StatusCode::FAILED_PRECONDITION,
            "the stopped Worker dispatched a later command");

    auto previous_waiter = std::async(std::launch::async, [&] {
        wire::DrainResponse result;
        const auto status = drain(client, stop, 3s, &result);
        return status.error_code() == grpc::StatusCode::FAILED_PRECONDITION && !result.queue_drained();
    });
    auto newer = stop;
    newer.mutable_fence()->set_epoch(11);
    require(drain(client, newer, 3s, &response).ok() && response.queue_drained() &&
            response.identity().SerializeAsString() == state.identity().SerializeAsString() &&
            response.fence().SerializeAsString() == newer.fence().SerializeAsString(),
            "latest stop fence did not return the exact drained evidence");
    require(previous_waiter.get(), "superseded waiter acknowledged an older stop fence");
    auto final = health(client);
    require(final.in_flight() == 0 && final.entrance_closed() && final.fence().epoch() == 11,
            "successful drain reopened entrance or left work pending");
    fresh.mutable_fence()->set_epoch(11);
    require(simulate(client, fresh, 1s).error_code() == grpc::StatusCode::FAILED_PRECONDITION,
            "the drained Worker reopened the command entrance");
    require(drain(client, newer, 1s, &response).ok() && response.queue_drained(), "drain replay failed");
}

template <typename Service>
void verify(const std::shared_ptr<grpc::Channel>& channel, const std::string& mode, const std::string& previous) {
    auto client = Service::NewStub(channel);
    const auto state = health(*client);
    if (mode == "default") {
        verify_default(*client, state);
    } else if (mode == "simulator") {
        verify_simulator(*client, state, previous);
    } else {
        throw std::runtime_error("unknown worker test mode");
    }
    std::cout << state.identity().session() << '\n';
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc != 4 && argc != 5) {
        return 2;
    }
    try {
        auto channel = grpc::CreateChannel("unix:" + std::string(argv[1]), grpc::InsecureChannelCredentials());
        require(channel->WaitForConnected(std::chrono::system_clock::now() + 3s), "worker not reachable");
        const std::string role(argv[2]);
        const std::string previous = argc == 5 ? argv[4] : "";
        if (role == "tape") {
            verify<wire::TapeWorker>(channel, argv[3], previous);
        } else if (role == "changer") {
            verify<wire::ChangerWorker>(channel, argv[3], previous);
        } else {
            return 2;
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
