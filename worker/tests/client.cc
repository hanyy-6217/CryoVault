#include <chrono>
#include <iostream>
#include <memory>
#include <string>

#include <grpcpp/grpcpp.h>

#include "worker_inventory.grpc.pb.h"

namespace wire = cryovault::worker::v1;

template <typename WorkerService>
bool verify(const std::shared_ptr<grpc::Channel>& channel, wire::DeviceKind kind,
            const std::string& expected_path, const std::string& expected_wwid,
            const std::string& expected_serial) {
    auto client = WorkerService::NewStub(channel);
    grpc::ClientContext health_context;
    health_context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
    wire::HealthResponse health;
    if (!client->Health(&health_context, wire::HealthRequest{}, &health).ok() ||
        health.device_kind() != kind) {
        std::cerr << "Worker returned unavailable or incorrect health\n";
        return false;
    }

    grpc::ClientContext discover_context;
    discover_context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
    wire::DiscoverResponse result;
    if (!client->Discover(&discover_context, wire::DiscoverRequest{}, &result).ok() ||
        result.paths_size() != 1 || result.paths(0).kernel_name() != expected_path ||
        result.paths(0).wwid() != expected_wwid || result.paths(0).unit_serial() != expected_serial ||
        result.paths(0).serial_status() != wire::UNIT_SERIAL_STATUS_REPORTED) {
        std::cerr << "Worker returned unexpected device paths: " << result.DebugString();
        return false;
    }
    return true;
}

int main(int argc, char* argv[]) {
    if (argc != 4) {
        return 2;
    }
    auto channel = grpc::CreateChannel("unix:" + std::string(argv[1]), grpc::InsecureChannelCredentials());
    if (!channel->WaitForConnected(std::chrono::system_clock::now() + std::chrono::seconds(3))) {
        std::cerr << "Worker did not become reachable\n";
        return 1;
    }

    const std::string role(argv[2]);
    if (role == "tape") {
        return verify<wire::TapeWorker>(channel, wire::DEVICE_KIND_TAPE, "st2", argv[3], "TAPE 100") ? 0 : 1;
    }
    if (role == "changer") {
        return verify<wire::ChangerWorker>(channel, wire::DEVICE_KIND_CHANGER, "sg6", argv[3], "CHANGER 900") ? 0 : 1;
    }
    return 2;
}
