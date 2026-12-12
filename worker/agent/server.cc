#include <chrono>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <string>
#include <utility>

#include <grpcpp/grpcpp.h>
#include <pthread.h>
#include <sys/stat.h>
#include <unistd.h>

#include "inventory.h"
#include "worker_inventory.grpc.pb.h"

namespace fs = std::filesystem;
namespace wire = cryovault::worker::v1;

namespace {

#ifdef CRYO_TAPE_WORKER
using Service = wire::TapeWorker::Service;
constexpr auto kind = wire::DEVICE_KIND_TAPE;
#else
using Service = wire::ChangerWorker::Service;
constexpr auto kind = wire::DEVICE_KIND_CHANGER;
#endif

class Worker final : public Service {
  public:
    explicit Worker(fs::path sysfs) : sysfs_(std::move(sysfs)) {}

    grpc::Status Discover(
        grpc::ServerContext*, const wire::DiscoverRequest*, wire::DiscoverResponse* response) override {
        try {
            *response = cryovault::discover(sysfs_, kind);
            return grpc::Status::OK;
        } catch (const std::exception& error) {
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, error.what());
        }
    }

    grpc::Status Health(
        grpc::ServerContext*, const wire::HealthRequest*, wire::HealthResponse* response) override {
        response->set_device_kind(kind);
        return grpc::Status::OK;
    }

  private:
    fs::path sysfs_;
};

}  // namespace

int main(int argc, char* argv[]) {
    if ((argc != 3 && argc != 5) || std::string(argv[1]) != "--socket" ||
        (argc == 5 && std::string(argv[3]) != "--sysfs")) {
        std::cerr << "Usage: " << argv[0] << " --socket /private/worker.sock [--sysfs /sys]\n";
        return 2;
    }

    const fs::path socket(argv[2]);
    try {
        if (!socket.is_absolute()) {
            std::cerr << "Worker socket path must be absolute\n";
            return 2;
        }
        struct stat parent {};
        if (stat(socket.parent_path().c_str(), &parent) != 0 || !S_ISDIR(parent.st_mode) ||
            parent.st_uid != geteuid() || (parent.st_mode & (S_IRWXG | S_IRWXO)) != 0 ||
            fs::symlink_status(socket).type() != fs::file_type::not_found) {
            std::cerr << "Worker requires a private directory and unused socket path\n";
            return 2;
        }
        sigset_t signals;
        sigemptyset(&signals);
        sigaddset(&signals, SIGINT);
        sigaddset(&signals, SIGTERM);
        if (pthread_sigmask(SIG_BLOCK, &signals, nullptr) != 0) {
            std::cerr << "Could not configure worker shutdown signals\n";
            return 1;
        }
        umask(0077);
        Worker worker(argc == 5 ? argv[4] : "/sys");
        grpc::ServerBuilder builder;
        builder.AddListeningPort("unix:" + socket.string(), grpc::InsecureServerCredentials());
        builder.RegisterService(&worker);
        auto server = builder.BuildAndStart();
        if (!server) {
            std::cerr << "Could not start worker socket\n";
            return 1;
        }
        int received = 0;
        const int wait_result = sigwait(&signals, &received);
        server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(3));
        server->Wait();
        if (wait_result != 0) {
            std::cerr << "Could not wait for worker shutdown signal\n";
            return 1;
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
