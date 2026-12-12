#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <set>
#include <string>
#include <system_error>

#include <grpcpp/grpcpp.h>
#include <pthread.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <unistd.h>

#include "command_gate.h"
#include "inventory.h"
#include "worker_inventory.grpc.pb.h"

namespace fs = std::filesystem;
namespace wire = cryovault::worker::v1;

namespace {

#ifdef CRYO_TAPE_WORKER
using Service = wire::TapeWorker::Service;
constexpr auto kind = wire::DEVICE_KIND_TAPE;
constexpr auto role = "tape";
#else
using Service = wire::ChangerWorker::Service;
constexpr auto kind = wire::DEVICE_KIND_CHANGER;
constexpr auto role = "changer";
#endif

struct Options {
    fs::path socket;
    fs::path sysfs = "/sys";
    wire::WorkerIdentity identity;
    wire::CommandFence fence;
    bool simulator = false;
};

std::string session_id() {
    std::array<unsigned char, 16> random{};
    std::size_t offset = 0;
    while (offset < random.size()) {
        const auto count = getrandom(random.data() + offset, random.size() - offset, GRND_NONBLOCK);
        if (count < 0 && errno == EINTR) {
            continue;
        }
        if (count <= 0) {
            throw std::system_error(count ? errno : EIO, std::generic_category(), "cannot create worker session");
        }
        offset += count;
    }
    constexpr char digits[] = "0123456789abcdef";
    std::string result;
    result.reserve(random.size() * 2);
    for (const auto byte : random) {
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 15]);
    }
    return result;
}

bool parse_options(int argc, char* argv[], Options* options) {
    std::set<std::string> seen;
    for (int i = 1; i < argc; ++i) {
        const std::string flag(argv[i]);
        if (!seen.insert(flag).second) {
            return false;
        }
        if (flag == "--simulator") {
            options->simulator = true;
            continue;
        }
        if (++i == argc) {
            return false;
        }
        const std::string value(argv[i]);
        if (flag == "--socket") {
            options->socket = value;
        } else if (flag == "--sysfs") {
            options->sysfs = value;
        } else if (flag == "--node") {
            options->identity.set_node(value);
        } else if (flag == "--worker") {
            options->identity.set_worker(value);
        } else if (flag == "--incarnation") {
            options->fence.set_incarnation(value);
        } else if (flag == "--epoch") {
            std::uint64_t epoch = 0;
            const auto parsed = std::from_chars(value.data(), value.data() + value.size(), epoch);
            if (parsed.ec != std::errc() || parsed.ptr != value.data() + value.size()) {
                return false;
            }
            options->fence.set_epoch(epoch);
        } else {
            return false;
        }
    }
    if (options->socket.empty() || options->sysfs.empty()) {
        return false;
    }
    if (options->simulator) {
        return seen.count("--epoch") == 1 && cryovault::ValidWorkerLabel(options->identity.node()) &&
               cryovault::ValidWorkerLabel(options->identity.worker()) &&
               cryovault::ValidWorkerLabel(options->fence.incarnation());
    }
    if (seen.count("--epoch") || seen.count("--node") || seen.count("--worker") || seen.count("--incarnation")) {
        return false;
    }
    options->identity.set_worker(role);
    return true;
}

class Worker final : public Service {
  public:
    explicit Worker(const Options& options)
        : sysfs_(options.sysfs), gate_(options.identity, options.fence, options.simulator) {}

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
        gate_.Health(response);
        return grpc::Status::OK;
    }

    grpc::Status SimulateCommand(grpc::ServerContext* context, const wire::SimulateCommandRequest* request,
                                 wire::SimulateCommandResponse*) override {
        return gate_.Simulate(*context, *request);
    }

    grpc::Status Drain(grpc::ServerContext* context, const wire::DrainRequest* request,
                       wire::DrainResponse* response) override {
        return gate_.Drain(*context, *request, response);
    }

    void CloseCommandEntrance() { gate_.Close(); }

  private:
    fs::path sysfs_;
    cryovault::CommandGate gate_;
};

}  // namespace

int main(int argc, char* argv[]) {
    Options options;
    if (!parse_options(argc, argv, &options)) {
        std::cerr << "Usage: " << argv[0] << " --socket /private/worker.sock [--sysfs /sys]"
                  << " [--simulator --node ID --worker ID --incarnation ID --epoch N]\n";
        return 2;
    }

    const auto& socket = options.socket;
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
        options.identity.set_session(session_id());
        Worker worker(options);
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
        worker.CloseCommandEntrance();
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
