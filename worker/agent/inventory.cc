#include "inventory.h"

#include <algorithm>
#include <fstream>
#include <iterator>
#include <regex>
#include <stdexcept>
#include <string>
#include <vector>

namespace fs = std::filesystem;
namespace wire = cryovault::worker::v1;

namespace {

std::string attribute(const fs::path& file, bool optional = false) {
    std::ifstream input(file);
    if (!input) {
        if (optional && !fs::exists(file)) {
            return {};
        }
        throw std::runtime_error("cannot read " + file.string());
    }

    const std::string contents(std::istreambuf_iterator<char>{input}, {});
    constexpr auto whitespace = " \r\n\t";
    const auto first = contents.find_first_not_of(whitespace);
    if (first == std::string::npos) {
        return {};
    }
    return contents.substr(first, contents.find_last_not_of(whitespace) - first + 1);
}

}  // namespace

wire::DiscoverResponse cryovault::discover(const fs::path& root, wire::DeviceKind kind) {
    const bool tape = kind == wire::DEVICE_KIND_TAPE;
    const auto device_class = root / "class" / (tape ? "scsi_tape" : "scsi_generic");
    wire::DiscoverResponse result;
    if (!fs::exists(device_class)) {
        return result;
    }

    const std::regex name_pattern(tape ? "st[0-9]+" : "sg[0-9]+");
    std::vector<fs::path> paths;
    for (const auto& entry : fs::directory_iterator(device_class)) {
        if (std::regex_match(entry.path().filename().string(), name_pattern)) {
            paths.push_back(entry.path());
        }
    }
    std::sort(paths.begin(), paths.end());
    for (const auto& path : paths) {
        const auto device = fs::canonical(path / "device");
        if (!tape && attribute(device / "type") != "8") {
            continue;
        }
        auto* found = result.add_paths();
        found->set_kernel_name(path.filename().string());
        found->set_scsi_address(device.filename().string());
        found->set_vendor(attribute(device / "vendor"));
        found->set_model(attribute(device / "model"));
        found->set_firmware_revision(attribute(device / "rev"));
        found->set_wwid(attribute(device / "wwid", true));
    }
    return result;
}
