#include "inventory.h"

#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <fstream>
#include <iterator>
#include <regex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;
namespace wire = cryovault::worker::v1;

namespace {

class DeviceDirectory {
public:
    explicit DeviceDirectory(const fs::path& device)
        : fd_(open(device.c_str(), O_PATH | O_DIRECTORY | O_CLOEXEC)) {
        if (fd_ == -1) {
            throw std::runtime_error("cannot open SCSI device directory " + device.string());
        }
    }

    ~DeviceDirectory() { close(fd_); }
    DeviceDirectory(const DeviceDirectory&) = delete;
    DeviceDirectory& operator=(const DeviceDirectory&) = delete;

    fs::path path() const { return fs::path("/proc/self/fd") / std::to_string(fd_); }

private:
    const int fd_;
};

void check_binding(const fs::path& alias, const fs::path& device, const fs::path& pinned) {
    if (fs::canonical(alias) != device || !fs::equivalent(alias, pinned)) {
        throw std::runtime_error("SCSI device binding changed for " + alias.parent_path().filename().string());
    }
}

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

constexpr size_t vpd_header_size = 4;
constexpr size_t max_vpd_page_size = vpd_header_size + 0xffff;

enum class AttributeRead { present, missing, unavailable };

AttributeRead read_serial_attribute(const fs::path& path, std::string& data) {
    data.resize(max_vpd_page_size + 1);
    const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    if (fd == -1) {
        return errno == ENOENT ? AttributeRead::missing : AttributeRead::unavailable;
    }
    size_t size = 0;
    while (size < data.size()) {
        const auto count = read(fd, data.data() + size, data.size() - size);
        if (count == -1) {
            if (errno == EINTR) {
                continue;
            }
            close(fd);
            return AttributeRead::unavailable;
        }
        if (count == 0) {
            break;
        }
        size += static_cast<size_t>(count);
    }
    close(fd);
    data.resize(size);
    return AttributeRead::present;
}

bool valid_serial_header(const std::string& data, unsigned char peripheral_type) {
    return data.size() >= vpd_header_size && static_cast<unsigned char>(data[0]) == peripheral_type &&
           static_cast<unsigned char>(data[1]) == 0x80 &&
           (static_cast<size_t>(static_cast<unsigned char>(data[2])) << 8 |
            static_cast<unsigned char>(data[3])) == data.size() - vpd_header_size;
}

void read_serial(const fs::path& device, unsigned char peripheral_type, wire::DevicePath& found) {
    std::string serial;
    bool unavailable = false;
    for (const auto* name : {"vpd_pg80", "serial"}) {
        std::string data;
        const auto result = read_serial_attribute(device / name, data);
        if (result == AttributeRead::missing) {
            continue;
        }
        if (result == AttributeRead::unavailable) {
            unavailable = true;
            continue;
        }
        const bool vpd = std::string_view(name) == "vpd_pg80";
        if (data.size() > max_vpd_page_size || (vpd && !valid_serial_header(data, peripheral_type))) {
            found.set_serial_status(wire::UNIT_SERIAL_STATUS_MALFORMED);
            return;
        }
        if (vpd) {
            data.erase(0, vpd_header_size);
        }
        const auto* padding = vpd ? " " : " \r\n\t";
        const auto first = data.find_first_not_of(padding);
        if (first == std::string::npos) {
            continue;
        }
        const auto last = data.find_last_not_of(padding);
        const auto value = data.substr(first, last - first + 1);
        if (!std::all_of(value.begin(), value.end(), [](unsigned char byte) { return byte >= 0x20 && byte <= 0x7e; })) {
            found.set_serial_status(wire::UNIT_SERIAL_STATUS_MALFORMED);
            return;
        }
        if (!serial.empty() && serial != value) {
            found.set_serial_status(wire::UNIT_SERIAL_STATUS_CONFLICTING);
            return;
        }
        serial = value;
    }
    found.set_unit_serial(serial);
    if (unavailable) {
        found.set_serial_status(wire::UNIT_SERIAL_STATUS_UNAVAILABLE);
    } else {
        found.set_serial_status(serial.empty() ? wire::UNIT_SERIAL_STATUS_MISSING : wire::UNIT_SERIAL_STATUS_REPORTED);
    }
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
        const auto alias = path / "device";
        const auto device = fs::canonical(alias);
        const DeviceDirectory directory(device);
        const auto pinned = directory.path();
        check_binding(alias, device, pinned);
        if (!tape && attribute(pinned / "type") != "8") {
            check_binding(alias, device, pinned);
            continue;
        }
        auto* found = result.add_paths();
        found->set_kernel_name(path.filename().string());
        found->set_scsi_address(device.filename().string());
        found->set_vendor(attribute(pinned / "vendor"));
        found->set_model(attribute(pinned / "model"));
        found->set_firmware_revision(attribute(pinned / "rev"));
        found->set_wwid(attribute(pinned / "wwid", true));
        read_serial(pinned, tape ? 0x01 : 0x08, *found);
        check_binding(alias, device, pinned);
    }
    return result;
}
