#pragma once

#include <filesystem>

#include "worker_inventory.pb.h"

namespace cryovault {

worker::v1::DiscoverResponse discover(
    const std::filesystem::path& sysfs_root, worker::v1::DeviceKind kind);

}  // namespace cryovault
