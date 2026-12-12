// Read-only parser for the unfrozen CV-007 canonical JSON manifest candidate.
#ifndef CRYOVAULT_FORMAT_MANIFEST_H_
#define CRYOVAULT_FORMAT_MANIFEST_H_

#include <cstdint>
#include <iosfwd>
#include <string>
#include <vector>

namespace cryovault::manifest {

struct Member {
    std::uint32_t ordinal;
    std::string bucket_id;
    std::string object_key;  // Opaque bytes, not a filesystem path.
    std::string version_id;
    std::uint32_t copy_slot;
    std::uint32_t chunk_index;
    std::string segment_id;
    std::uint64_t offset;
    std::uint64_t length;
    std::string sha256;
};

struct Page {
    std::string bundle_id;
    std::string attempt_id;
    std::string volume_uuid;
    std::uint32_t volume_generation;
    std::uint32_t page_number;
    std::uint32_t first_member;
    std::vector<Member> members;
};

// Reads exactly one canonical V1 page. Invalid media and stream errors throw
// std::runtime_error. A page alone supplies no authority to publish anything.
Page Decode(std::istream& in);

}  // namespace cryovault::manifest

#endif  // CRYOVAULT_FORMAT_MANIFEST_H_
