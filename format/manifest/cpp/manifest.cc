#include "manifest.h"

#include <array>
#include <charconv>
#include <istream>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <utility>

namespace cryovault::manifest {
namespace {

constexpr std::size_t kMaxEncodedBytes = 64 << 20;
constexpr std::size_t kMaxMembers = 50000;
constexpr std::size_t kMaxObjectKeyBytes = 1024;
constexpr std::string_view kBase64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

bool IsLetterOrDigit(char ch) {
    return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
           (ch >= '0' && ch <= '9');
}

int Sextet(char ch) {
    const auto position = kBase64.find(ch);
    return position == std::string_view::npos ? -1 : static_cast<int>(position);
}

class Parser {
public:
    explicit Parser(std::string_view input) : rest_(input), input_size_(input.size()) {}

    Page Parse() {
        Need(R"({"format":"CRYOVAULT-BUNDLE","version":1,"bundle_id":)");
        Page page{};
        page.bundle_id = Identifier();
        Need(R"(,"attempt_id":)");
        page.attempt_id = Identifier();
        Need(R"(,"volume_uuid":)");
        page.volume_uuid = Identifier();
        Need(R"(,"volume_generation":)");
        page.volume_generation = Number<std::uint32_t>();
        if (page.volume_generation == 0) {
            Reject("invalid volume generation");
        }
        Need(R"(,"page_number":)");
        page.page_number = Number<std::uint32_t>();
        Need(R"(,"first_member":)");
        page.first_member = Number<std::uint32_t>();
        Need(R"(,"members":[)");
        do {
            if (page.members.size() == kMaxMembers) {
                Reject("member count exceeds limit");
            }
            Member member = ParseMember();
            if (member.ordinal != static_cast<std::uint64_t>(page.first_member) + page.members.size()) {
                Reject("unexpected member ordinal");
            }
            page.members.push_back(std::move(member));
        } while (Take(","));
        Need("]}");
        if (!rest_.empty()) {
            Reject("trailing bytes");
        }
        return page;
    }

private:
    bool Take(std::string_view expected) {
        if (rest_.substr(0, expected.size()) != expected) {
            return false;
        }
        rest_.remove_prefix(expected.size());
        return true;
    }

    void Need(std::string_view expected) {
        if (!Take(expected)) {
            Reject("expected canonical V1 manifest syntax");
        }
    }

    [[noreturn]] void Reject(const char* reason) const {
        throw std::runtime_error(std::string(reason) + " at byte " +
                                 std::to_string(input_size_ - rest_.size()));
    }

    template <typename UInt>
    UInt Number() {
        if (rest_.empty() || rest_.front() < '0' || rest_.front() > '9') {
            Reject("expected unsigned integer");
        }
        const char* const first = rest_.data();
        UInt number{};
        const auto result = std::from_chars(first, first + rest_.size(), number);
        if (result.ec != std::errc{} || (result.ptr - first > 1 && *first == '0')) {
            Reject("noncanonical or out-of-range integer");
        }
        rest_.remove_prefix(result.ptr - first);
        return number;
    }

    // The candidate's string fields have ASCII alphabets whose canonical
    // forms never need JSON escapes. The caller validates that alphabet.
    std::string_view Quoted(std::size_t max_size) {
        Need("\"");
        const auto end = rest_.substr(0, max_size + 1).find('"');
        if (end == std::string_view::npos || end == 0) {
            Reject("invalid string size");
        }
        const auto value = rest_.substr(0, end);
        rest_.remove_prefix(end + 1);
        return value;
    }

    std::string Identifier() {
        const auto value = Quoted(128);
        if (!IsLetterOrDigit(value.front()) || value.find_first_not_of(
                "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.:-") != std::string_view::npos) {
            Reject("invalid identifier");
        }
        return std::string(value);
    }

    std::string ReadObjectKey() {
        const auto encoded = Quoted(4 * ((kMaxObjectKeyBytes + 2) / 3));
        if (encoded.size() % 4 != 0) {
            Reject("invalid object key Base64 length");
        }
        std::string key;
        key.reserve(encoded.size() / 4 * 3);
        for (std::size_t i = 0; i < encoded.size(); i += 4) {
            const int a = Sextet(encoded[i]);
            const int b = Sextet(encoded[i + 1]);
            const bool pad_two = encoded[i + 2] == '=';
            const bool pad_one = encoded[i + 3] == '=';
            const int c = pad_two ? 0 : Sextet(encoded[i + 2]);
            const int d = pad_one ? 0 : Sextet(encoded[i + 3]);
            const bool last = i + 4 == encoded.size();
            if (a < 0 || b < 0 || c < 0 || d < 0 ||
                ((pad_one || pad_two) && !last) ||
                (pad_two && (!pad_one || (b & 15) != 0)) ||
                (pad_one && !pad_two && (c & 3) != 0)) {
                Reject("noncanonical object key Base64");
            }
            key.push_back(static_cast<char>((a << 2) | (b >> 4)));
            if (!pad_two) {
                key.push_back(static_cast<char>(((b & 15) << 4) | (c >> 2)));
            }
            if (!pad_one) {
                key.push_back(static_cast<char>(((c & 3) << 6) | d));
            }
        }
        if (key.size() > kMaxObjectKeyBytes) {
            Reject("object key exceeds byte limit");
        }
        return key;
    }

    Member ParseMember() {
        Member member{};
        Need(R"({"ordinal":)");
        member.ordinal = Number<std::uint32_t>();
        Need(R"(,"bucket_id":)");
        member.bucket_id = Identifier();
        Need(R"(,"object_key":)");
        member.object_key = ReadObjectKey();
        Need(R"(,"version_id":)");
        member.version_id = Identifier();
        Need(R"(,"copy_slot":)");
        member.copy_slot = Number<std::uint32_t>();
        Need(R"(,"chunk_index":)");
        member.chunk_index = Number<std::uint32_t>();
        Need(R"(,"segment_id":)");
        member.segment_id = Identifier();
        Need(R"(,"offset":)");
        member.offset = Number<std::uint64_t>();
        Need(R"(,"length":)");
        member.length = Number<std::uint64_t>();
        if (member.length > std::numeric_limits<std::uint64_t>::max() - member.offset) {
            Reject("extent overflows");
        }
        Need(R"(,"sha256":)");
        const auto digest = Quoted(64);
        if (digest.size() != 64 || digest.find_first_not_of("0123456789abcdef") != std::string_view::npos) {
            Reject("invalid SHA-256");
        }
        member.sha256 = digest;
        Need("}");
        return member;
    }

    std::string_view rest_;
    std::size_t input_size_;
};

}  // namespace

Page Decode(std::istream& in) {
    std::string input;
    std::array<char, 8192> buffer{};
    while (in.read(buffer.data(), buffer.size()) || in.gcount() > 0) {
        const auto size = static_cast<std::size_t>(in.gcount());
        if (size > kMaxEncodedBytes - input.size()) {
            throw std::runtime_error("manifest page exceeds encoded size limit");
        }
        input.append(buffer.data(), size);
    }
    if (!in.eof() || in.bad()) {
        throw std::runtime_error("error reading manifest page");
    }
    return Parser(input).Parse();
}

}  // namespace cryovault::manifest
