#include "manifest.h"

#include <algorithm>
#include <array>
#include <fstream>
#include <iostream>
#include <iterator>
#include <sstream>
#include <stdexcept>
#include <streambuf>
#include <string>
#include <string_view>
#include <utility>

namespace {

using cryovault::manifest::Decode;

void Check(bool found, std::string_view message) {
    if (!found) {
        throw std::runtime_error(std::string(message));
    }
}

std::string Substitute(std::string raw, std::string_view old, std::string_view replacement) {
    const auto pos = raw.find(old);
    Check(pos != std::string::npos, "fixture does not contain target field");
    raw.replace(pos, old.size(), replacement);
    return raw;
}

void RejectStream(std::istream& in, std::string_view name, std::string_view diagnostic = "") {
    try {
        Decode(in);
    } catch (const std::runtime_error& error) {
        Check(std::string_view(error.what()).find(diagnostic) != std::string_view::npos, diagnostic);
        return;
    }
    throw std::runtime_error("accepted malformed media: " + std::string(name));
}

void Reject(std::string raw, std::string_view name) {
    std::istringstream in(std::move(raw));
    RejectStream(in, name);
}

class RepeatingInput : public std::streambuf {
    std::streamsize xsgetn(char* dest, std::streamsize n) override {
        std::fill_n(dest, n, 'x');
        return n;
    }
};

void CheckGolden(const std::string& raw) {
    std::istringstream input(raw);
    const auto page = Decode(input);
    Check(page.bundle_id == "bundle-A" && page.attempt_id == "attempt-B" &&
          page.volume_uuid == "volume-C" && page.volume_generation == 7 &&
          page.page_number == 9 && page.first_member == 12 && page.members.size() == 2,
          "golden page identities differ");
    const auto& one = page.members[0];
    Check(one.ordinal == 12 && one.bucket_id == "bucket-D" && one.object_key == "/leaf\xff" &&
          one.version_id == "version-E" && one.copy_slot == 1 && one.chunk_index == 0 &&
          one.segment_id == "segment-F" && one.offset == 1048576 && one.length == 3 &&
          one.sha256 == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
          "first golden member differs");
    const auto& two = page.members[1];
    Check(two.ordinal == 13 && two.bucket_id == "bucket-D" && two.object_key == "folder/empty" &&
          two.version_id == "version-G" && two.copy_slot == 1 && two.chunk_index == 0 &&
          two.segment_id == "segment-F" && two.offset == 1048579 && two.length == 0 &&
          two.sha256 == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
          "second golden member differs");
}

std::string Hex(std::string_view bytes) {
    std::string result;
    constexpr std::string_view digits = "0123456789abcdef";
    for (const unsigned char byte : bytes) {
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 15]);
    }
    return result;
}

void CheckSharedWireCases(const std::string& raw, const char* table) {
    std::ifstream input(table, std::ios::binary);
    Check(static_cast<bool>(input), "could not open shared wire vectors");
    std::size_t count = 0;
    for (std::string line; std::getline(input, line);) {
        if (line.empty() || line.front() == '#') {
            continue;
        }
        std::array<std::string_view, 4> fields;
        std::string_view rest(line);
        for (std::size_t i = 0; i < fields.size() - 1; ++i) {
            const auto tab = rest.find('\t');
            Check(tab != std::string_view::npos, "incomplete shared wire vector");
            fields[i] = rest.substr(0, tab);
            rest.remove_prefix(tab + 1);
        }
        Check(rest.find('\t') == std::string_view::npos, "too many shared vector fields");
        fields.back() = rest;
        auto vector = Substitute(raw, fields[2], fields[3]);
        ++count;
        if (fields[1] == "reject") {
            Reject(std::move(vector), fields[0]);
        } else {
            try {
                std::istringstream candidate(std::move(vector));
                Check(Hex(Decode(candidate).members.at(0).object_key) == fields[1], "decoded object key differs");
            } catch (const std::exception& error) {
                throw std::runtime_error(std::string(fields[0]) + ": " + error.what());
            }
        }
    }
    Check(input.eof() && !input.bad(), "error reading shared wire vectors");
    Check(count != 0, "no shared wire vectors");
}

void CheckTruncation(const std::string& raw) {
    for (std::size_t length = 0; length < raw.size(); ++length) {
        Reject(raw.substr(0, length), "truncated input");
    }
}

void CheckDamage(const std::string& raw) {
    Reject(raw + " ", "trailing whitespace");
    Reject(raw + raw, "multiple pages");
    Reject(Substitute(raw, R"("version":1)", R"("version":2)"), "future version");
    Reject(Substitute(raw, R"("version":1)", R"("version":1,"version":1)"), "duplicate key");
    Reject(Substitute(raw, R"("version":1)", R"("version":1,"unknown":0)"), "unknown field");
    Reject(Substitute(raw, R"("ordinal":13)", R"("ordinal":12)"), "duplicate ordinal");
    Reject(Substitute(raw, R"("offset":1048576)", R"("offset":18446744073709551615)"), "overflowing extent");
    Reject(Substitute(raw, R"("offset":1048576)", R"("offset":18446744073709551616)"), "overflowing uint64");
    Reject(Substitute(raw, R"("page_number":9)", R"("page_number":4294967296)"), "overflowing uint32");
    Reject(Substitute(raw, R"("page_number":9)", R"("page_number":09)"), "noncanonical integer");
    Reject(Substitute(raw, R"("volume_generation":7)", R"("volume_generation":0)"), "zero generation");
    Reject(Substitute(raw, "bundle-A", R"(\u0062undle-A)"), "escaped identifier");
    Reject(Substitute(raw, "L2xlYWb/", "YR=="), "noncanonical Base64 with two pad characters");
    Reject(Substitute(raw, "L2xlYWb/", "YWJ="), "noncanonical Base64 with one pad character");
    Reject(Substitute(raw, "L2xlYWb/", "YQ==YQ=="), "internal Base64 padding");
    std::istringstream padded(Substitute(raw, "L2xlYWb/", "YQ=="));
    Check(Decode(padded).members[0].object_key == "a", "valid padded Base64 differs");
    Reject(Substitute(raw, "L2xlYWb/", std::string(1368, 'A')), "decoded key longer than 1024 bytes");
    Reject(Substitute(raw, "ba7816", "BA7816"), "uppercase hash");

    std::istringstream broken;
    broken.setstate(std::ios::badbit);
    RejectStream(broken, "stream failure", "error reading manifest page");
    RepeatingInput endless;
    std::istream oversized(&endless);
    RejectStream(oversized, "oversized page", "encoded size limit");
}

std::string ReadFixture(const char* path) {
    std::ifstream input(path, std::ios::binary);
    Check(static_cast<bool>(input), "could not open the shared golden fixture");
    return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}

}  // namespace

int main(int argc, char** argv) {
    try {
        Check(argc == 4, "expected two shared golden pages and wire vector paths");
        const auto raw = ReadFixture(argv[1]);
        const auto continuation = ReadFixture(argv[2]);
        CheckGolden(raw);
        std::istringstream next(continuation);
        Check(Decode(next).members.at(0).object_key == "/continued\xff", "continuation key differs");
        CheckDamage(raw);
        CheckTruncation(raw);
        CheckTruncation(continuation);
        CheckSharedWireCases(raw, argv[3]);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
