#include "manifest.h"

#include <exception>
#include <fstream>
#include <iostream>
#include <string_view>

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: cryovault-manifest-inspect FILE|-" << '\n';
        return 2;
    }
    try {
        std::ifstream file;
        std::istream* input = &std::cin;
        if (std::string_view(argv[1]) != "-") {
            file.open(argv[1], std::ios::binary);
            if (!file) {
                std::cerr << "cannot open manifest file" << '\n';
                return 1;
            }
            input = &file;
        }
        const auto page = cryovault::manifest::Decode(*input);
        std::cout << "version=1 bundle=" << page.bundle_id << " attempt=" << page.attempt_id
                  << " volume=" << page.volume_uuid << " generation=" << page.volume_generation
                  << " page=" << page.page_number << " first_member=" << page.first_member
                  << " members=" << page.members.size() << '\n';
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
