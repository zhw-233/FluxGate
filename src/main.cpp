#include <iostream>
#include <string_view>

#include "fluxgate/version.hpp"

int main(int argc, char* argv[]) {
  if (argc == 1) {
    std::cerr << "FluxGate proxy server is scheduled for Week 1 (see specs/001-streaming-proxy/).\n"
              << "Run `fluxgate --help` or `fluxgate --version`.\n";
    return 0;
  }

  for (int i = 1; i < argc; ++i) {
    const std::string_view arg{argv[i]};
    if (arg == "--version" || arg == "-v") {
      std::cout << "fluxgate " << fluxgate::version() << '\n';
      return 0;
    }
    if (arg == "--help" || arg == "-h") {
      std::cout << "Usage: fluxgate [--version] [--help]\n"
                << "FluxGate C++20 LLM Streaming Gateway (Day 0 bootstrap).\n";
      return 0;
    }

    std::cerr << "fluxgate: unknown option: " << arg << '\n'
              << "Usage: fluxgate [--version] [--help]\n";
    return 2;
  }

  return 0;
}
