#pragma once

#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <span>
#include <string>
#include <string_view>

namespace fluxgate {

inline constexpr std::size_t http_read_size = 8192;

struct Config {
  std::string listen_host = "127.0.0.1";
  std::uint16_t listen_port = 8080;
  std::string upstream_host = "127.0.0.1";
  std::uint16_t upstream_port = 9000;

  std::size_t max_request_header_bytes = 16384;
  std::size_t max_request_body_bytes = 1048576;
  std::size_t max_upstream_header_bytes = 16384;
  std::size_t max_error_body_bytes = 65536;
  std::size_t max_read_chunk_bytes = 8192;
  std::size_t max_sse_event_bytes = 65536;
};

enum class CliAction { Run, Help, Version };

struct CliOptions {
  Config config;
  CliAction action = CliAction::Run;
};

// Arguments exclude argv[0]. Throws std::invalid_argument for an invalid option or value.
[[nodiscard]] CliOptions parse_cli(std::span<const std::string_view> args);
void print_usage(std::ostream& out);

}  // namespace fluxgate
