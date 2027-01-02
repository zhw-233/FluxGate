#pragma once

#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace fluxgate {

inline constexpr std::size_t http_read_size = 8192;
inline constexpr std::uint64_t kTokenScale = 60'000'000'000ULL;

enum class RedactMode { Off, Fixed, StateAware };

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

  std::size_t request_read_timeout_ms = 10000;
  std::size_t first_response_timeout_ms = 30000;
  std::size_t stream_idle_timeout_ms = 15000;
  std::size_t downstream_write_timeout_ms = 10000;
  std::size_t max_in_flight = 64;
  std::size_t max_in_flight_per_key = 0;
  std::size_t rpm_limit = 0;
  std::size_t rpm_burst = 0;
  std::size_t max_tracked_api_keys = 4096;

  RedactMode redact_mode = RedactMode::Off;
  std::string redact_replacement = "***";
  bool redact_replacement_set = false;
  std::shared_ptr<const std::vector<std::string>> redact_patterns;

  // Validates both CLI and programmatic configurations before scaling to uint64_t.
  [[nodiscard]] std::uint64_t checked_rpm_capacity() const;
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
