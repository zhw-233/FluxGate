#include "fluxgate/config.hpp"

#include <algorithm>
#include <boost/asio/ip/address.hpp>
#include <charconv>
#include <iterator>
#include <limits>
#include <ostream>
#include <stdexcept>

namespace fluxgate {
namespace {

// Reserve flat_buffer read headroom and Beast's final chunk CRLF allowance.
constexpr auto max_header_bytes =
    std::min<std::size_t>(std::numeric_limits<std::size_t>::max() - http_read_size,
                          std::numeric_limits<std::uint32_t>::max() - 2);

using LimitMember = std::size_t Config::*;

struct Limit {
  std::string_view flag;
  LimitMember member;
};

constexpr Limit limits[] = {
    {"--max-request-header-bytes", &Config::max_request_header_bytes},
    {"--max-request-bytes", &Config::max_request_body_bytes},
    {"--max-upstream-header-bytes", &Config::max_upstream_header_bytes},
    {"--max-error-body-bytes", &Config::max_error_body_bytes},
    {"--max-read-chunk-bytes", &Config::max_read_chunk_bytes},
    {"--max-sse-event-bytes", &Config::max_sse_event_bytes},
};

template <class T>
bool positive_integer(std::string_view value, T& result) {
  if (value.empty()) {
    return false;
  }
  const auto* end = value.data() + value.size();
  const auto [ptr, error] = std::from_chars(value.data(), end, result);
  return error == std::errc{} && ptr == end && result != 0;
}

bool valid_host(std::string_view host) {
  if (host.empty() || host.size() > 253) {
    return false;
  }
  if (host.find_first_not_of("0123456789.") == std::string_view::npos) {
    boost::system::error_code ec;
    boost::asio::ip::make_address_v4(std::string(host), ec);
    return !ec;
  }
  constexpr std::string_view allowed =
      "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-";
  while (!host.empty()) {
    const auto dot = host.find('.');
    const auto label = host.substr(0, dot);
    if (label.empty() || label.size() > 63 || label.front() == '-' || label.back() == '-' ||
        label.find_first_not_of(allowed) != std::string_view::npos) {
      return false;
    }
    if (dot == std::string_view::npos) {
      break;
    }
    host.remove_prefix(dot + 1);
  }
  return true;
}

bool parse_endpoint(std::string_view value, std::string& host, std::uint16_t& port) {
  const auto colon = value.rfind(':');
  if (colon == std::string_view::npos || !positive_integer(value.substr(colon + 1), port)) {
    return false;
  }
  const auto name = value.substr(0, colon);
  if (name.starts_with('[') && name.ends_with(']')) {
    host = name.substr(1, name.size() - 2);
    boost::system::error_code ec;
    boost::asio::ip::make_address_v6(host, ec);
    return !ec && host.find('%') == std::string::npos;
  }
  host = name;
  return valid_host(host);
}

}  // namespace

CliOptions parse_cli(std::span<const std::string_view> args) {
  CliOptions options;
  auto& config = options.config;
  for (std::size_t i = 0; i < args.size(); ++i) {
    const auto flag = args[i];
    if (flag == "--help" || flag == "-h") {
      options.action = CliAction::Help;
      continue;
    }
    if (flag == "--version" || flag == "-v") {
      options.action = CliAction::Version;
      continue;
    }

    const auto* limit = std::ranges::find(limits, flag, &Limit::flag);
    if (limit == std::end(limits) && flag != "--listen" && flag != "--upstream") {
      throw std::invalid_argument("unknown option: " + std::string(flag));
    }
    if (++i == args.size() || args[i].starts_with("--")) {
      throw std::invalid_argument("missing value for " + std::string(flag));
    }
    const auto value = args[i];
    if (limit == std::end(limits)) {
      const bool valid = flag == "--listen"
                             ? parse_endpoint(value, config.listen_host, config.listen_port)
                             : parse_endpoint(value, config.upstream_host, config.upstream_port);
      if (!valid) {
        throw std::invalid_argument(std::string(flag) + " requires host:port with port 1..65535");
      }
    } else {
      auto& bytes = config.*limit->member;
      const bool header = limit->member == &Config::max_request_header_bytes ||
                          limit->member == &Config::max_upstream_header_bytes;
      if (!positive_integer(value, bytes) || bytes > std::string{}.max_size() ||
          (header && bytes > max_header_bytes)) {
        throw std::invalid_argument(std::string(flag) + " requires a positive in-range byte count");
      }
    }
  }
  return options;
}

void print_usage(std::ostream& out) {
  const Config defaults;
  out << "Usage: fluxgate [options]\n"
      << "  --listen <host:port> (default " << defaults.listen_host << ':' << defaults.listen_port
      << ")\n"
      << "  --upstream <host:port> (default " << defaults.upstream_host << ':'
      << defaults.upstream_port << ")\n";
  for (const auto& limit : limits) {
    out << "  " << limit.flag << " <N> (default " << defaults.*limit.member << ")\n";
  }
  out << "  --help, -h\n  --version, -v\n";
}

}  // namespace fluxgate
