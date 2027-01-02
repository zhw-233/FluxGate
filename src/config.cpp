#include "fluxgate/config.hpp"

#include <algorithm>
#include <boost/asio/ip/address.hpp>
#include <charconv>
#include <cstdio>
#include <iterator>
#include <limits>
#include <ostream>
#include <set>
#include <stdexcept>
#include <utility>

#include "redaction_utf8.hpp"

namespace fluxgate {
namespace {

// Reserve flat_buffer read headroom and Beast's final chunk CRLF allowance.
const auto max_header_bytes = std::min<std::size_t>(
    {std::numeric_limits<std::size_t>::max() - http_read_size,
     std::numeric_limits<std::uint32_t>::max() - 2, std::string{}.max_size()});

using LimitMember = std::size_t Config::*;
constexpr auto max_count = std::numeric_limits<std::size_t>::max();
constexpr std::size_t max_timeout_ms = 86'400'000;

struct Limit {
  std::string_view flag;
  LimitMember member;
  std::size_t maximum = std::string{}.max_size();
  bool allow_zero = false;
};

const Limit limits[] = {
    {"--max-request-header-bytes", &Config::max_request_header_bytes, max_header_bytes},
    {"--max-request-bytes", &Config::max_request_body_bytes},
    {"--max-upstream-header-bytes", &Config::max_upstream_header_bytes, max_header_bytes},
    {"--max-error-body-bytes", &Config::max_error_body_bytes},
    {"--max-read-chunk-bytes", &Config::max_read_chunk_bytes},
    {"--max-sse-event-bytes", &Config::max_sse_event_bytes},
    {"--request-read-timeout-ms", &Config::request_read_timeout_ms, max_timeout_ms},
    {"--first-response-timeout-ms", &Config::first_response_timeout_ms, max_timeout_ms},
    {"--stream-idle-timeout-ms", &Config::stream_idle_timeout_ms, max_timeout_ms},
    {"--downstream-write-timeout-ms", &Config::downstream_write_timeout_ms, max_timeout_ms},
    {"--max-in-flight", &Config::max_in_flight, max_count},
    {"--max-in-flight-per-key", &Config::max_in_flight_per_key, max_count, true},
    {"--rpm-limit", &Config::rpm_limit, max_count, true},
    {"--rpm-burst", &Config::rpm_burst, max_count, true},
    {"--max-tracked-api-keys", &Config::max_tracked_api_keys, max_count},
};

template <class T>
bool non_negative_integer(std::string_view value, T& result) {
  if (value.empty()) {
    return false;
  }
  const auto* end = value.data() + value.size();
  const auto [ptr, error] = std::from_chars(value.data(), end, result);
  return error == std::errc{} && ptr == end;
}

template <class T>
bool positive_integer(std::string_view value, T& result) {
  return non_negative_integer(value, result) && result != 0;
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

struct Dictionary {
  std::set<std::string, std::less<>> seen;
  std::vector<std::string> words;
  std::size_t dictionary_bytes = 0;
  std::size_t file_bytes = 0;
  bool supplied = false;

  void add(std::string_view word) {
    if (word.empty() || !redaction::valid_literal(word, redaction::max_pattern_bytes)) {
      throw std::invalid_argument("invalid UTF-8 redaction pattern or length");
    }
    if (seen.contains(word)) {
      return;
    }
    if (words.size() == redaction::max_patterns ||
        word.size() > redaction::max_dictionary_bytes - dictionary_bytes) {
      throw std::invalid_argument("redaction dictionary exceeds count or byte limit");
    }
    dictionary_bytes += word.size();
    words.emplace_back(word);
    seen.insert(words.back());
  }

  void load(std::string_view path) {
    if (path.empty() || path.find('\0') != path.npos) {
      throw std::invalid_argument("invalid --redact-words-file path");
    }
    // Distinguish a read error (including a directory on macOS) from clean EOF.
    const auto close_file = [](std::FILE* stream) noexcept { std::fclose(stream); };
    std::unique_ptr<std::FILE, decltype(close_file)> file(
        std::fopen(std::string(path).c_str(), "rb"), close_file);
    if (!file) {
      throw std::invalid_argument("cannot open --redact-words-file");
    }
    std::string line;
    const auto start = file_bytes;
    bool cr = false;
    for (int c = std::fgetc(file.get()); c != EOF; c = std::fgetc(file.get())) {
      const auto byte = static_cast<char>(c);
      if (++file_bytes > 4 * 1024 * 1024) {
        throw std::invalid_argument("redaction files exceed 4 MiB");
      }
      if ((cr && byte != '\n') || byte == '\0') {
        throw std::invalid_argument("invalid CR or NUL in --redact-words-file");
      }
      cr = byte == '\r';
      if (cr) {
        continue;
      }
      if (byte == '\n') {
        if (!line.empty()) {
          add(line);
        }
        line.clear();
      } else {
        if (line.size() == redaction::max_pattern_bytes) {
          throw std::invalid_argument("redaction pattern exceeds 1024 bytes");
        }
        line += byte;
        if (file_bytes - start == redaction::bom.size() && line == redaction::bom) {
          line.clear();
        }
      }
    }
    if (cr || std::ferror(file.get())) {
      throw std::invalid_argument("invalid or unreadable --redact-words-file");
    }
    if (!line.empty()) {
      add(line);
    }
  }
};

void parse_redaction(Config& config, Dictionary& dictionary, std::string_view flag,
                     std::string_view value) {
  if (flag == "--redact-mode") {
    if (value == "off") {
      config.redact_mode = RedactMode::Off;
    } else if (value == "fixed") {
      config.redact_mode = RedactMode::Fixed;
    } else if (value == "state-aware") {
      config.redact_mode = RedactMode::StateAware;
    } else {
      throw std::invalid_argument("invalid --redact-mode");
    }
  } else if (flag == "--redact-replacement") {
    if (!redaction::valid_literal(value, redaction::max_replacement_bytes)) {
      throw std::invalid_argument("invalid --redact-replacement");
    }
    config.redact_replacement = value;
    config.redact_replacement_set = true;
  } else {
    dictionary.supplied = true;
    if (flag == "--redact-word") {
      dictionary.add(value);
    } else {
      dictionary.load(value);
    }
  }
}

}  // namespace

std::uint64_t Config::checked_rpm_capacity() const {
  if (rpm_limit == 0 && rpm_burst != 0) {
    throw std::invalid_argument("--rpm-burst requires a positive --rpm-limit");
  }
  constexpr auto max_units = std::numeric_limits<std::uint64_t>::max();
  const auto burst = rpm_burst == 0 ? rpm_limit : rpm_burst;
  if (rpm_limit > max_units / 1'000'000'000ULL || burst > max_units / kTokenScale) {
    throw std::invalid_argument("--rpm-limit or effective --rpm-burst exceeds token bucket range");
  }
  return burst * kTokenScale;
}

CliOptions parse_cli(std::span<const std::string_view> args) {
  CliOptions options;
  auto& config = options.config;
  Dictionary dictionary;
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

    const auto equals = flag.find('=');
    const auto name = flag.substr(0, equals);
    if (name == "--redact-mode" || name == "--redact-word" || name == "--redact-words-file" ||
        name == "--redact-replacement") {
      if (equals == flag.npos && ++i == args.size()) {
        throw std::invalid_argument("missing value for " + std::string(name));
      }
      parse_redaction(config, dictionary, name,
                      equals == flag.npos ? args[i] : flag.substr(equals + 1));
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
      auto& count = config.*limit->member;
      const bool valid =
          limit->allow_zero ? non_negative_integer(value, count) : positive_integer(value, count);
      if (!valid || count > limit->maximum) {
        throw std::invalid_argument(std::string(flag) + " requires an integer in range " +
                                    (limit->allow_zero ? "0.." : "1..") +
                                    std::to_string(limit->maximum));
      }
    }
  }
  (void)config.checked_rpm_capacity();
  if (options.action == CliAction::Run) {
    if (config.redact_mode == RedactMode::Off) {
      if (dictionary.supplied || config.redact_replacement_set) {
        throw std::invalid_argument("redaction options require an enabled --redact-mode");
      }
    } else {
      if (dictionary.words.empty()) {
        throw std::invalid_argument("empty redaction dictionary");
      }
      config.redact_patterns =
          std::make_shared<const std::vector<std::string>>(std::move(dictionary.words));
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
  out << "  --redact-mode <off|fixed|state-aware> (default off)\n"
      << "  --redact-word <pattern> (repeatable)\n"
      << "  --redact-words-file <path> (repeatable)\n"
      << "  --redact-replacement <text> (default " << defaults.redact_replacement << ")\n";
  out << "  --help, -h\n  --version, -v\n";
}

}  // namespace fluxgate
