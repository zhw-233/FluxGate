#include "fluxgate/config.hpp"

#include <gtest/gtest.h>

#include <initializer_list>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>

namespace fluxgate {
namespace {

CliOptions parse(std::initializer_list<std::string_view> args) {
  return parse_cli(args);
}

TEST(ConfigTest, DefaultsMatchWeekOneLimits) {
  const auto options = parse({});
  EXPECT_EQ(options.action, CliAction::Run);
  const auto& config = options.config;
  EXPECT_EQ(config.listen_host, "127.0.0.1");
  EXPECT_EQ(config.listen_port, 8080);
  EXPECT_EQ(config.upstream_host, "127.0.0.1");
  EXPECT_EQ(config.upstream_port, 9000);
  EXPECT_EQ(config.max_request_header_bytes, 16384U);
  EXPECT_EQ(config.max_request_body_bytes, 1048576U);
  EXPECT_EQ(config.max_upstream_header_bytes, 16384U);
  EXPECT_EQ(config.max_error_body_bytes, 65536U);
  EXPECT_EQ(config.max_read_chunk_bytes, 8192U);
  EXPECT_EQ(config.max_sse_event_bytes, 65536U);
}

TEST(ConfigTest, OverridesEndpointsAndAllSixLimits) {
  const auto config = parse({"--listen", "0.0.0.0:1", "--upstream", "my-host.local:65535",
                             "--max-request-header-bytes", "1", "--max-request-bytes", "2",
                             "--max-upstream-header-bytes", "3", "--max-error-body-bytes", "4",
                             "--max-read-chunk-bytes", "5", "--max-sse-event-bytes", "6"})
                          .config;
  EXPECT_EQ(config.listen_host, "0.0.0.0");
  EXPECT_EQ(config.listen_port, 1);
  EXPECT_EQ(config.upstream_host, "my-host.local");
  EXPECT_EQ(config.upstream_port, 65535);
  EXPECT_EQ(config.max_request_header_bytes, 1U);
  EXPECT_EQ(config.max_request_body_bytes, 2U);
  EXPECT_EQ(config.max_upstream_header_bytes, 3U);
  EXPECT_EQ(config.max_error_body_bytes, 4U);
  EXPECT_EQ(config.max_read_chunk_bytes, 5U);
  EXPECT_EQ(config.max_sse_event_bytes, 6U);
}

TEST(ConfigTest, WeekTwoDefaultsAndOverrides) {
  const auto defaults = parse({}).config;
  EXPECT_EQ(defaults.request_read_timeout_ms, 10000U);
  EXPECT_EQ(defaults.first_response_timeout_ms, 30000U);
  EXPECT_EQ(defaults.stream_idle_timeout_ms, 15000U);
  EXPECT_EQ(defaults.downstream_write_timeout_ms, 10000U);
  EXPECT_EQ(defaults.max_in_flight, 64U);
  EXPECT_EQ(defaults.max_in_flight_per_key, 0U);
  EXPECT_EQ(defaults.rpm_limit, 0U);
  EXPECT_EQ(defaults.rpm_burst, 0U);
  EXPECT_EQ(defaults.max_tracked_api_keys, 4096U);

  const auto config = parse({"--request-read-timeout-ms", "1", "--first-response-timeout-ms", "2",
                             "--stream-idle-timeout-ms", "3", "--downstream-write-timeout-ms", "4",
                             "--max-in-flight", "5", "--max-in-flight-per-key", "6", "--rpm-burst",
                             "7", "--rpm-limit", "8", "--max-tracked-api-keys", "9"})
                          .config;
  EXPECT_EQ(config.request_read_timeout_ms, 1U);
  EXPECT_EQ(config.first_response_timeout_ms, 2U);
  EXPECT_EQ(config.stream_idle_timeout_ms, 3U);
  EXPECT_EQ(config.downstream_write_timeout_ms, 4U);
  EXPECT_EQ(config.max_in_flight, 5U);
  EXPECT_EQ(config.max_in_flight_per_key, 6U);
  EXPECT_EQ(config.rpm_burst, 7U);
  EXPECT_EQ(config.rpm_limit, 8U);
  EXPECT_EQ(config.max_tracked_api_keys, 9U);
}

TEST(ConfigTest, BracketedIPv6UsesBareAddressForResolution) {
  const auto config = parse({"--upstream", "[::1]:9001"}).config;
  EXPECT_EQ(config.upstream_host, "::1");
  EXPECT_EQ(config.upstream_port, 9001);
}

TEST(ConfigTest, HelpAndVersionAcceptShortAndLongForms) {
  for (auto flag : {"-h", "--help"}) {
    EXPECT_EQ(parse({flag}).action, CliAction::Help);
  }
  for (auto flag : {"-v", "--version"}) {
    EXPECT_EQ(parse({flag}).action, CliAction::Version);
  }
}

TEST(ConfigTest, UsageListsEverySupportedFlag) {
  std::ostringstream out;
  print_usage(out);
  const auto usage = out.str();
  for (auto flag : {"--listen",
                    "--upstream",
                    "--max-request-header-bytes",
                    "--max-request-bytes",
                    "--max-upstream-header-bytes",
                    "--max-error-body-bytes",
                    "--max-read-chunk-bytes",
                    "--max-sse-event-bytes",
                    "--request-read-timeout-ms",
                    "--first-response-timeout-ms",
                    "--stream-idle-timeout-ms",
                    "--downstream-write-timeout-ms",
                    "--max-in-flight",
                    "--max-in-flight-per-key",
                    "--rpm-limit",
                    "--rpm-burst",
                    "--max-tracked-api-keys",
                    "--help",
                    "-h",
                    "--version",
                    "-v"}) {
    EXPECT_NE(usage.find(flag), std::string::npos) << flag;
  }
}

TEST(ConfigTest, ValidatesWeekTwoNumericRanges) {
  for (auto flag : {"--request-read-timeout-ms", "--first-response-timeout-ms",
                    "--stream-idle-timeout-ms", "--downstream-write-timeout-ms"}) {
    SCOPED_TRACE(flag);
    EXPECT_NO_THROW(parse({flag, "1"}));
    EXPECT_NO_THROW(parse({flag, "86400000"}));
    EXPECT_THROW(parse({flag, "0"}), std::invalid_argument);
    EXPECT_THROW(parse({flag, "86400001"}), std::invalid_argument);
  }
  for (auto flag : {"--max-in-flight", "--max-tracked-api-keys"}) {
    SCOPED_TRACE(flag);
    EXPECT_NO_THROW(parse({flag, "1"}));
    EXPECT_THROW(parse({flag, "0"}), std::invalid_argument);
  }
  for (auto flag : {"--max-in-flight-per-key", "--rpm-limit", "--rpm-burst"}) {
    SCOPED_TRACE(flag);
    EXPECT_NO_THROW(parse({flag, "0"}));
    for (auto value : {"", "-1", "+1", " 0", "0x1", "1.0", "18446744073709551616"}) {
      EXPECT_THROW(parse({"--rpm-limit", "1", flag, value}), std::invalid_argument);
    }
  }
}

TEST(ConfigTest, ValidatesEffectiveBurstAndScaledRpmAfterParsingAllFlags) {
  EXPECT_THROW(parse({"--rpm-burst", "1"}), std::invalid_argument);
  EXPECT_THROW(parse({"--rpm-burst", "1", "--rpm-limit", "0"}), std::invalid_argument);
  EXPECT_THROW(parse({"--rpm-limit", "0", "--rpm-burst", "1"}), std::invalid_argument);
  EXPECT_NO_THROW(parse({"--rpm-burst", "1", "--rpm-limit", "10"}));
  // floor(UINT64_MAX / 60e9) for capacity, floor(UINT64_MAX / 1e9) for units/sec.
  EXPECT_NO_THROW(parse({"--rpm-limit", "307445734", "--rpm-burst", "0"}));
  EXPECT_THROW(parse({"--rpm-limit", "307445735"}), std::invalid_argument);
  EXPECT_THROW(parse({"--rpm-limit", "1", "--rpm-burst", "307445735"}), std::invalid_argument);
  if constexpr (sizeof(std::size_t) > 4) {
    EXPECT_NO_THROW(parse({"--rpm-limit", "18446744073", "--rpm-burst", "307445734"}));
    EXPECT_THROW(parse({"--rpm-limit", "18446744074", "--rpm-burst", "1"}), std::invalid_argument);
  }
}

TEST(ConfigTest, RejectsUnknownOptionsAndMissingValues) {
  for (auto arg : {"--unknown", "--versionx", "-x", "extra", "--listen", "--upstream",
                   "--max-read-chunk-bytes"}) {
    SCOPED_TRACE(arg);
    EXPECT_THROW(parse({arg}), std::invalid_argument);
  }
  EXPECT_THROW(parse({"--listen", "--help"}), std::invalid_argument);
}

TEST(ConfigTest, RejectsInvalidHostsAndPorts) {
  for (auto value : {"", "host", ":1", "host:", "host:0", "host:-1", "host:+80", "host:65536",
                     "host:80x", "host:80:80", "a b:80", "http://host:80", "host/path:80",
                     "1.2.3.999:80", "bad..name:80", "[host]:80", "::1:80", "[::1:80"}) {
    SCOPED_TRACE(value);
    EXPECT_THROW(parse({"--listen", value}), std::invalid_argument);
    EXPECT_THROW(parse({"--upstream", value}), std::invalid_argument);
  }
}

TEST(ConfigTest, RejectsZeroNonDecimalAndOverflowingLimits) {
  for (auto flag : {"--max-request-header-bytes", "--max-upstream-header-bytes"}) {
    if constexpr (sizeof(std::size_t) > 4) {
      EXPECT_NO_THROW(parse({flag, "4294967293"}));
    }
    EXPECT_THROW(parse({flag, "4294967294"}), std::invalid_argument);
    EXPECT_THROW(parse({flag, "4294967295"}), std::invalid_argument);
    EXPECT_THROW(parse({flag, "4294967296"}), std::invalid_argument);
  }
  for (auto flag :
       {"--max-request-header-bytes", "--max-request-bytes", "--max-upstream-header-bytes",
        "--max-error-body-bytes", "--max-read-chunk-bytes", "--max-sse-event-bytes"}) {
    SCOPED_TRACE(flag);
    for (auto value : {"", "0", "-1", "+1", " 1", "2KB", "1.0", "18446744073709551616"}) {
      SCOPED_TRACE(value);
      EXPECT_THROW(parse({flag, value}), std::invalid_argument);
    }
  }
}

}  // namespace
}  // namespace fluxgate
