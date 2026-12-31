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
  for (auto flag :
       {"--listen", "--upstream", "--max-request-header-bytes", "--max-request-bytes",
        "--max-upstream-header-bytes", "--max-error-body-bytes", "--max-read-chunk-bytes",
        "--max-sse-event-bytes", "--help", "-h", "--version", "-v"}) {
    EXPECT_NE(usage.find(flag), std::string::npos) << flag;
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
