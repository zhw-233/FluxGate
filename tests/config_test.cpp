#include "fluxgate/config.hpp"

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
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
                    "--redact-mode",
                    "--redact-word <",
                    "--redact-words-file",
                    "--redact-replacement",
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

TEST(ConfigTest, RedactionModesLiteralValuesAndSharedDictionary) {
  const auto defaults = parse({}).config;
  EXPECT_EQ(defaults.redact_mode, RedactMode::Off);
  EXPECT_FALSE(defaults.redact_patterns);
  EXPECT_EQ(defaults.redact_replacement, "***");
  EXPECT_FALSE(defaults.redact_replacement_set);

  const auto fixed =
      parse({"--redact-word", "--secret", "--redact-word=--secret", "--redact-word=敏感",
             "--redact-mode=fixed", "--redact-replacement", "--literal"})
          .config;
  EXPECT_EQ(fixed.redact_mode, RedactMode::Fixed);
  ASSERT_TRUE(fixed.redact_patterns);
  EXPECT_EQ(*fixed.redact_patterns, (std::vector<std::string>{"--secret", "敏感"}));
  const Config copy = fixed;
  EXPECT_EQ(copy.redact_patterns, fixed.redact_patterns);
  EXPECT_TRUE(copy.redact_replacement_set);
  EXPECT_EQ(copy.redact_replacement, "--literal");
  const auto aware =
      parse({"--redact-mode", "state-aware", "--redact-word=x", "--redact-replacement="}).config;
  EXPECT_EQ(aware.redact_mode, RedactMode::StateAware);
  EXPECT_TRUE(aware.redact_replacement_set);
  EXPECT_TRUE(aware.redact_replacement.empty());
  EXPECT_NO_THROW(parse({"--redact-mode=fixed", "--redact-word=x", "--redact-replacement", ""}));
  EXPECT_EQ(parse({"--redact-mode=fixed", "--help"}).action, CliAction::Help);
}

TEST(ConfigTest, RejectsInvalidRedactionFlagsAndByteSequences) {
  for (auto flag : {"--redact-mode", "--redact-word", "--redact-words-file", "--redact-replacement",
                    "--redact-mode=unknown", "--redact-mode=fixed", "--redact-mode=state-aware",
                    "--redact-word=x", "--redact-replacement=***"}) {
    EXPECT_THROW(parse({flag}), std::invalid_argument) << flag;
  }
  EXPECT_THROW(parse({"--redact-mode", "off", "--redact-replacement", "***"}),
               std::invalid_argument);
  EXPECT_THROW(parse({"--redact-mode=fixed", "--redact-word="}), std::invalid_argument);
  for (auto bad :
       {std::string_view("a\0b", 3), std::string_view("\xc0\x80"), std::string_view("\xe0\xa0"),
        std::string_view("\xed\xa0\x80"), std::string_view("\xf4\x90\x80\x80")}) {
    EXPECT_THROW(parse({"--redact-mode=fixed", "--redact-word", bad}), std::invalid_argument);
    EXPECT_THROW(parse({"--redact-mode=fixed", "--redact-word=x", "--redact-replacement", bad}),
                 std::invalid_argument);
  }
  EXPECT_NO_THROW(parse({"--redact-mode=fixed", "--redact-word", std::string(1024, 'a'),
                         "--redact-replacement", std::string(256, 'x')}));
  EXPECT_THROW(parse({"--redact-mode=fixed", "--redact-word", std::string(1025, 'a')}),
               std::invalid_argument);
  EXPECT_THROW(parse({"--redact-mode=fixed", "--redact-word=x", "--redact-replacement",
                      std::string(257, 'x')}),
               std::invalid_argument);
}

class DictionaryTest : public testing::Test {
 protected:
  const std::string path = testing::TempDir() + "fluxgate-dict-" + std::to_string(::getpid());
  void TearDown() override {
    std::filesystem::remove(path);
  }
  void write(std::string_view bytes) {
    std::ofstream file(path, std::ios::binary);
    ASSERT_TRUE(file << bytes);
    file.close();
    ASSERT_TRUE(file);
  }
  Config load() const {
    return parse({"--redact-mode=fixed", "--redact-words-file", path}).config;
  }
};

TEST_F(DictionaryTest, PreservesLiteralLinesStripsOnlyInitialBomAndDeduplicatesAcrossFiles) {
  write("\xef\xbb\xbf#literal\r\n\n\r\n \t\n\xef\xbb\xbfword\n😀");
  const auto config = parse({"--redact-mode=fixed", "--redact-words-file", path,
                             "--redact-words-file=" + path, "--redact-word=😀"})
                          .config;
  ASSERT_TRUE(config.redact_patterns);
  EXPECT_EQ(*config.redact_patterns,
            (std::vector<std::string>{"#literal", " \t", "\xef\xbb\xbfword", "😀"}));
}

TEST_F(DictionaryTest, RejectsUnreadableEmptyMalformedOrOversizedFiles) {
  EXPECT_THROW(load(), std::invalid_argument);
  EXPECT_THROW(parse({"--redact-mode=fixed", "--redact-word=ok", "--redact-words-file", "."}),
               std::invalid_argument);
  for (const auto& bytes :
       std::vector<std::string>{"", "\xef\xbb\xbf\r\n", "x\ry", "x\r", "x\n\xff",
                                std::string("a\0b", 3), std::string(1025, 'a')}) {
    write(bytes);
    EXPECT_THROW(load(), std::invalid_argument);
  }
  write("");
  EXPECT_THROW(parse({"--redact-mode=off", "--redact-words-file", path}), std::invalid_argument);
}

TEST_F(DictionaryTest, EnforcesCumulativeRawBytesEvenForDuplicates) {
  std::string block(1023, 'a');
  block += '\n';
  std::string bytes;
  for (int i = 0; i < 2048; ++i) {
    bytes += block;
  }
  write(bytes);
  const auto twice = [&] {
    return parse({"--redact-mode=fixed", "--redact-words-file", path, "--redact-words-file", path});
  };
  EXPECT_EQ(twice().config.redact_patterns->size(), 1U);
  write(bytes + "\n");
  EXPECT_THROW(twice(), std::invalid_argument);
}

TEST_F(DictionaryTest, EnforcesDeduplicatedCountAndByteCapsAtBoundary) {
  std::string bytes;
  for (int i = 0; i < 4096; ++i) {
    bytes += std::to_string(i) + "\n";
  }
  write(bytes + "0\n");
  EXPECT_EQ(load().redact_patterns->size(), 4096U);
  write(bytes + "4096");
  EXPECT_THROW(load(), std::invalid_argument);
  bytes.clear();
  for (int i = 0; i < 256; ++i) {
    bytes += std::to_string(i + 1000) + std::string(1020, 'x') + "\n";
  }
  write(bytes + bytes);
  EXPECT_EQ(load().redact_patterns->size(), 256U);
  write(bytes + "x");
  EXPECT_THROW(load(), std::invalid_argument);
}

}  // namespace
}  // namespace fluxgate
