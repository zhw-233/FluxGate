#include "fluxgate/header_budget.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <string>
#include <string_view>

#include "byte_slices.hpp"

namespace fluxgate {
namespace {

using Status = RawHeaderBudget::Status;

void expect_header(std::string_view wire, std::size_t limit, Status expected,
                   std::size_t expected_bytes) {
  SCOPED_TRACE(wire);
  test::check_slices(wire, [&](const test::Slices& slices) {
    RawHeaderBudget budget(limit);
    std::size_t total = 0;
    for (const auto chunk : slices) {
      const auto result = budget.consume(chunk);
      ASSERT_EQ(result.consumed_bytes, std::min(chunk.size(), expected_bytes - total));
      total += result.consumed_bytes;
      EXPECT_EQ(result.header_bytes, total);
      EXPECT_EQ(result.status, total == expected_bytes ? expected : Status::NeedMore);
    }
    EXPECT_EQ(total, expected_bytes);
    const auto end = budget.consume("");
    EXPECT_EQ(end.status, expected);
    EXPECT_EQ(end.consumed_bytes, 0U);
    EXPECT_EQ(end.header_bytes, expected_bytes);
  });
}

TEST(RawHeaderBudgetTest, CountsStartLineFieldsAndTerminatorButExcludesBody) {
  constexpr std::size_t limit = 64;
  for (const auto size : {limit - 1, limit, limit + 1}) {
    for (const auto* start : {"POST / HTTP/1.1\r\n", "HTTP/1.1 200 OK\r\n"}) {
      const std::string prefix = std::string(start) + "X-Pad: ";
      const std::string header = prefix + std::string(size - prefix.size() - 4, 'p') + "\r\n\r\n";
      expect_header(header + "body\r\n\r\n", limit,
                    size > limit ? Status::Overflow : Status::Complete, size);
    }
  }
}

TEST(RawHeaderBudgetTest, HandlesZeroFieldsAndOverlappingDelimiterPrefixes) {
  for (const std::string_view header :
       {"GET / HTTP/1.1\r\n\r\n", "a\r\r\n\r\n", "a\r\n\r\r\n\r\n", "a\r\n\rb\r\n\r\n"}) {
    expect_header(std::string(header) + "body", header.size(), Status::Complete, header.size());
  }
}

TEST(RawHeaderBudgetTest, WaitsAtLimitAndOverflowsOnFirstExcessByte) {
  expect_header("abcd", 4, Status::NeedMore, 4);
  expect_header("abcde\r\n\r\n", 4, Status::Overflow, 5);
  expect_header("GET / HTTP/1.1\r\n\r\n", 0, Status::Overflow, 1);
}

TEST(RawHeaderBudgetTest, ResetsAfterOverflowOrCompleteAndLeavesCoalescedBytesUntouched) {
  constexpr std::string_view interim = "HTTP/1.1 103 Early Hints\r\nLink: </x>\r\n\r\n";
  constexpr std::string_view final = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n";
  const std::string wire = std::string(interim) + std::string(final) + "data: x\n\n";
  std::string_view remaining = wire;
  RawHeaderBudget budget(final.size());
  EXPECT_EQ(budget.consume(std::string(final.size() + 1, 'x')).status, Status::Overflow);
  EXPECT_EQ(budget.consume(remaining).consumed_bytes, 0U);
  for (const auto header : {interim, final}) {
    budget.reset();
    const auto result = budget.consume(remaining);
    ASSERT_EQ(result.status, Status::Complete);
    ASSERT_EQ(result.consumed_bytes, header.size());
    EXPECT_EQ(result.header_bytes, header.size());
    remaining.remove_prefix(result.consumed_bytes);
    const auto again = budget.consume(remaining);
    EXPECT_EQ(again.status, Status::Complete);
    EXPECT_EQ(again.consumed_bytes, 0U);
    EXPECT_EQ(again.header_bytes, header.size());
  }
  EXPECT_EQ(remaining, "data: x\n\n");
}

}  // namespace
}  // namespace fluxgate
