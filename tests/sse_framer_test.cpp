#include "fluxgate/sse_framer.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

#include "byte_slices.hpp"

namespace fluxgate {
namespace {

using Status = SseFramer::Status;

void expect_framing(std::string_view wire, std::size_t limit,
                    const std::vector<std::string>& expected,
                    Status final_status = Status::Complete) {
  SCOPED_TRACE(wire);
  SCOPED_TRACE(limit);
  test::check_slices(wire, [&](const test::Slices& slices) {
    SseFramer framer(limit);
    std::vector<std::string> events;
    for (auto chunk : slices) {
      while (!chunk.empty()) {
        const auto result = framer.feed(chunk);
        ASSERT_LE(result.consumed_bytes, chunk.size());
        chunk.remove_prefix(result.consumed_bytes);
        if (result.status == Status::Event) {
          ASSERT_LT(events.size(), expected.size());
          events.emplace_back(result.event);
          continue;
        }
        EXPECT_TRUE(result.event.empty());
        if (result.status == Status::Overflow) {
          EXPECT_EQ(final_status, Status::Overflow);
          EXPECT_EQ(events, expected);
          EXPECT_EQ(framer.finish().status, Status::Overflow);
          return;
        }
        ASSERT_EQ(result.status, Status::NeedMore);
        ASSERT_TRUE(chunk.empty());
      }
    }
    ASSERT_NE(final_status, Status::Overflow) << "Expected overflow during feed()";
    auto end = framer.finish();
    if (end.status == Status::Event) {
      events.emplace_back(end.event);
      end = framer.finish();
    }
    EXPECT_TRUE(end.event.empty());
    EXPECT_EQ(end.status, final_status);
    EXPECT_EQ(events, expected);
  });
}

TEST(SseFramerTest, DispatchesAtSecondCrBeforeAnyFurtherInput) {
  test::check_slices("data: x\r\r", [](const test::Slices& slices) {
    SseFramer framer(64);
    for (std::size_t i = 0; i < slices.size(); ++i) {
      const auto result = framer.feed(slices[i]);
      EXPECT_EQ(result.consumed_bytes, slices[i].size());
      if (i + 1 == slices.size()) {
        ASSERT_EQ(result.status, Status::Event);
        EXPECT_EQ(result.event, "data: x\n\n");
      } else {
        ASSERT_EQ(result.status, Status::NeedMore);
      }
    }
    EXPECT_EQ(framer.feed("").status, Status::NeedMore);
    EXPECT_EQ(framer.feed("\n").status, Status::NeedMore);
    EXPECT_EQ(framer.finish().status, Status::Complete);
  });
}

TEST(SseFramerTest, PreservesFieldsCommentsAndMixedEndings) {
  expect_framing(
      ": keep-alive\r\n\r\n"
      ": note\revent: message\nid:  42\r\ndata: a \r\ndata: b\n\r"
      "data: x\r\r\ndata: y\r\rdata: [DONE]\n\n",
      64,
      {": keep-alive\n\n", ": note\nevent: message\nid:  42\ndata: a \ndata: b\n\n", "data: x\n\n",
       "data: y\n\n", "data: [DONE]\n\n"});
}

TEST(SseFramerTest, PreservesUtf8AtEveryByteBoundary) {
  expect_framing("data: café你好世界🚀🎉\r\n\r\n", 64, {"data: café你好世界🚀🎉\n\n"});
}

TEST(SseFramerTest, IgnoresBlankLinesWithoutCarryingBytesIntoNextEvent) {
  expect_framing("\r\n\r\r\n\n:\n\n\n\r\n\n:\n\n\r", 3, {":\n\n", ":\n\n"});
  SseFramer framer(0);
  EXPECT_EQ(framer.feed(std::string(65536, '\n')).status, Status::NeedMore);
  EXPECT_EQ(framer.feed("\r\r\n").status, Status::NeedMore);
  EXPECT_EQ(framer.feed("x").status, Status::Overflow);
}

TEST(SseFramerTest, DiscardsOnlyUnterminatedTailAtEof) {
  expect_framing("", 0, {});
  for (const auto* tail : {"data: {", "data: x\n", "data: x\r", "data: x\r\nid: 4\r\n"}) {
    expect_framing(std::string(": ok\n\n") + tail, 64, {": ok\n\n"}, Status::Incomplete);
  }
}

TEST(SseFramerTest, CountsRawLfAndCrlfAtLimitMinusOneLimitAndLimitPlusOne) {
  constexpr std::size_t limit = 12;
  expect_framing("data: abc\n\n", limit, {"data: abc\n\n"});
  expect_framing("data: abcd\n\n", limit, {"data: abcd\n\n"});
  expect_framing("data: abcde\n\n", limit, {}, Status::Overflow);

  expect_framing("data: a\r\n\r\n", limit, {"data: a\n\n"});
  expect_framing("data: ab\r\n\r\n", limit, {"data: ab\n\n"});
  // Normalized size is only 11, but the final LF is wire byte 13.
  expect_framing("data: abc\r\n\r\n", limit, {}, Status::Overflow);
  expect_framing("data: abc\r\n\n", limit, {"data: abc\n\n"});
  expect_framing("data: abcd\r\n\n", limit, {}, Status::Overflow);
}

TEST(SseFramerTest, ResolvesBlankCrAtExactLimitWithoutLeakingOverBudgetEvent) {
  expect_framing("data: x\r\r", 9, {"data: x\n\n"});
  expect_framing("data: x\r\r:\n\n", 9, {"data: x\n\n", ":\n\n"});
  expect_framing("data: x\r\r\n", 9, {}, Status::Overflow);
  expect_framing("data: x\r\r\n", 10, {"data: x\n\n"});
}

TEST(SseFramerTest, EmitsValidPrefixAndStopsAtFirstExcessByte) {
  expect_framing(": ok\r\n\r\ndata: abc\r\n\r\n:\n\n", 12, {": ok\n\n"}, Status::Overflow);
  SseFramer framer(4);
  EXPECT_EQ(framer.feed("abcd").status, Status::NeedMore);
  const auto overflow = framer.feed("e\n\n");
  EXPECT_EQ(overflow.status, Status::Overflow);
  EXPECT_EQ(overflow.consumed_bytes, 1U);
  EXPECT_TRUE(overflow.event.empty());
  for (const auto* extra : {"", ":\n\n", "more"}) {
    const auto result = framer.feed(extra);
    EXPECT_EQ(result.status, Status::Overflow);
    EXPECT_EQ(result.consumed_bytes, 0U);
    EXPECT_TRUE(result.event.empty());
  }
  EXPECT_EQ(framer.finish().status, Status::Overflow);
}

}  // namespace
}  // namespace fluxgate
