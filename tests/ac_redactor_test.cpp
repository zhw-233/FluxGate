#include "fluxgate/ac_redactor.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <nlohmann/json.hpp>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "fluxgate/sse_redactor.hpp"

namespace fluxgate {
namespace {
using Json = nlohmann::json;
using Words = std::vector<std::string>;
constexpr auto fixed = RedactMode::Fixed;
constexpr auto aware = RedactMode::StateAware;

auto compile(const Words& words) {
  return std::make_shared<const AcAutomaton>(words);
}

std::string drain(StreamRedactor& stream, std::string_view input, bool flush = false) {
  std::string result, piece;
  for (;;) {
    const auto status = flush ? stream.flush(piece) : stream.feed(input, piece);
    if (status != StreamRedactor::Status::Output) {
      EXPECT_EQ(status, flush ? StreamRedactor::Status::Done : StreamRedactor::Status::NeedMore);
      EXPECT_TRUE(input.empty());
      return result;
    }
    EXPECT_FALSE(piece.empty());
    EXPECT_NO_THROW((void)Json(piece).dump());
    result += piece;
  }
}

TEST(AcRedactorTest, ResolvesOnlyCommittedStarts) {
  StreamRedactor stream(compile({"ab"}), aware, "***");
  EXPECT_EQ(drain(stream, "a"), "");
  EXPECT_EQ(drain(stream, "x"), "ax");
  StreamRedactor leaf(compile({"abc", "abcd"}), aware, "***");
  EXPECT_EQ(drain(leaf, "abc"), "");
  EXPECT_EQ(drain(leaf, "d"), "***");
  StreamRedactor earlier(compile({"abcd", "bc"}), aware, "***");
  EXPECT_EQ(drain(earlier, "abc"), "");
  EXPECT_EQ(drain(earlier, "e"), "a***e");
  StreamRedactor overlap(compile({"ab", "bc"}), aware, "***");
  EXPECT_EQ(drain(overlap, "ab"), "***");
  EXPECT_EQ(drain(overlap, "c"), "c");
  StreamRedactor delayed(compile({"0123456789abcdef"}), fixed, "***");
  EXPECT_TRUE(drain(delayed, std::string(14, 'z')).empty());
  EXPECT_EQ(drain(delayed, "zz"), "z");
  EXPECT_EQ(drain(delayed, {}, true), std::string(15, 'z'));
}

TEST(AcRedactorTest, LeftmostLongestAcrossByteSplits) {
  struct Example {
    Words words;
    std::string input, expected;
    std::string replacement = "***";
  };
  using namespace std::string_literals;
  for (const auto& [words, input, expected, replacement] : std::vector<Example>{
           {{"ab", "abc", "bd"}, "abd", "***d"},
           {{"ab", "bc"}, "abc", "***c"},
           {{"abcd", "bc"}, "abce", "a***e"},
           {{"abcd", "bc"}, "abcd", "***"},
           {{"abc", "abcd"}, "abcd", "***"},
           {{"abc", "abcd"}, "abcx", "***x"},
           {{"a", "aa"}, "aaa", "******"},
           {{"a", "aa", "aaa", "bbbbbbbb"}, "aaaa", "******"},
           {{"a", "aa", "ba"}, "baa", "aaaa", "aa"},
           {{"a", "aba", "bc"}, "abc", "******"},
           {{"密钥", "钥匙", "😀", "abc"}, "中密钥匙\0😀abc😃"s, "中***匙\0******😃"s},
           {{"敏感", "😀"}, "敏感😀x敏感", "x", ""},
           {{"a", "ab"}, "😀a\0ab"s, "😀秘密\0秘密"s, "秘密"},
           {{"a"}, "😀a😀", "😀😀😀😀", "😀😀"}}) {
    SCOPED_TRACE(input);
    const auto ac = compile(words);
    for (auto mode : {fixed, aware}) {
      for (std::size_t split = 1; split <= 20; ++split) {
        std::mt19937 rng(static_cast<unsigned>(split));
        StreamRedactor stream(ac, mode, replacement);
        std::string result;
        std::string_view rest = input;
        while (!rest.empty()) {
          const auto part = rest.substr(0, split <= 2 ? split : 1 + rng() % 7);
          rest.remove_prefix(part.size());
          result += drain(stream, part);
          EXPECT_LE(stream.pending_bytes(), ac->max_pattern_len() - 1 + 3);
          EXPECT_LE(stream.carry_bytes(), 3U);
        }
        result += drain(stream, {}, true);
        EXPECT_EQ(result, expected);
      }
    }
  }
}

TEST(AcRedactorTest, InvalidAndTruncatedScalarsFailClosed) {
  using Status = StreamRedactor::Status;
  for (auto mode : {fixed, aware}) {
    const auto ac = compile({"x"});
    std::string out;
    for (std::string_view input : {"\x80", "\xff", "\xc0", "\xc2x", "\xed\xa0", "\xe0\x9f",
                                   "\xf0\x8f", "\xf4\x90", "\xf5"}) {
      StreamRedactor invalid(ac, mode, "");
      EXPECT_EQ(invalid.feed(input, out), Status::RedactionError);
      EXPECT_EQ(invalid.flush(out), Status::RedactionError);
    }
    StreamRedactor stream(ac, mode, "");
    EXPECT_EQ(drain(stream, "\xf0"), "");
    EXPECT_EQ(stream.carry_bytes(), 1U);
    EXPECT_EQ(stream.pending_bytes(), 0U);
    EXPECT_EQ(drain(stream, "\x9f\x98\x80"), "😀");
    EXPECT_EQ(drain(stream, "\xf0\x9f\x98"), "");
    EXPECT_EQ(stream.flush(out), Status::RedactionError);
    StreamRedactor broken(ac, mode, "");
    EXPECT_TRUE(drain(broken, "\xe0").empty());
    std::string_view tail = "\x80";
    EXPECT_EQ(broken.feed(tail, out), Status::RedactionError);
    StreamRedactor invalid_tail(ac, mode, "");
    EXPECT_TRUE(drain(invalid_tail, "\xf0\x90\x80").empty());
    std::string_view last = "!";
    EXPECT_EQ(invalid_tail.feed(last, out), Status::RedactionError);
    EXPECT_LE(invalid_tail.carry_bytes(), 3U);
  }
}

TEST(AcRedactorTest, CompactMaximumDictionaryAndFailureSuffixHold) {
  Words words;
  for (int i = 0; i < 256; ++i) {
    words.push_back(std::to_string(1000 + i) + std::string(1020, 'a'));
  }
  const auto ac = compile(words);
  EXPECT_GT(ac->node_count(), 260000U);
  EXPECT_LE(ac->node_count(), 262145U);
  EXPECT_EQ(ac->max_pattern_len(), 1024U);
  EXPECT_LT(ac->memory_bytes(), 16U * 1024 * 1024);
  const auto suffix = compile({"ab", "bc"});
  const auto a = suffix->advance(0, 'a');
  EXPECT_EQ(suffix->hold_depth(a), 1U);
  EXPECT_EQ(suffix->hold_depth(suffix->advance(a, 'b')), 1U);
  for (std::size_t i = 0; i < ac->node_count(); ++i) {
    EXPECT_LT(ac->hold_depth(i), 1024U);
  }
}

Words nested_words() {
  Words words;
  for (std::size_t i = 1; i <= 256; ++i) {
    words.emplace_back(i, 'a');
  }
  return words;
}

TEST(AcRedactorTest, NestedCandidatesAndExpansionRemainIncremental) {
  const auto ac = compile(nested_words());
  for (auto mode : {fixed, aware}) {
    StreamRedactor stream(ac, mode, std::string(256, 'a'));
    const std::string input(8192, 'a');
    std::string_view rest = input;
    std::string piece;
    for (int i = 0; i < 32; ++i) {
      ASSERT_EQ(stream.feed(rest, piece), StreamRedactor::Status::Output);
      EXPECT_EQ(piece, std::string(256, 'a'));
      EXPECT_EQ(rest.size(), input.size() - 256 * static_cast<std::size_t>(i + 1));
      EXPECT_EQ(stream.pending_bytes(), 0U);
    }
    EXPECT_EQ(stream.flush(piece), StreamRedactor::Status::Done);
  }
}

using Status = SseJsonRedactor::Status;
constexpr std::string_view done = "data: [DONE]\n\n";
constexpr std::string_view usage = "data: {\"choices\":[],\"usage\":{}}\n\n";
constexpr std::string_view finish = "data: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\n";

std::string make_data(std::string_view payload) {
  return "data: " + std::string(payload) + "\n\n";
}
std::string content(std::string_view text) {
  return make_data(R"({"choices":[{"delta":{"content":)" + Json(text).dump() + "}}]}");
}
Json payload(std::string_view frame) {
  return Json::parse(frame.substr(frame.find("data: ") + 6));
}
std::string text_of(std::string_view frame) {
  return payload(frame).at("choices").at(0).at("delta").at("content").get<std::string>();
}

std::vector<std::string> frames(SseJsonRedactor& redactor, std::string_view event) {
  redactor.feed_event(event);
  std::vector<std::string> result;
  std::string frame;
  auto status = redactor.next_frame(frame);
  while (status == Status::Frame) {
    result.push_back(frame);
    status = redactor.next_frame(frame);
  }
  EXPECT_EQ(status, Status::NeedMore);
  return result;
}

void expect_error(SseJsonRedactor& redactor, std::string_view event,
                  Status expected = Status::RedactionError) {
  redactor.feed_event(event);
  std::string frame;
  EXPECT_EQ(redactor.next_frame(frame), expected);
  EXPECT_TRUE(frame.empty());
  redactor.finish_stream();
  EXPECT_EQ(redactor.next_frame(frame), expected);
  EXPECT_TRUE(frame.empty());
}

TEST(SseJsonRedactorTest, RejectsInvalidRawFieldsBeforeForwardingOrFlushing) {
  for (auto mode : {fixed, aware}) {
    for (const std::string field : {"id:", "event: ", "retry:", ":", "unknown:"}) {
      for (char byte : {'\xff', '\0'}) {
        const auto line = field + byte + "\n";
        for (const auto& event : {line + "\n", line + std::string(done)}) {
          SCOPED_TRACE(event);
          SseJsonRedactor r(compile({"password"}), mode, "***", 512);
          ASSERT_TRUE(frames(r, content("pass")).empty());
          expect_error(r, event);
        }
      }
    }
  }
}

TEST(SseJsonRedactorTest, RejectsHiddenLinesAfterBlankLine) {
  for (const auto& event : {"\ndata: {bad}\n\n", "data: [DONE]\n\n\ndata: {bad}\n\n"}) {
    SseJsonRedactor r(compile({"password"}), aware, "***", 512);
    ASSERT_TRUE(frames(r, content("pass")).empty());
    expect_error(r, event);
  }
}

TEST(SseJsonRedactorTest, StripsOneStreamStartBomBeforeFramingByteByByte) {
  const std::string bom = "\xef\xbb\xbf";
  const auto check = [](std::string_view body, Status expected, std::string_view output = {}) {
    SCOPED_TRACE(body);
    Utf8BomFilter filter;
    SseFramer framer(512);
    SseJsonRedactor r(compile({"password"}), aware, "***", 512);
    std::string frame, received;
    for (const char byte : body) {
      std::string_view input(&byte, 1);
      const auto prefix = filter.consume(input, false);
      for (const auto part : {prefix, input}) {
        if (part.empty()) {
          continue;
        }
        const auto result = framer.feed(part);
        ASSERT_EQ(result.consumed_bytes, part.size());
        if (result.status == SseFramer::Status::Event) {
          r.feed_event(result.event);
          while (r.next_frame(frame) == Status::Frame) {
            received += frame;
          }
        } else {
          ASSERT_EQ(result.status, SseFramer::Status::NeedMore);
        }
      }
    }
    std::string_view empty;
    const auto tail = filter.consume(empty, true);
    if (!tail.empty()) {
      ASSERT_EQ(framer.feed(tail).status, SseFramer::Status::NeedMore);
    }
    r.finish_stream(framer.finish().status);
    EXPECT_EQ(r.next_frame(frame), expected);
    EXPECT_TRUE(frame.empty());
    EXPECT_EQ(received, output);
  };
  check(bom + ":hello\n\n", Status::Done, ":hello\n\n");
  check(bom + "\n" + content("password"), Status::Done, content("***"));
  check(bom + "\ndata: {bad}\n\n", Status::RedactionError);
  check("\n" + bom + content("password"), Status::Done);
  check("\r\n" + bom + content("password"), Status::Done);
  check(bom, Status::Done);
  check("\xef", Status::RedactionError);
  check("\xef\xbb", Status::RedactionError);
  check(bom + bom + content("password"), Status::Done);
  // A downstream decoder could strip the first outbound BOM and turn an
  // ignored field into an unredacted data event. Preserve only the metadata.
  const std::string mixed = bom + "data: {bad}\nid: x\nevent: ping\nretry: 5\n\n";
  for (const auto& prefix : {std::string("\n"), bom}) {
    check(prefix + mixed, Status::Done, "id: x\nevent: ping\nretry: 5\n\n");
  }
}

TEST(Utf8BomFilterTest, ReplaysMismatchedPrefixesOnceAndRetainsTheRestOfTheSlice) {
  for (const std::string body : {"abc", "\xef\x80\x80: x\n\n", "\xef\xbb\xbe: x\n\n"}) {
    for (std::size_t split = 0; split <= body.size(); ++split) {
      Utf8BomFilter filter;
      const std::string_view bytes(body);
      auto first = bytes.substr(0, split);
      auto last = bytes.substr(split);
      std::string result(filter.consume(first, false));
      result += first;
      result += filter.consume(last, true);
      result += last;
      EXPECT_EQ(result, body);
    }
  }
}

TEST(SseJsonRedactorTest, FieldsMultilineAndHeldMetadata) {
  SseJsonRedactor r(compile({"password"}), aware, "***", 512);
  EXPECT_EQ(frames(r, ":hello\n\n"), std::vector<std::string>{":hello\n\n"});
  const std::string meta = "event: change\nid: 9\nretry: 1\n";
  const auto held = frames(r, meta + content("pass"));
  ASSERT_EQ(held.size(), 1U);
  EXPECT_TRUE(held.front().starts_with(meta));
  EXPECT_TRUE(text_of(held.front()).empty());
  for (const std::string block : {": hi\n:there\n\n", "event: keep\nid\nretry:2\n\n"}) {
    EXPECT_EQ(frames(r, block), std::vector<std::string>{block});
  }
  EXPECT_TRUE(frames(r, "unknown: ignored\n\n").empty());
  const auto released = frames(r,
                               ": mixed\ndata\nignored\ndata:{\"choices\":\ndata: "
                               "[{\"delta\":{\"content\":\"\\u0077ord\"}}]}\n\n");
  ASSERT_EQ(released.size(), 1U);
  EXPECT_EQ(text_of(released.front()), "***");
  EXPECT_TRUE(released.front().starts_with("data: "));
  EXPECT_EQ(frames(r, meta + std::string(done)),
            std::vector<std::string>{meta + std::string(done)});
  EXPECT_EQ(frames(r, ":hi\n\n"), std::vector<std::string>{":hi\n\n"});
  EXPECT_TRUE(frames(r,
                     "\xef\xbb\xbf"
                     "data: [DONE]\n\n")
                  .empty());
}

TEST(SseJsonRedactorTest, RejectsMalformedJsonAndInvalidEnvelopesBeforeFlush) {
  using namespace std::string_literals;
  for (const auto& bad :
       std::vector<std::string>{"{}",
                                "{}\0junk"s,
                                R"({"usage":{}})"s + "\0junk"s,
                                "[]",
                                "null",
                                "false",
                                "1e999",
                                "{",
                                " [DONE]",
                                "[DONE] ",
                                R"({"choices":[{}],"choic\u0065s":[{}]})",
                                R"({"usage":{"x":1,"x":2}})",
                                R"({"choices":[{"delta":{"content":"x","content":"y"}}]})",
                                R"({"choices":[{"delta":{"content":"\ud800"}}]})",
                                R"({"usage":{"x":"\udc00"}})",
                                "{\"usage\":{\"x\":\"\xff\"}}",
                                R"({"error":{}})",
                                R"({"error":null,"choices":[{}]})",
                                R"({"choices":[]})",
                                R"({"choices":[],"usage":null})",
                                R"({"choices":[],"usage":1})",
                                R"({"choices":{},"usage":{}})",
                                R"({"choices":[{},{}]})",
                                R"({"choices":[null]})",
                                R"({"choices":[{"index":-1}]})",
                                R"({"choices":[{"index":0.0}]})",
                                R"({"choices":[{"index":true}]})",
                                R"({"choices":[{"index":1}]})",
                                R"({"choices":[{"delta":[]}]})",
                                R"({"choices":[{"delta":{"role":1}}]})",
                                R"({"choices":[{"delta":{"content":false}}]})"}) {
    SCOPED_TRACE(bad);
    SseJsonRedactor r(compile({"password"}), aware, "***", 512);
    EXPECT_TRUE(frames(r, content("pass")).empty());
    expect_error(r, make_data(bad));
  }
  for (const std::string field :
       {"tool_calls", "function_call", "refusal", "reasoning_content", "audio", "unknown"}) {
    SseJsonRedactor r(compile({"password"}), aware, "***", 512);
    expect_error(r, make_data("{\"choices\":[{\"delta\":{\"" + field + "\":[]}}]}"));
  }
  for (const std::string_view bad :
       {"data\n\n", "data\ndata: [DONE]\n\n", "data: [DONE]\ndata\n\n"}) {
    SseJsonRedactor r(compile({"password"}), aware, "***", 512);
    expect_error(r, bad);
  }
}

TEST(SseJsonRedactorTest, DecodedNulSurrogatePairAndNullFields) {
  SseJsonRedactor r(compile({"q"}), aware, "***", 512);
  const auto result = frames(
      r,
      make_data(
          R"({"choices":[{"delta":{"content":"\uD83D\uDE00\u0000q","role":null,"audio":null}}]})"));
  ASSERT_EQ(result.size(), 1U);
  EXPECT_EQ(text_of(result.front()), std::string("😀\0***", 8));
  EXPECT_NE(result.front().find("\\u0000"), std::string::npos);
  EXPECT_TRUE(frames(r, make_data(R"({"choices":[{"delta":null}]})")).empty());
}

TEST(SseJsonRedactorTest, RejectsForbiddenTransitionsAndDuplicateTerminals) {
  for (auto terminal : {finish, usage, done}) {
    for (const auto& after :
         {content("x"), std::string(finish), std::string(usage), std::string(done)}) {
      if ((terminal == finish && after == usage) || (terminal != done && after == done)) {
        continue;
      }
      SseJsonRedactor r(compile({"password"}), aware, "***", 512);
      ASSERT_EQ(frames(r, terminal).size(), 1U);
      EXPECT_EQ(frames(r, "id: x\n\n").size(), 1U);
      expect_error(r, after);
    }
  }
  SseJsonRedactor r(compile({"password"}), aware, "***", 512);
  EXPECT_EQ(frames(r, finish).size(), 1U);
  EXPECT_EQ(frames(r, usage).size(), 1U);
  EXPECT_EQ(frames(r, done).size(), 1U);
  expect_error(r, make_data("bad"));
}

TEST(SseJsonRedactorTest, FlushesSyntheticDeltaBeforeEachTerminalAndAtCleanEof) {
  for (auto terminal : {finish, usage, done, std::string_view{}}) {
    SseJsonRedactor r(compile({"password"}), aware, "***", 512);
    EXPECT_TRUE(
        frames(
            r,
            make_data(
                R"({"id":"a","created":3,"object":"chunk","extra":true,"choices":[{"index":3,"delta":{"content":"pass"}}]})"))
            .empty());
    if (terminal == finish) {
      r.feed_event(make_data(R"({"choices":[{"index":3,"finish_reason":"stop"}]})"));
    } else if (terminal.empty()) {
      r.finish_stream();
    } else {
      r.feed_event("id: 1\n" + std::string(terminal));
    }
    std::string frame;
    ASSERT_EQ(r.next_frame(frame), Status::Frame);
    EXPECT_TRUE(frame.starts_with("data: "));
    EXPECT_EQ(
        payload(frame),
        Json::parse(
            R"({"id":"a","created":3,"object":"chunk","choices":[{"index":3,"delta":{"content":"pass"},"finish_reason":null}]})"));
    if (!terminal.empty()) {
      ASSERT_EQ(r.next_frame(frame), Status::Frame);
      if (terminal == finish) {
        EXPECT_EQ(payload(frame)["choices"][0]["finish_reason"], "stop");
      } else {
        EXPECT_TRUE(frame.starts_with("id: 1\n"));
      }
      EXPECT_EQ(r.next_frame(frame), Status::NeedMore);
      r.finish_stream();
    }
    EXPECT_EQ(r.next_frame(frame), Status::Done);
  }
}

TEST(SseJsonRedactorTest, CombinedFinishFlushesRedactedContentThenOneTerminal) {
  for (auto mode : {fixed, aware}) {
    SseJsonRedactor r(compile({"password"}), mode, "***", 512);
    EXPECT_TRUE(frames(r, content("pass")).empty());
    const auto result = frames(
        r,
        "id: combo\n" +
            make_data(
                R"({"choices":[{"delta":{"role":"assistant","content":"word!pas"},"finish_reason":"stop"}],"usage":{"total":1}})"));
    ASSERT_EQ(result.size(), 2U);
    EXPECT_TRUE(result[0].starts_with("id: combo\n"));
    EXPECT_EQ(text_of(result[0]), "***!pas");
    const auto first = payload(result[0]);
    EXPECT_EQ(first["choices"][0]["delta"]["role"], "assistant");
    EXPECT_TRUE(first["choices"][0]["finish_reason"].is_null());
    EXPECT_FALSE(first.contains("usage"));
    EXPECT_TRUE(result[1].starts_with("data: "));
    const auto last = payload(result[1]);
    EXPECT_EQ(last["choices"][0]["delta"], Json::object());
    EXPECT_EQ(last["choices"][0]["finish_reason"], "stop");
    EXPECT_EQ(last["usage"]["total"], 1);
    expect_error(r, usage);
  }
}

TEST(SseJsonRedactorTest, ExactSerializedSizeIncludesJsonEscapesAndDone) {
  for (const auto& replacement :
       std::vector<std::string>{"x", "😀", "\x01", "\n", "\t", "\"", "\\"}) {
    const auto limit = content(replacement).size();
    SseJsonRedactor exact(compile({"a"}), aware, replacement, limit);
    EXPECT_EQ(frames(exact, content("a")), std::vector<std::string>{content(replacement)});
    SseJsonRedactor over(compile({"a"}), aware, replacement, limit - 1);
    expect_error(over, content("a"), Status::EventOverflow);
  }
  EXPECT_EQ(done.size(), 14U);
  for (const auto mandatory :
       {done, usage, std::string_view(": hello\n\n"), std::string_view("id: 1\n\n")}) {
    SseJsonRedactor exact(compile({"a"}), aware, "x", mandatory.size());
    EXPECT_EQ(frames(exact, mandatory).size(), 1U);
    SseJsonRedactor over(compile({"a"}), aware, "x", mandatory.size() - 1);
    expect_error(over, mandatory, Status::EventOverflow);
  }
  SseJsonRedactor terminal(compile({"a"}), aware, "x", finish.size());
  expect_error(terminal, finish, Status::EventOverflow);
  SseJsonRedactor meta(compile({"a"}), aware, "x", done.size());
  expect_error(meta, "id: 5\n" + std::string(done), Status::EventOverflow);
}

TEST(SseJsonRedactorTest, PullsOneUtf8SafeFrameAtATimeWithFirstFrameMetadataAndRole) {
  const std::string meta = "event:x\nid: 3\nretry:7\n";
  std::string replacement;
  for (int i = 0; i < 32; ++i) {
    replacement += "😀\x01中";
  }
  SseJsonRedactor r(compile(nested_words()), aware, replacement, 512);
  std::string input;
  for (int i = 0; i < 160; ++i) {
    input += "a!";
  }
  r.feed_event(meta + make_data("{\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"" +
                                input + "\"}}]}"));
  std::string frame;
  std::size_t bytes = 0, count = 0;
  const auto unit = replacement + "!";
  for (auto status = r.next_frame(frame);; status = r.next_frame(frame)) {
    if (status == Status::NeedMore) {
      break;
    }
    ASSERT_EQ(status, Status::Frame);
    ASSERT_LE(frame.size(), 512U);
    EXPECT_EQ(frame.starts_with(meta), count == 0);
    const auto obj = payload(frame);
    EXPECT_EQ(obj["choices"][0]["delta"].contains("role"), count == 0);
    const auto text = text_of(frame);
    ASSERT_FALSE(text.empty());
    for (char c : text) {
      ASSERT_EQ(c, unit[bytes++ % unit.size()]);
    }
    ++count;
  }
  EXPECT_GT(count, 100U);
  EXPECT_EQ(bytes, 160 * unit.size());
}

TEST(SseJsonRedactorTest, OversizedMandatoryTerminalCannotReleaseHeldText) {
  const auto terminal =
      make_data(R"({"choices":[{"finish_reason":"stop"}],"id":")" + std::string(60, 'q') + R"("})");
  SseJsonRedactor r(compile({"password"}), aware, "***", terminal.size());
  EXPECT_TRUE(frames(r, content("pass")).empty());
  expect_error(r, terminal, Status::EventOverflow);
}

TEST(SseJsonRedactorTest, UnsplittableScalarRejectsEntireFlushBeforeFirstFrame) {
  for (auto mode : {fixed, aware}) {
    SCOPED_TRACE(static_cast<int>(mode));
    for (auto terminal : {done, usage, finish, std::string_view{}}) {
      SCOPED_TRACE(terminal);
      SseJsonRedactor r(compile({"pas😀word"}), mode, "***", 80);
      ASSERT_TRUE(frames(r, content("pas😀")).empty());
      if (terminal.empty()) {
        r.finish_stream();
        std::string frame;
        EXPECT_EQ(r.next_frame(frame), Status::EventOverflow);
        EXPECT_TRUE(frame.empty());
      } else {
        expect_error(r, terminal, Status::EventOverflow);
      }
    }
    SseJsonRedactor multiple(compile({"pass😀word"}), mode, "***", 79);
    ASSERT_TRUE(frames(multiple, content("pass😀")).empty());
    expect_error(multiple, done, Status::EventOverflow);

    // Feed can produce a full frame before flush reaches the held emoji.
    SseJsonRedactor combined(compile({"😀z"}), mode, "***", 80);
    expect_error(combined,
                 make_data(R"({"choices":[{"delta":{"content":"pas😀"},"finish_reason":"stop"}]})"),
                 Status::EventOverflow);
  }
}

TEST(SseJsonRedactorTest, UnsplittableHeldScalarRejectsEntireNonterminalFeed) {
  for (auto mode : {fixed, aware}) {
    SCOPED_TRACE(static_cast<int>(mode));
    SseJsonRedactor r(compile({"pas😀word"}), mode, "***", 80);
    ASSERT_TRUE(frames(r, content("pas😀")).empty());
    // Both envelopes serialize to 77 bytes without content. Fixed needs ten
    // new bytes to release the entire prefix, so use compact 1e12 on input.
    const auto next =
        mode == aware
            ? make_data(R"({"choices":[{"delta":{"content":"x"},"finish_reason":null,"index":0}]})")
            : make_data(R"({"choices":[{"delta":{"content":"xxxxxxxxxx"}}],"n":1e12,"s":"...."})");
    ASSERT_LE(next.size(), 80U);
    auto envelope = payload(next);
    envelope["choices"][0]["delta"]["content"] = "";
    ASSERT_EQ(make_data(envelope.dump()).size(), 77U);
    expect_error(r, next, Status::EventOverflow);
  }
}

TEST(SseJsonRedactorTest, TightFeedDoesNotPreflightTextThatRemainsHeld) {
  SseJsonRedactor r(compile({"pas😀word"}), fixed, "***", 80);
  ASSERT_TRUE(frames(r, content("pas😀")).empty());
  // Eight bytes still fit in fixed mode's ten-byte holdback. A later compact
  // event can release them even though this envelope cannot carry the emoji.
  ASSERT_TRUE(
      frames(r,
             make_data(R"({"choices":[{"delta":{"content":"x"},"finish_reason":null,"index":0}]})"))
          .empty());
  EXPECT_EQ(frames(r, content("0123456789")), std::vector<std::string>{content("pas😀x")});
}

TEST(SseJsonRedactorTest, FirstFrameExtrasCanPrecedeAnUnsplittableScalar) {
  struct Example {
    std::string input, first;
    std::size_t limit;
  };
  for (const auto& [input, first, limit] : std::vector<Example>{
           {make_data(R"({"choices":[{"delta":{"role":"assistant","content":"a"}}]})"),
            make_data(R"({"choices":[{"delta":{"content":"","role":"assistant"}}]})"), 66},
           {"id: a\n" + content("a"), "id: a\n" + content(""), 53},
           {make_data(R"({"choices":[{"delta":{"content":"a"}}],"usage":{}})"),
            make_data(R"({"choices":[{"delta":{"content":""}}],"usage":{}})"), 58},
           {"id:\n" + content("a"), "id:\n" + content(""), 51}}) {
    SCOPED_TRACE(input);
    ASSERT_EQ(input.size(), limit);
    for (auto mode : {fixed, aware}) {
      SseJsonRedactor r(compile({"a"}), mode, "😀", limit);
      const auto result = frames(r, input);
      ASSERT_EQ(result.size(), 2U);
      EXPECT_EQ(result[0], first);
      EXPECT_EQ(result[0].size(), limit - 1);
      EXPECT_EQ(result[1], content("😀"));
      EXPECT_EQ(result[1].size(), 50U);
    }
  }
}

TEST(SseJsonRedactorTest, UnsplittableEscapeRejectsEvenTheMetadataFrame) {
  for (auto mode : {fixed, aware}) {
    for (const auto* replacement : {"\x01", "😀\x01", "x😀\x01"}) {
      SseJsonRedactor r(compile({"a"}), mode, replacement, 51);
      expect_error(r, "id:\n" + content("a"), Status::EventOverflow);
    }
  }
}

TEST(SseJsonRedactorTest, TightFlushExpandsNestedMatchesOneFrameAtATime) {
  auto words = nested_words();
  std::string held, replacement;
  for (int i = 0; i < 16; ++i) {
    held += "a!";
  }
  words.push_back(held + "?");  // Keep all starts unresolved in both modes.
  for (int i = 0; i < 64; ++i) {
    replacement += "😀";
  }
  const auto ac = compile(words);
  for (auto mode : {fixed, aware}) {
    SseJsonRedactor r(ac, mode, replacement, 81);
    ASSERT_TRUE(frames(r, content(held)).empty());
    r.finish_stream();
    std::string frame;
    for (int i = 0; i < 16; ++i) {
      for (int j = 0; j < 65; ++j) {
        ASSERT_EQ(r.next_frame(frame), Status::Frame);
        ASSERT_LE(frame.size(), 81U);
        ASSERT_EQ(text_of(frame), j == 64 ? "!" : "😀");
      }
    }
    EXPECT_EQ(r.next_frame(frame), Status::Done);
  }
}

TEST(SseJsonRedactorTest, RejectsNonStringFinishReasonBeforeFlushingHeldText) {
  const auto ac = compile({"password"});
  for (auto mode : {fixed, aware}) {
    for (const auto* bad_finish : {"false", "0", "{}", "[]"}) {
      SCOPED_TRACE(bad_finish);
      SseJsonRedactor r(ac, mode, "***", 512);
      ASSERT_TRUE(frames(r, content("pass")).empty());
      expect_error(r,
                   make_data(std::string(R"({"choices":[{"delta":{},"finish_reason":)") +
                             bad_finish + R"(}]})"),
                   Status::RedactionError);
      r.finish_stream();
      std::string frame;
      EXPECT_EQ(r.next_frame(frame), Status::RedactionError);
      EXPECT_TRUE(frame.empty());
    }
  }
}

TEST(SseJsonRedactorTest, RoleOnlyFitsWithoutSyntheticContentAndIndexUsesFullIntegerRange) {
  const auto role = make_data(R"({"choices":[{"delta":{"role":"assistant"}}]})");
  SseJsonRedactor r(compile({"password"}), aware, "***", role.size());
  EXPECT_EQ(frames(r, role), std::vector<std::string>{role});
  SseJsonRedactor indexed(compile({"password"}), aware, "***", 512);
  EXPECT_TRUE(
      frames(
          indexed,
          make_data(R"({"choices":[{"index":18446744073709551615,"delta":{"content":"pass"}}]})"))
          .empty());
  const auto result = frames(indexed, done);
  ASSERT_EQ(result.size(), 2U);
  EXPECT_EQ(payload(result.front())["choices"][0]["index"].get<std::uint64_t>(), UINT64_MAX);
}

TEST(SseJsonRedactorTest, BoundsNestingBeforeRecursiveJsonSerialization) {
  const auto nested = [](std::size_t depth) {
    return make_data(R"({"usage":{"x":)" + std::string(depth, '[') + "1" + std::string(depth, ']') +
                     "}}");
  };
  SseJsonRedactor exact(compile({"password"}), aware, "***", 1024);
  EXPECT_EQ(frames(exact, nested(254)).size(), 1U);
  SseJsonRedactor deep(compile({"password"}), aware, "***", 1024);
  EXPECT_TRUE(frames(deep, content("pass")).empty());
  expect_error(deep, nested(255));
}

TEST(SseJsonRedactorTest, IncompleteFramingNeverFlushes) {
  SseJsonRedactor r(compile({"password"}), aware, "***", 512);
  SseFramer framer(512);
  const auto first = framer.feed(content("pass"));
  ASSERT_EQ(first.status, SseFramer::Status::Event);
  EXPECT_TRUE(frames(r, first.event).empty());
  EXPECT_EQ(framer.feed("data: [DONE]\n").status, SseFramer::Status::NeedMore);
  const auto end = framer.finish();
  ASSERT_EQ(end.status, SseFramer::Status::Incomplete);
  r.finish_stream(end.status);
  std::string frame;
  EXPECT_EQ(r.next_frame(frame), Status::RedactionError);
  EXPECT_TRUE(frame.empty());
}

}  // namespace
}  // namespace fluxgate
