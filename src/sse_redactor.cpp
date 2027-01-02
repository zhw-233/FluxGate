#include "fluxgate/sse_redactor.hpp"

#include <set>
#include <utility>
#include <vector>

#include "redaction_utf8.hpp"

namespace fluxgate {
namespace {

using Json = nlohmann::json;
constexpr std::string_view done = "[DONE]";
constexpr std::size_t framing_bytes = std::string_view("data: \n\n").size();
constexpr std::size_t max_escaped_scalar = 6;  // JSON control escape \u00XX.

// A DOM alone loses duplicate keys. Check decoded names in each object before
// building the DOM, including keys nested inside arrays or unknown fields.
struct UniqueKeys : nlohmann::json_sax<Json> {
  // The SAX parser is iterative, but DOM copies and dump() recurse. Even
  // a 64 KiB event could otherwise drive tens of thousands of stack frames.
  static constexpr std::size_t max_depth = 256;
  std::size_t depth = 0;
  std::vector<std::set<std::string>> keys;
  bool start_object(std::size_t) override {
    keys.emplace_back();
    return ++depth <= max_depth;
  }
  bool key(std::string& name) override {
    return keys.back().insert(name).second;
  }
  bool end_object() override {
    --depth;
    keys.pop_back();
    return true;
  }
  bool start_array(std::size_t) override {
    return ++depth <= max_depth;
  }
  bool end_array() override {
    --depth;
    return true;
  }
  bool null() override {
    return true;
  }
  bool boolean(bool) override {
    return true;
  }
  bool number_integer(number_integer_t) override {
    return true;
  }
  bool number_unsigned(number_unsigned_t) override {
    return true;
  }
  bool number_float(number_float_t, const std::string&) override {
    return true;
  }
  bool string(std::string&) override {
    return true;
  }
  bool binary(binary_t&) override {
    return true;
  }
  bool parse_error(std::size_t, const std::string&, const Json::exception&) override {
    return false;
  }
};

bool present(const Json& object, const char* field) {
  return object.contains(field) && !object.at(field).is_null();
}

bool valid_delta(const Json& delta) {
  if (!delta.is_object()) {
    return false;
  }
  for (const auto& [name, value] : delta.items()) {
    if (value.is_null()) {
      continue;
    }
    if ((name != "role" && name != "content") || !value.is_string()) {
      return false;
    }
  }
  return true;
}

// Matches dump(ensure_ascii=false) for one already validated UTF-8 scalar.
std::size_t escaped_size(std::string_view scalar) {
  switch (scalar.front()) {
    case '"':
    case '\\':
    case '\b':
    case '\f':
    case '\n':
    case '\r':
    case '\t':
      return 2;
    default:
      return static_cast<unsigned char>(scalar.front()) < 0x20 ? 6 : scalar.size();
  }
}

}  // namespace

std::string_view Utf8BomFilter::consume(std::string_view& input, bool eof) noexcept {
  if (done_) {
    return {};
  }
  // The matched bytes are known, so only their count needs to survive a read.
  while (!input.empty() && input.front() == redaction::bom[matched_]) {
    input.remove_prefix(1);
    if (++matched_ == redaction::bom.size()) {
      done_ = true;
      return {};
    }
  }
  if (!input.empty() || eof) {
    done_ = true;
    return redaction::bom.substr(0, matched_);
  }
  return {};
}

SseJsonRedactor::SseJsonRedactor(std::shared_ptr<const AcAutomaton> ac, RedactMode mode,
                                 std::string_view replacement, std::size_t max_sse_event_bytes)
    : stream_(std::move(ac), mode, replacement), limit_(max_sse_event_bytes) {}

void SseJsonRedactor::feed_event(std::string_view event) {
  if (status_ != Status::NeedMore) {
    return;
  }
  if (phase_ != Phase::Idle || eof_) {
    status_ = Status::RedactionError;
    return;
  }
  event_ = {};
  try {
    if (!prepare(event)) {
      status_ = Status::RedactionError;
    }
  } catch (const Json::exception&) {
    status_ = Status::RedactionError;
  }
}

bool SseJsonRedactor::prepare(std::string_view raw) {
  if (!redaction::valid_utf8_without_nul(raw)) {
    return false;
  }
  std::string payload;
  bool has_data = false;
  bool comment = false;
  bool field = false;
  auto rest = raw;
  while (!rest.empty()) {
    const auto end = rest.find('\n');
    if (end == rest.npos) {
      return false;
    }
    const auto line = rest.substr(0, end);
    rest.remove_prefix(end + 1);
    if (line.empty()) {
      if (rest.find_first_not_of('\n') != rest.npos) {
        return false;
      }
      break;
    }
    if (line.starts_with(':')) {
      comment = true;
      continue;
    }
    field = true;
    const auto colon = line.find(':');
    const auto name = line.substr(0, colon);
    if (name == "data") {
      auto value = colon == line.npos ? std::string_view{} : line.substr(colon + 1);
      if (value.starts_with(' ')) {
        value.remove_prefix(1);
      }
      if (has_data) {
        payload += '\n';
      }
      payload += value;
      has_data = true;
    } else if (name == "id" || name == "event" || name == "retry") {
      event_.metadata += line;
      event_.metadata += '\n';
    }
  }
  if (!has_data) {
    if ((comment && !field) || !event_.metadata.empty()) {
      if (raw.starts_with(redaction::bom)) {
        // An ignored BOM-prefixed field could become "data" if the client
        // strips a BOM at byte zero of its own stream. Emit only known fields.
        event_.input = std::move(event_.metadata);
        event_.input += '\n';
      } else {
        event_.input = raw;
      }
      phase_ = Phase::Verbatim;
    }
    return true;
  }
  if (state_ == State::DoneSeen) {
    return false;
  }
  if (payload == done) {
    prepare_terminal(State::DoneSeen);
    return true;
  }
  if (state_ == State::UsageSeen) {
    return false;
  }
  UniqueKeys checker;
  if (!Json::sax_parse(payload, &checker)) {
    return false;
  }
  auto chunk = Json::parse(payload);
  if (!chunk.is_object() || chunk.contains("error") ||
      (present(chunk, "usage") && !chunk["usage"].is_object())) {
    return false;
  }
  if (chunk.contains("choices") && !chunk["choices"].is_array()) {
    return false;
  }
  if (!chunk.contains("choices") || chunk["choices"].empty()) {
    if (!present(chunk, "usage")) {
      return false;
    }
    event_.standalone = std::move(chunk);
    prepare_terminal(State::UsageSeen);
    return true;
  }
  if (state_ != State::StreamingContent || chunk["choices"].size() != 1) {
    return false;
  }
  return prepare_choice(std::move(chunk));
}

bool SseJsonRedactor::prepare_choice(Json chunk) {
  auto& choice = chunk["choices"][0];
  if (!choice.is_object()) {
    return false;
  }
  const bool finish = present(choice, "finish_reason");
  if (finish && !choice["finish_reason"].is_string()) {
    return false;
  }
  if (choice.contains("index")) {
    const auto& number = choice["index"];
    if (!number.is_number_integer() ||
        (!number.is_number_unsigned() && number.get<std::int64_t>() < 0)) {
      return false;
    }
  }
  const auto index = choice.value("index", std::uint64_t{0});
  if (index_ && *index_ != index) {
    return false;
  }
  index_ = index;
  auto& delta = choice["delta"];
  if (delta.is_null()) {
    delta = Json::object();
  }
  if (!valid_delta(delta)) {
    return false;
  }
  if (present(delta, "content") && !delta["content"].get_ref<const std::string&>().empty()) {
    event_.input = std::move(delta["content"].get_ref<std::string&>());
  }
  const bool role = present(delta, "role");
  const bool usage = present(chunk, "usage");
  if (!finish || !event_.input.empty() || role) {
    for (const auto* key : {"id", "object", "created", "model"}) {
      if (chunk.contains(key)) {
        cached_[key] = chunk[key];
      }
    }
  }
  if (finish) {
    event_.metadata_on_delta = !event_.input.empty() || role;
    event_.force_delta = role;
    // Keep the terminal envelope separate from all text, including holdback.
    Json saved_role;
    if (role) {
      saved_role = std::move(delta["role"]);
    }
    delta = Json::object();
    event_.standalone = std::move(chunk);
    prepare_terminal(usage ? State::UsageSeen : State::Finished);
    if (role && status_ == Status::NeedMore) {
      event_.envelope["choices"][0]["delta"]["role"] = std::move(saved_role);
    }
  } else if (event_.input.empty()) {
    if (role || usage || !event_.metadata.empty()) {
      event_.standalone = std::move(chunk);
      phase_ = Phase::Standalone;
    }
  } else {
    event_.metadata_on_delta = true;
    event_.force_delta = role || usage || !event_.metadata.empty();
    delta["content"] = "";
    event_.envelope = std::move(chunk);
    phase_ = Phase::Feed;
  }
  return true;
}

void SseJsonRedactor::prepare_terminal(State next) {
  // A known oversized terminal must fail before any held prefix is released.
  if (!eof_) {
    const auto metadata = event_.metadata_on_delta ? 0 : event_.metadata.size();
    const auto bytes = next == State::DoneSeen ? done.size() : event_.standalone.dump().size();
    if (metadata + framing_bytes + bytes > limit_) {
      status_ = Status::EventOverflow;
      return;
    }
  }
  if (state_ == State::StreamingContent) {
    event_.envelope = cached_;
    event_.envelope["choices"] = Json::array({{{"index", index_.value_or(0)},
                                               {"delta", {{"content", ""}}},
                                               {"finish_reason", nullptr}}});
    phase_ = event_.input.empty() ? Phase::Flush : Phase::Feed;
  } else {
    phase_ = Phase::Standalone;
  }
  state_ = next;
}

void SseJsonRedactor::finish_stream(SseFramer::Status status) {
  if (status_ != Status::NeedMore) {
    return;
  }
  if (phase_ != Phase::Idle || status != SseFramer::Status::Complete) {
    status_ =
        status == SseFramer::Status::Overflow ? Status::EventOverflow : Status::RedactionError;
    return;
  }
  eof_ = true;
  event_ = {};
  if (state_ == State::StreamingContent) {
    prepare_terminal(State::Finished);
  } else {
    status_ = Status::Done;
  }
}

bool SseJsonRedactor::read_piece(StreamRedactor& stream, Phase& phase, std::size_t& offset,
                                 std::string& piece) {
  while (phase == Phase::Feed || phase == Phase::Flush) {
    auto input = std::string_view(event_.input).substr(offset);
    const auto result = phase == Phase::Feed ? stream.feed(input, piece) : stream.flush(piece);
    offset = event_.input.size() - input.size();
    switch (result) {
      case StreamRedactor::Status::Output:
        return true;
      case StreamRedactor::Status::NeedMore:
        phase = state_ == State::StreamingContent ? Phase::Idle : Phase::Flush;
        break;
      case StreamRedactor::Status::Done:
        phase = Phase::Standalone;
        break;
      case StreamRedactor::Status::RedactionError:
        status_ = Status::RedactionError;
        return false;
    }
  }
  return false;
}

bool SseJsonRedactor::pull_piece() {
  if (piece_offset_ < piece_.size()) {
    return true;
  }
  piece_.clear();
  piece_offset_ = 0;
  return read_piece(stream_, phase_, event_.offset, piece_);
}

bool SseJsonRedactor::preflight_delta(std::size_t budget) {
  // The first piece has already been pulled. Replay only the remaining input
  // and any terminal flush, sharing the automaton and retaining one piece.
  auto stream = stream_;
  auto phase = phase_;
  auto offset = event_.offset;
  std::string piece;
  std::string_view remaining = piece_;
  for (;;) {
    while (!remaining.empty()) {
      const auto scalar = remaining.substr(0, redaction::scalar_width(remaining));
      if (escaped_size(scalar) > budget) {
        status_ = Status::EventOverflow;
        return false;
      }
      remaining.remove_prefix(scalar.size());
    }
    if (!read_piece(stream, phase, offset, piece)) {
      return status_ == Status::NeedMore;
    }
    remaining = piece;
  }
}

SseJsonRedactor::Status SseJsonRedactor::pack_delta(std::string& out) {
  if (event_.metadata_on_delta) {
    out = std::exchange(event_.metadata, {});
  }
  const auto overhead = out.size() + framing_bytes + event_.envelope.dump().size();
  if (overhead > limit_) {
    return Status::EventOverflow;
  }
  auto budget = limit_ - overhead;
  auto& delta = event_.envelope["choices"][0]["delta"];
  auto continuation_budget = budget;
  if (event_.first_delta && budget < max_escaped_scalar && !piece_.empty()) {
    continuation_budget += out.size();
    if (delta.contains("role") || event_.envelope.contains("usage")) {
      auto stripped = event_.envelope;
      stripped["choices"][0]["delta"].erase("role");
      stripped.erase("usage");
      continuation_budget = limit_ - framing_bytes - stripped.dump().size();
    }
    if (continuation_budget < max_escaped_scalar && !preflight_delta(continuation_budget)) {
      return status_;
    }
  }
  auto& text = delta["content"].get_ref<std::string&>();
  while (pull_piece()) {
    const auto remaining = std::string_view(piece_).substr(piece_offset_);
    const auto scalar = remaining.substr(0, redaction::scalar_width(remaining));
    const auto cost = escaped_size(scalar);
    if (cost > budget) {
      // A first frame may carry only metadata, role or usage. Leave the
      // scalar in the current piece for the stripped continuation frame.
      if (text.empty() && cost > continuation_budget) {
        return Status::EventOverflow;
      }
      break;
    }
    text += scalar;
    budget -= cost;
    piece_offset_ += scalar.size();
  }
  if (status_ == Status::RedactionError) {
    return status_;
  }
  out += "data: ";
  out += event_.envelope.dump();
  out += "\n\n";
  text.clear();
  delta.erase("role");
  event_.envelope.erase("usage");
  event_.first_delta = false;
  event_.force_delta = false;
  return Status::Frame;
}

SseJsonRedactor::Status SseJsonRedactor::emit(std::string& out) {
  if (phase_ == Phase::Verbatim) {
    out = std::move(event_.input);
    phase_ = Phase::Idle;
    return Status::Frame;
  }
  if (phase_ == Phase::Feed || phase_ == Phase::Flush) {
    const bool has_piece = pull_piece();
    if (status_ == Status::RedactionError) {
      return status_;
    }
    if (has_piece || event_.force_delta) {
      return pack_delta(out);
    }
  }
  if (phase_ == Phase::Standalone) {
    phase_ = Phase::Idle;
    if (eof_) {
      return Status::Done;
    }
    out = std::exchange(event_.metadata, {});
    out += "data: ";
    if (state_ == State::DoneSeen) {
      out += done;
    } else {
      out += event_.standalone.dump();
    }
    out += "\n\n";
    return Status::Frame;
  }
  return Status::NeedMore;
}

SseJsonRedactor::Status SseJsonRedactor::next_frame(std::string& out) {
  out.clear();
  if (status_ != Status::NeedMore) {
    return status_;
  }
  try {
    auto result = emit(out);
    if (out.size() > limit_) {
      result = Status::EventOverflow;
    }
    if (result == Status::Frame) {
      return result;
    }
    status_ = result;
  } catch (const Json::exception&) {
    status_ = Status::RedactionError;
  }
  out.clear();
  return status_;
}

}  // namespace fluxgate
