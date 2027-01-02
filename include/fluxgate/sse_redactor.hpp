#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>

#include "fluxgate/ac_redactor.hpp"
#include "fluxgate/sse_framer.hpp"

namespace fluxgate {

class Utf8BomFilter {
 public:
  // Remove a possible stream-start BOM from decoded body slices. Feed the
  // returned prefix (if any) before the remaining input, including at EOF.
  [[nodiscard]] std::string_view consume(std::string_view& input, bool eof) noexcept;

 private:
  std::size_t matched_ = 0;
  bool done_ = false;
};

class SseJsonRedactor {
 public:
  enum class Status { NeedMore, Frame, EventOverflow, RedactionError, Done };

  SseJsonRedactor(std::shared_ptr<const AcAutomaton> ac, RedactMode mode,
                  std::string_view replacement, std::size_t max_sse_event_bytes);

  // Supply one normalized SseFramer event, then drain next_frame until NeedMore.
  // After draining any final pending-CR event, pass the framer's final status
  // and drain until Done. Errors are sticky and never release held text.
  void feed_event(std::string_view event);
  void finish_stream(SseFramer::Status status = SseFramer::Status::Complete);
  [[nodiscard]] Status next_frame(std::string& out);

 private:
  enum class State { StreamingContent, Finished, UsageSeen, DoneSeen };
  enum class Phase { Idle, Verbatim, Feed, Flush, Standalone };
  struct Event {
    std::string metadata;
    std::string input;
    std::size_t offset = 0;
    nlohmann::json envelope;
    nlohmann::json standalone;
    bool first_delta = true;
    bool force_delta = false;
    bool metadata_on_delta = false;
  };

  bool prepare(std::string_view raw);
  bool prepare_choice(nlohmann::json chunk);
  void prepare_terminal(State next);
  bool read_piece(StreamRedactor& stream, Phase& phase, std::size_t& offset, std::string& piece);
  bool pull_piece();
  bool preflight_delta(std::size_t budget);
  Status pack_delta(std::string& out);
  Status emit(std::string& out);

  StreamRedactor stream_;
  const std::size_t limit_;
  bool eof_ = false;
  State state_ = State::StreamingContent;
  Phase phase_ = Phase::Idle;
  Status status_ = Status::NeedMore;
  std::optional<std::uint64_t> index_;
  nlohmann::json cached_ = nlohmann::json::object();
  Event event_;
  std::string piece_;
  std::size_t piece_offset_ = 0;
};

}  // namespace fluxgate
