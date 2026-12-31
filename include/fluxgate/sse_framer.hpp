#pragma once

#include <cstddef>
#include <string>
#include <string_view>

namespace fluxgate {

class SseFramer {
 public:
  enum class Status { NeedMore, Event, Overflow, Complete, Incomplete };

  struct Result {
    Status status;
    std::size_t consumed_bytes;
    // Only populated for Event. Valid until the next feed() or finish().
    std::string_view event;
  };

  explicit SseFramer(std::size_t max_event_bytes) noexcept;

  // Drain one event at a time, advancing the input by consumed_bytes after
  // each call. NeedMore consumes the entire slice. Overflow is permanent.
  // A blank CR exactly at the limit needs one byte of lookahead to rule out
  // an oversized CRLF. It can yield Event with zero bytes consumed on resumption.
  [[nodiscard]] Result feed(std::string_view chunk);

  // Call at HTTP completion. If EOF resolves a pending CR, write the returned
  // Event and call finish() again. Incomplete discards an unterminated tail.
  [[nodiscard]] Result finish() noexcept;

 private:
  std::size_t max_event_bytes_;
  std::size_t raw_event_bytes_ = 0;
  std::string event_;
  bool skip_next_lf_ = false;
  bool pending_boundary_ = false;
  Status status_ = Status::NeedMore;
};

}  // namespace fluxgate
