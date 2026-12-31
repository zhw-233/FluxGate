#include "fluxgate/sse_framer.hpp"

namespace fluxgate {

SseFramer::SseFramer(std::size_t max_event_bytes) noexcept : max_event_bytes_(max_event_bytes) {}

SseFramer::Result SseFramer::feed(std::string_view chunk) {
  if (status_ == Status::Event) {
    event_.clear();
    raw_event_bytes_ = 0;
    status_ = Status::NeedMore;
  }
  if (status_ != Status::NeedMore) {
    return {status_, 0, {}};
  }

  std::size_t consumed = 0;
  for (const char byte : chunk) {
    if (pending_boundary_ && byte != '\n') {
      // The previous CR was standalone. Leave this byte for the next event.
      pending_boundary_ = false;
      skip_next_lf_ = false;
      status_ = Status::Event;
      return {status_, consumed, event_};
    }
    ++consumed;
    const bool paired_lf = skip_next_lf_ && byte == '\n';
    skip_next_lf_ = byte == '\r';
    const bool line_end = byte == '\r' || byte == '\n';
    if (event_.empty() && line_end) {
      // Idle blank lines and an optional LF after dispatch have no new event.
      continue;
    }
    if (raw_event_bytes_ == max_event_bytes_) {
      status_ = Status::Overflow;
      return {status_, consumed, {}};
    }
    ++raw_event_bytes_;
    if (paired_lf) {
      continue;
    }

    event_.push_back(line_end ? '\n' : byte);
    if (line_end && event_.ends_with("\n\n")) {
      // Normally a CR dispatches immediately: even a following LF fits.
      // Only at the exact cap could that LF invalidate the entire event.
      if (skip_next_lf_ && raw_event_bytes_ == max_event_bytes_) {
        pending_boundary_ = true;
        continue;
      }
      status_ = Status::Event;
      return {status_, consumed, event_};
    }
  }
  return {Status::NeedMore, consumed, {}};
}

SseFramer::Result SseFramer::finish() noexcept {
  if (status_ == Status::Event) {
    status_ = Status::Complete;
  } else if (status_ == Status::NeedMore) {
    if (pending_boundary_) {
      pending_boundary_ = false;
      status_ = Status::Complete;
      return {Status::Event, 0, event_};
    }
    status_ = event_.empty() ? Status::Complete : Status::Incomplete;
  }
  event_.clear();
  return {status_, 0, {}};
}

}  // namespace fluxgate
