#include "fluxgate/header_budget.hpp"

#include <limits>

namespace fluxgate {

RawHeaderBudget::RawHeaderBudget(std::size_t max_header_bytes) noexcept
    : max_header_bytes_(max_header_bytes) {}

RawHeaderBudget::Result RawHeaderBudget::consume(std::string_view chunk) noexcept {
  constexpr std::string_view delimiter = "\r\n\r\n";
  std::size_t consumed = 0;
  while (status_ == Status::NeedMore && consumed < chunk.size()) {
    const char byte = chunk[consumed++];
    // Saturate the reported total if even the first excess byte cannot fit.
    if (header_bytes_ == std::numeric_limits<std::size_t>::max() ||
        ++header_bytes_ > max_header_bytes_) {
      status_ = Status::Overflow;
      break;
    }
    if (byte == delimiter[matched_]) {
      if (++matched_ == delimiter.size()) {
        status_ = Status::Complete;
      }
    } else {
      // On mismatch only a new CR can be a prefix of the delimiter.
      matched_ = byte == '\r' ? 1 : 0;
    }
  }
  return {status_, consumed, header_bytes_};
}

void RawHeaderBudget::reset() noexcept {
  header_bytes_ = 0;
  matched_ = 0;
  status_ = Status::NeedMore;
}

}  // namespace fluxgate
