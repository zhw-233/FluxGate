#pragma once

#include <cstddef>
#include <string_view>

namespace fluxgate {

// Counts one serialized HTTP header block. HTTP syntax validation stays with Beast.
class RawHeaderBudget {
 public:
  enum class Status { NeedMore, Complete, Overflow };

  struct Result {
    Status status;
    std::size_t consumed_bytes;
    std::size_t header_bytes;
  };

  explicit RawHeaderBudget(std::size_t max_header_bytes) noexcept;

  // Supply only newly read bytes. Stop at the first CRLFCRLF or the first
  // excess byte (inclusive). Both outcomes are sticky until reset().
  [[nodiscard]] Result consume(std::string_view chunk) noexcept;
  void reset() noexcept;

 private:
  std::size_t max_header_bytes_;
  std::size_t header_bytes_ = 0;
  std::size_t matched_ = 0;
  Status status_ = Status::NeedMore;
};

}  // namespace fluxgate
