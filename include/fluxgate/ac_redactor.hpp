#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "fluxgate/config.hpp"

namespace fluxgate {

class AcAutomaton {
 public:
  using State = std::uint32_t;
  explicit AcAutomaton(const std::vector<std::string>& patterns);
  [[nodiscard]] State advance(State state, char byte) const;
  [[nodiscard]] std::size_t max_pattern_len() const {
    return max_pattern_len_;
  }
  [[nodiscard]] std::size_t node_count() const {
    return nodes_.size();
  }
  [[nodiscard]] std::size_t memory_bytes() const {
    return sizeof(*this) + nodes_.capacity() * sizeof(Node);
  }
  [[nodiscard]] std::size_t hold_depth(std::size_t state) const {
    return nodes_[state].hold;
  }

 private:
  friend class StreamRedactor;
  // Breadth-first numbering makes each node's children one sorted, contiguous range.
  struct Node {
    State first = 0;
    State count = 0;
    State fail = 0;
    State dict_link = 0;
    std::uint16_t depth = 0;
    std::uint16_t hold = 0;
    std::uint16_t output_len = 0;
    unsigned char byte = 0;
  };
  std::vector<Node> nodes_;
  std::size_t max_pattern_len_ = 0;
};

class StreamRedactor {
 public:
  enum class Status { NeedMore, Output, RedactionError, Done };

  StreamRedactor(std::shared_ptr<const AcAutomaton> ac, RedactMode mode,
                 std::string_view replacement);

  // Advances the caller's view. Pull until NeedMore (even if input is empty),
  // then supply the next slice. Output contains at most one replacement and a
  // bounded literal prefix. Only call flush at normal EOF, pulling until Done.
  [[nodiscard]] Status feed(std::string_view& input, std::string& out);
  [[nodiscard]] Status flush(std::string& out);
  [[nodiscard]] std::size_t pending_bytes() const {
    return pending_.size();
  }
  [[nodiscard]] std::size_t carry_bytes() const {
    return carry_.size();
  }

 private:
  bool scan_scalar(std::string_view& input);
  void resolve(std::size_t hold, std::string& out);

  std::shared_ptr<const AcAutomaton> ac_;
  RedactMode mode_;
  std::string replacement_;
  AcAutomaton::State state_ = 0;
  std::string carry_;
  std::string pending_;
  std::vector<std::uint16_t> best_;
  bool failed_ = false;
  bool flushing_ = false;
};

}  // namespace fluxgate
