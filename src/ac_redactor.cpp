#include "fluxgate/ac_redactor.hpp"

#include <algorithm>
#include <deque>
#include <stdexcept>
#include <utility>

#include "redaction_utf8.hpp"

namespace fluxgate {

AcAutomaton::AcAutomaton(const std::vector<std::string>& patterns) {
  if (patterns.empty() || patterns.size() > redaction::max_patterns) {
    throw std::invalid_argument("invalid pattern count");
  }
  std::vector<std::string_view> words;
  std::size_t bytes = 0;
  for (const auto& word : patterns) {
    if (word.empty() || !redaction::valid_literal(word, redaction::max_pattern_bytes) ||
        word.size() > redaction::max_dictionary_bytes - bytes) {
      throw std::invalid_argument("invalid redaction dictionary");
    }
    words.push_back(word);
    bytes += word.size();
    max_pattern_len_ = std::max(max_pattern_len_, word.size());
  }
  std::ranges::sort(words);
  nodes_.reserve(bytes + 1);
  nodes_.emplace_back();
  // Each queued range contains the words sharing this node's prefix.
  struct Range {
    std::size_t begin, end;
  };
  std::deque<Range> queue{{0, words.size()}};
  for (State u = 0; u < nodes_.size(); ++u) {
    auto [i, end] = queue.front();
    queue.pop_front();
    auto& node = nodes_[u];
    while (i < end && words[i].size() == node.depth) {
      node.output_len = node.depth;
      ++i;
    }
    node.first = static_cast<State>(nodes_.size());
    while (i < end) {
      const auto begin = i;
      const char byte = words[i][node.depth];
      do {
        ++i;
      } while (i < end && words[i][node.depth] == byte);
      queue.push_back({begin, i});
      auto& child = nodes_.emplace_back();
      child.depth = static_cast<std::uint16_t>(node.depth + 1);
      child.byte = static_cast<unsigned char>(byte);
      ++node.count;
    }
  }
  for (State u = 0; u < nodes_.size(); ++u) {
    auto& node = nodes_[u];
    const auto& suffix = nodes_[node.fail];
    node.hold = node.count ? node.depth : suffix.hold;
    node.dict_link = suffix.output_len ? node.fail : suffix.dict_link;
    for (State v = node.first; v < node.first + node.count; ++v) {
      nodes_[v].fail = u == 0 ? 0 : advance(node.fail, static_cast<char>(nodes_[v].byte));
    }
  }
}

AcAutomaton::State AcAutomaton::advance(State state, char byte) const {
  const auto key = static_cast<unsigned char>(byte);
  for (;;) {
    const auto& node = nodes_[state];
    const auto first = nodes_.begin() + node.first;
    const auto end = first + node.count;
    const auto it = std::ranges::lower_bound(first, end, key, {}, &Node::byte);
    if (it != end && it->byte == key) {
      return static_cast<State>(it - nodes_.begin());
    }
    if (!state) {
      return 0;
    }
    state = node.fail;
  }
}

StreamRedactor::StreamRedactor(std::shared_ptr<const AcAutomaton> ac, RedactMode mode,
                               std::string_view replacement)
    : ac_(std::move(ac)), mode_(mode), replacement_(replacement) {
  if (!ac_ || mode_ == RedactMode::Off ||
      !redaction::valid_literal(replacement, redaction::max_replacement_bytes)) {
    throw std::invalid_argument("invalid stream redactor configuration");
  }
  best_.reserve(ac_->max_pattern_len() + 6);
  pending_.reserve(ac_->max_pattern_len() + 6);
}

bool StreamRedactor::scan_scalar(std::string_view& input) {
  std::string_view scalar;
  if (carry_.empty()) {
    const auto width = redaction::scalar_width(input);
    if (!width) {
      return false;
    }
    if (input.size() < width) {
      carry_ = input;
      input = {};
      return true;
    }
    scalar = input.substr(0, width);
    input.remove_prefix(width);
  } else {
    const auto width = redaction::scalar_width(carry_);
    const auto n = std::min(width - carry_.size(), input.size());
    carry_.append(input.substr(0, n));
    input.remove_prefix(n);
    if (!redaction::scalar_width(carry_)) {
      return false;
    }
    if (carry_.size() < width) {
      return true;
    }
    scalar = carry_;
  }

  for (char byte : scalar) {
    pending_ += byte;
    best_.push_back(0);
    state_ = ac_->advance(state_, byte);
    for (auto u = state_; u != 0; u = ac_->nodes_[u].dict_link) {
      const auto len = ac_->nodes_[u].output_len;
      // Later ends at a given start always improve that start's match.
      if (len) {
        best_[pending_.size() - len] = len;
      }
    }
  }
  carry_.clear();
  return true;
}

void StreamRedactor::resolve(std::size_t hold, std::string& out) {
  const auto cut = pending_.size() - hold;
  std::size_t start = 0;
  while (start < cut && !best_[start]) {
    ++start;
  }
  std::size_t consumed;
  if (start < cut) {
    out.assign(pending_, 0, start);
    out += replacement_;
    consumed = start + best_[start];
  } else {
    while (start && start < pending_.size() && (pending_[start] & 0xc0) == 0x80) {
      --start;
    }
    if (!start) {
      return;
    }
    out.assign(pending_, 0, start);
    consumed = start;
  }
  pending_.erase(0, consumed);
  // Restore the tail without replay: all matches starting in the tail are
  // independent of the erased bytes, and the longest fitting failure suffix
  // is precisely the state obtained by scanning the tail from root.
  best_.erase(best_.begin(), best_.begin() + static_cast<std::ptrdiff_t>(consumed));
  while (ac_->nodes_[state_].depth > pending_.size()) {
    state_ = ac_->nodes_[state_].fail;
  }
}

StreamRedactor::Status StreamRedactor::feed(std::string_view& input, std::string& out) {
  out.clear();
  if (failed_ || flushing_) {
    return Status::RedactionError;
  }
  for (;;) {
    const auto hold = mode_ == RedactMode::Fixed
                          ? std::min(pending_.size(), ac_->max_pattern_len() - 1)
                          : ac_->hold_depth(state_);
    const auto before = pending_.size();
    resolve(hold, out);
    if (!out.empty()) {
      return Status::Output;
    }
    if (pending_.size() != before) {
      continue;  // Empty replacement.
    }
    if (input.empty()) {
      return Status::NeedMore;
    }
    if (!scan_scalar(input)) {
      carry_.clear();
      failed_ = true;
      return Status::RedactionError;
    }
  }
}

StreamRedactor::Status StreamRedactor::flush(std::string& out) {
  out.clear();
  flushing_ = true;
  if (failed_ || !carry_.empty()) {
    return Status::RedactionError;
  }
  while (!pending_.empty()) {
    resolve(0, out);
    if (!out.empty()) {
      return Status::Output;
    }
  }
  return Status::Done;
}

}  // namespace fluxgate
