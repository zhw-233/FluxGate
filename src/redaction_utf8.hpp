#pragma once

#include <algorithm>
#include <cstddef>
#include <string_view>

namespace fluxgate::redaction {

inline constexpr std::size_t max_patterns = 4096;
inline constexpr std::size_t max_pattern_bytes = 1024;
inline constexpr std::size_t max_dictionary_bytes = 256 * 1024;
inline constexpr std::size_t max_replacement_bytes = 256;
inline constexpr std::string_view bom = "\xef\xbb\xbf";

// Nonempty input. Return the scalar's full width even for a valid partial
// prefix, or zero as soon as no continuation could make this scalar valid.
inline std::size_t scalar_width(std::string_view input) {
  const auto lead = static_cast<unsigned char>(input.front());
  if (lead < 0x80) {
    return 1;
  }
  if (lead < 0xc2 || lead > 0xf4) {
    return 0;
  }
  const std::size_t width = lead < 0xe0 ? 2 : lead < 0xf0 ? 3 : 4;
  for (std::size_t i = 1; i < std::min(width, input.size()); ++i) {
    const auto byte = static_cast<unsigned char>(input[i]);
    if ((byte & 0xc0) != 0x80) {
      return 0;
    }
    if (i == 1 && ((lead == 0xe0 && byte < 0xa0) || (lead == 0xed && byte >= 0xa0) ||
                   (lead == 0xf0 && byte < 0x90) || (lead == 0xf4 && byte >= 0x90))) {
      return 0;
    }
  }
  return width;
}

inline bool valid_utf8_without_nul(std::string_view text) {
  if (text.find('\0') != text.npos) {
    return false;
  }
  while (!text.empty()) {
    const auto width = scalar_width(text);
    if (width == 0 || width > text.size()) {
      return false;
    }
    text.remove_prefix(width);
  }
  return true;
}

inline bool valid_literal(std::string_view text, std::size_t limit) {
  return text.size() <= limit && valid_utf8_without_nul(text);
}

}  // namespace fluxgate::redaction
