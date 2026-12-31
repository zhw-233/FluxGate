#pragma once

#include <gtest/gtest.h>

#include <cstddef>
#include <random>
#include <string_view>
#include <vector>

namespace fluxgate::test {

using Slices = std::vector<std::string_view>;

// Exercise the same wire bytes in one read, bytewise, at every two-way split,
// and under reproducible sequences of small reads.
template <typename Check>
void check_slices(std::string_view wire, Check check) {
  check(Slices{wire});
  Slices slices;
  for (std::size_t i = 0; i < wire.size(); ++i) {
    slices.push_back(wire.substr(i, 1));
  }
  check(slices);
  for (std::size_t i = 1; i < wire.size(); ++i) {
    SCOPED_TRACE(i);
    check(Slices{wire.substr(0, i), wire.substr(i)});
  }
  for (const auto seed : {1U, 42U, 1337U, 65537U}) {
    SCOPED_TRACE(seed);
    std::mt19937 rng(seed);
    std::uniform_int_distribution<std::size_t> length(1, 7);
    slices.clear();
    auto remaining = wire;
    while (!remaining.empty()) {
      slices.push_back(remaining.substr(0, length(rng)));
      remaining.remove_prefix(slices.back().size());
    }
    check(slices);
  }
}

}  // namespace fluxgate::test
