////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <queue>
#include <span>
#include <vector>

#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#if defined(__BMI2__)
#include <immintrin.h>
#endif

namespace irs::curve {

inline constexpr uint32_t kMaxDimensions = 8;
inline constexpr uint32_t kMaxLevel = 64;
inline constexpr uint32_t kMaxCodeBits = 256;
using Point = std::array<uint64_t, kMaxDimensions>;
using Code = std::array<uint8_t, kMaxDimensions * sizeof(uint64_t)>;
using TermCode = std::array<uint8_t, kMaxCodeBits / 8>;

struct Options {
  uint32_t dimensions = 2;
  uint32_t max_level = kMaxLevel;
  bool hilbert = false;

  bool operator==(const Options&) const = default;
};

inline uint32_t MaxLevel(uint32_t dimensions) noexcept {
  return std::min(kMaxLevel, kMaxCodeBits / dimensions);
}

inline void Validate(const Options& options) {
  if (options.dimensions < 2 || options.dimensions > kMaxDimensions ||
      options.max_level == 0 ||
      options.max_level > MaxLevel(options.dimensions)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("curve: dimensions must be 2..8, max_level 1..64 and at most ",
              kMaxCodeBits, " bits in all"));
  }
}

inline constexpr uint64_t kSignBit = uint64_t{1} << 63;

inline uint64_t EncodeSigned(int64_t value) noexcept {
  return static_cast<uint64_t>(value) ^ kSignBit;
}

inline uint64_t EncodeDouble(double value) noexcept {
  if (std::isnan(value)) {
    return EncodeDouble(std::numeric_limits<double>::infinity()) + 1;
  }
  const auto bits = std::bit_cast<uint64_t>(value == 0 ? 0.0 : value);
  return bits & kSignBit ? ~bits : bits ^ kSignBit;
}

inline uint64_t NormalizeKey(uint64_t key, uint64_t lo, uint64_t hi) noexcept {
  return (std::clamp(key, lo, hi) - lo) << std::countl_zero(hi - lo);
}

inline uint64_t NormalizeDouble(double value, double lo, double hi) noexcept {
  constexpr auto kMax = std::numeric_limits<uint64_t>::max();
  if (std::isnan(value) || value >= hi) {
    return kMax;
  }
  if (!(value > lo)) {
    return 0;
  }
  const auto fraction = (value - lo) / (hi - lo);
  return fraction >= 1 ? kMax : static_cast<uint64_t>(std::ldexp(fraction, 64));
}

struct Box {
  Point min{};
  Point max{};

  bool operator==(const Box&) const = default;
};

namespace detail {

struct DimensionAxis : Axis<2U, 3U, 4U, 5U, 6U, 7U, kMaxDimensions> {
  static constexpr uint32_t Of(uint32_t value) noexcept { return value; }
};

#if !defined(__BMI2__)
template<uint32_t Dimensions>
inline constexpr auto kSpreadBytes = [] {
  std::array<uint64_t, 256> table{};
  for (uint32_t value = 0; value < table.size(); ++value) {
    for (uint32_t bit = 0; bit < 8; ++bit) {
      table[value] |= uint64_t{(value >> bit) & 1} << (bit * Dimensions);
    }
  }
  return table;
}();

inline uint64_t SpreadPairs(uint64_t value) noexcept {
  value &= 0xffffffff;
  value = (value | (value << 16)) & 0x0000ffff0000ffff;
  value = (value | (value << 8)) & 0x00ff00ff00ff00ff;
  value = (value | (value << 4)) & 0x0f0f0f0f0f0f0f0f;
  value = (value | (value << 2)) & 0x3333333333333333;
  return (value | (value << 1)) & 0x5555555555555555;
}
#else
template<uint32_t Dimensions>
inline constexpr auto kMortonMasks = [] {
  std::array<std::array<uint64_t, Dimensions>, Dimensions> result{};
  for (uint32_t word = 0; word < Dimensions; ++word) {
    for (uint32_t bit = 0; bit < 64; ++bit) {
      result[word][(word * 64 + bit) % Dimensions] |= uint64_t{1} << (63 - bit);
    }
  }
  return result;
}();

inline constexpr uint32_t MortonShift(uint32_t dimensions, uint32_t word,
                                      uint32_t axis) noexcept {
  return 64 - (64 * (word + 1) + dimensions - 1 - axis) / dimensions;
}
#endif

inline uint64_t BigEndian(uint64_t value) noexcept {
  if constexpr (std::endian::native == std::endian::little) {
    return std::byteswap(value);
  } else {
    return value;
  }
}

template<uint32_t Dimensions>
Code Encode(Point& point, bool hilbert) {
  if (hilbert) {
    for (uint64_t q = uint64_t{1} << 63; q > 1; q >>= 1) {
      const auto mask = q - 1;
      auto first = point[0] ^ (mask & (uint64_t{0} - bool(point[0] & q)));
      for (uint32_t axis = 1; axis < Dimensions; ++axis) {
        const auto invert = uint64_t{0} - bool(point[axis] & q);
        const auto exchange = (first ^ point[axis]) & mask & ~invert;
        first ^= exchange ^ (mask & invert);
        point[axis] ^= exchange;
      }
      point[0] = first;
    }
    for (uint32_t axis = 1; axis < Dimensions; ++axis) {
      point[axis] ^= point[axis - 1];
    }
    auto correction = point[Dimensions - 1];
    correction ^= correction >> 1;
    correction ^= correction >> 2;
    correction ^= correction >> 4;
    correction ^= correction >> 8;
    correction ^= correction >> 16;
    correction ^= correction >> 32;
    correction >>= 1;
    for (uint32_t axis = 0; axis < Dimensions; ++axis) {
      point[axis] ^= correction;
    }
  }
  Code code{};
#if defined(__BMI2__)
  for (uint32_t word = 0; word < Dimensions; ++word) {
    uint64_t value = 0;
    for (uint32_t axis = 0; axis < Dimensions; ++axis) {
      value |= _pdep_u64(point[axis] >> MortonShift(Dimensions, word, axis),
                         kMortonMasks<Dimensions>[word][axis]);
    }
    value = BigEndian(value);
    std::memcpy(code.data() + word * 8, &value, sizeof(value));
  }
#else
  if constexpr (Dimensions == 2) {
    for (uint32_t word = 0; word < 2; ++word) {
      const auto shift = (1 - word) * 32;
      const auto value = BigEndian((SpreadPairs(point[0] >> shift) << 1) |
                                   SpreadPairs(point[1] >> shift));
      std::memcpy(code.data() + word * 8, &value, sizeof(value));
    }
  } else {
    for (uint32_t byte = 0; byte < 8; ++byte) {
      uint64_t value = 0;
      for (uint32_t axis = 0; axis < Dimensions; ++axis) {
        value |= kSpreadBytes<Dimensions>[static_cast<uint8_t>(point[axis] >>
                                                               (56 - byte * 8))]
                 << (Dimensions - 1 - axis);
      }
      value = BigEndian(value);
      std::memcpy(code.data() + byte * Dimensions,
                  reinterpret_cast<const uint8_t*>(&value) + 8 - Dimensions,
                  Dimensions);
    }
  }
#endif
  return code;
}

}  // namespace detail

inline Code Encode(Point point, uint32_t dimensions, bool hilbert) {
  if (dimensions < 2 || dimensions > kMaxDimensions) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("curve: dimensions must be 2..8"));
  }
  return Resolve<detail::DimensionAxis>(
    dimensions, [&]<uint32_t Dimensions>() IRS_FORCE_INLINE {
      return detail::Encode<Dimensions>(point, hilbert);
    });
}

inline uint32_t CodeSize(uint32_t dimensions, uint32_t level) noexcept {
  return (dimensions * level + 7) / 8;
}

inline uint32_t TermSize(uint32_t code_size) noexcept {
  SDB_ASSERT(code_size != 0 && code_size <= kMaxCodeBits / 8);
  return std::max(4U, std::bit_ceil(code_size));
}

inline uint32_t TermSize(const Options& options) noexcept {
  return TermSize(CodeSize(options.dimensions, options.max_level));
}

inline TermCode PadTerm(std::span<const uint8_t> code) noexcept {
  SDB_ASSERT(code.size() <= kMaxCodeBits / 8);
  TermCode term{};
  absl::c_copy(code, term.begin());
  return term;
}

inline uint32_t LeafCode(const Point& point, const Options& options,
                         uint8_t* out) {
  const auto code = Encode(point, options.dimensions, options.hilbert);
  const auto bits = options.dimensions * options.max_level;
  const auto size = CodeSize(options.dimensions, options.max_level);
  std::memcpy(out, code.data(), size);
  if (bits % 8) {
    out[size - 1] &= static_cast<uint8_t>(0xff << (8 - bits % 8));
  }
  return size;
}

struct CodeInterval {
  TermCode min;
  TermCode max;
};

namespace detail {

enum class Relation : uint8_t {
  Outside,
  Boundary,
  Inside,
};

inline uint64_t LowBits(uint32_t level) noexcept {
  return level == kMaxLevel ? 0 : std::numeric_limits<uint64_t>::max() >> level;
}

struct Cell {
  Point min{};
  uint32_t level = 0;
};

inline Relation Classify(const Cell& cell, const Box& box,
                         uint32_t dimensions) noexcept {
  bool inside = true;
  const auto tail = LowBits(cell.level);
  for (uint32_t axis = 0; axis < dimensions; ++axis) {
    const auto min = cell.min[axis];
    const auto max = min | tail;
    if (max < box.min[axis] || min > box.max[axis]) {
      return Relation::Outside;
    }
    inside &= min >= box.min[axis] && max <= box.max[axis];
  }
  return inside ? Relation::Inside : Relation::Boundary;
}

inline CodeInterval IntervalOf(const Cell& cell, const Options& options) {
  const auto encoded =
    irs::curve::Encode(cell.min, options.dimensions, options.hilbert);
  auto prefix_bits = options.dimensions * cell.level;
  auto code_bits = options.dimensions * options.max_level;
  const auto code_size = CodeSize(options.dimensions, options.max_level);
  CodeInterval interval{};
  for (uint32_t byte = 0; byte < code_size; ++byte) {
    const auto prefix_width = std::min(prefix_bits, 8U);
    const auto code_width = std::min(code_bits, 8U);
    const auto prefix_mask = static_cast<uint8_t>(0xffU << (8 - prefix_width));
    const auto code_mask = static_cast<uint8_t>(0xffU << (8 - code_width));
    interval.min[byte] = encoded[byte] & prefix_mask;
    interval.max[byte] =
      interval.min[byte] | static_cast<uint8_t>(code_mask & ~prefix_mask);
    prefix_bits -= prefix_width;
    code_bits -= code_width;
  }
  return interval;
}

inline bool Adjacent(TermCode lower_max, const TermCode& upper_min,
                     const Options& options) noexcept {
  const auto bits = options.dimensions * options.max_level;
  const auto bytes = CodeSize(options.dimensions, options.max_level);
  auto step = 1U << ((8 - bits % 8) % 8);
  for (uint32_t byte = bytes; byte != 0; --byte) {
    const auto next = lower_max[byte - 1] + step;
    lower_max[byte - 1] = static_cast<uint8_t>(next);
    if (next <= std::numeric_limits<uint8_t>::max()) {
      return lower_max == upper_min;
    }
    step = 1;
  }
  return false;
}

}  // namespace detail

inline std::vector<CodeInterval> CoverBox(const Box& box,
                                          const Options& options,
                                          size_t max_intervals) {
  Validate(options);
  SDB_ASSERT(max_intervals != 0);
  Box cells = box;
  const auto tail = detail::LowBits(options.max_level);
  for (uint32_t axis = 0; axis < options.dimensions; ++axis) {
    if (box.min[axis] > box.max[axis]) {
      return {};
    }
    cells.min[axis] &= ~tail;
    cells.max[axis] |= tail;
  }

  struct Pending {
    detail::Cell cell;
    detail::Relation relation;
  };
  using detail::Relation;
  const auto make_pending = [&](detail::Cell cell) {
    return Pending{cell, detail::Classify(cell, cells, options.dimensions)};
  };

  std::vector<CodeInterval> intervals;
  std::queue<Pending> pending;
  pending.push(make_pending({}));
  const uint32_t child_count = 1U << options.dimensions;
  std::vector<Pending> children;
  while (!pending.empty()) {
    const auto [cell, relation] = pending.front();
    pending.pop();
    if (relation == Relation::Inside) {
      intervals.emplace_back(detail::IntervalOf(cell, options));
      continue;
    }

    SDB_ASSERT(cell.level < options.max_level);
    children.clear();
    const auto bit = uint64_t{1} << (63 - cell.level);
    for (uint32_t child = 0; child < child_count; ++child) {
      detail::Cell next{.min = cell.min, .level = cell.level + 1};
      for (uint32_t axis = 0; axis < options.dimensions; ++axis) {
        if (child & (1U << axis)) {
          next.min[axis] |= bit;
        }
      }
      const auto candidate = make_pending(next);
      if (candidate.relation != Relation::Outside) {
        children.emplace_back(candidate);
      }
    }
    if (children.size() + pending.size() + intervals.size() > max_intervals) {
      intervals.emplace_back(detail::IntervalOf(cell, options));
      continue;
    }
    for (const auto& child : children) {
      pending.push(child);
    }
  }

  absl::c_sort(intervals, [](const CodeInterval& a, const CodeInterval& b) {
    return a.min < b.min;
  });
  size_t merged = 0;
  for (const auto& interval : intervals) {
    if (merged != 0 &&
        detail::Adjacent(intervals[merged - 1].max, interval.min, options)) {
      intervals[merged - 1].max = interval.max;
    } else {
      intervals[merged++] = interval;
    }
  }
  intervals.resize(merged);
  return intervals;
}

}  // namespace irs::curve
