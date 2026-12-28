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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace irs::string_distance {

class InterruptBudget {
 public:
  explicit InterruptBudget(duckdb::ClientContext* context) noexcept
    : _context{context} {}

  IRS_FORCE_INLINE void Spend(size_t words) {
    _spent += words;
    if (_spent >= kWordsPerCheck) [[unlikely]] {
      _spent = 0;
      if (_context) {
        _context->InterruptCheck();
      }
    }
  }

 private:
  static constexpr size_t kWordsPerCheck = size_t{1} << 21;

  duckdb::ClientContext* _context;
  size_t _spent = 0;
};

template<typename T>
constexpr size_t WordsFor(size_t count) noexcept {
  return (count * sizeof(T) + sizeof(uint64_t) - 1) / sizeof(uint64_t);
}

class Scratch {
 public:
  Scratch(duckdb::ClientContext* context, std::span<uint64_t> memory) noexcept
    : _context{context}, _memory{memory} {}

  std::span<uint64_t> Reserve(size_t words, size_t spare = 0) {
    if (_memory.size() < words) [[unlikely]] {
      Allocate(words + spare);
    }
    return _memory;
  }

 private:
  static constexpr size_t kUntrackedWords = size_t{1} << 13;
  static constexpr size_t kMostSlack = size_t{1} << 17;

  IRS_NO_INLINE void Allocate(size_t words) {
    words += std::min(words / 2, kMostSlack);
    _memory = {};
    _small.reset();
    _large.reset();
    if (words <= kUntrackedWords) {
      _small = std::make_unique_for_overwrite<uint64_t[]>(words);
      _memory = {_small.get(), words};
      return;
    }
    auto& allocator = _context ? duckdb::BufferAllocator::Get(*_context)
                               : duckdb::Allocator::DefaultAllocator();
    _large = allocator.Allocate(words * sizeof(uint64_t));
    _memory = {reinterpret_cast<uint64_t*>(_large->get()), words};
  }

  duckdb::ClientContext* _context;
  std::span<uint64_t> _memory;
  std::unique_ptr<uint64_t[]> _small;
  std::optional<duckdb::AllocatedData> _large;
};

inline constexpr size_t kInlineWords =
  WordsFor<char16_t>(2 * (kWindowBytes + kDecodeMargin));

inline std::span<const uint8_t> FoldToBytes(std::span<const char16_t> units,
                                            uint32_t low,
                                            uint8_t* out) noexcept {
  using Units = simd::Vec<uint16_t, kBlock>;
  for (size_t at = 0; at < units.size(); at += kBlock) {
    const auto block = simd::Load<Units>(units.data() + at);
    const Units above = __builtin_elementwise_min(
      block - static_cast<uint16_t>(low), Units{} + uint16_t{kNonAscii - 1});
    const Units folded =
      block < uint16_t{kNonAscii} ? block : above + uint16_t{kNonAscii};
    simd::Store(out + at, __builtin_convertvector(folded, simd::U8x16));
  }
  return {out, units.size()};
}

template<typename F>
IRS_FORCE_INLINE decltype(auto) WithFolded(std::span<const char16_t> a,
                                           std::span<const char16_t> b,
                                           char16_t* a_memory,
                                           char16_t* b_memory, F&& f) {
  UnitRange range;
  const auto fits = [&](std::span<const char16_t> units) {
    range.Add(units, kNonAscii, 0xFFFF);
    return range.FitsBytes();
  };
  if (!fits(a) || !fits(b)) {
    return f(a, b);
  }
  return f(FoldToBytes(a, range.low, reinterpret_cast<uint8_t*>(a_memory)),
           FoldToBytes(b, range.low, reinterpret_cast<uint8_t*>(b_memory)));
}

template<typename Plan, typename F>
decltype(auto) WithUnits(TextUnit unit, std::string_view a, std::string_view b,
                         Scratch& memory, Plan&& plan, F&& f) {
  const auto needs_loading = [&](std::string_view text) {
    return unit == TextUnit::ByteToLower || !IsNarrow(unit, text);
  };
  const auto room = [&](std::string_view text) {
    return (text.size() <= kWindowBytes ? text.size()
                                        : CountUnits(unit, text)) +
           kDecodeMargin;
  };
  const bool load_a = needs_loading(a);
  const bool load_b = needs_loading(b);
  const size_t a_room = load_a ? room(a) : 0;
  const size_t b_room = load_b ? room(b) : 0;
  const auto reserve = [&]<typename Unit>(Unit*& units) {
    const size_t words = WordsFor<Unit>(a_room + b_room);
    const auto block =
      memory.Reserve(words, words <= kInlineWords ? 0 : plan(a_room, b_room));
    units = reinterpret_cast<Unit*>(block.data());
    return block.subspan(words);
  };
  if (!load_a || !load_b || unit != TextUnit::Character) {
    uint8_t* units;
    const auto rest = reserve(units);
    constexpr UnitCodes<uint8_t> kCodes;
    return f(load_a ? LoadUnits(unit, a, units, kCodes) : AsBytes(a),
             load_b ? LoadUnits(unit, b, units + a_room, kCodes) : AsBytes(b),
             rest);
  }
  SupplementaryCodes codes;
  char16_t* units;
  const auto rest = reserve(units);
  const auto x = LoadUnits<char16_t>(unit, a, units,
                                     {.codes = &codes, .side = Side::Pattern});
  if (codes.complete) {
    const auto y = LoadUnits<char16_t>(unit, b, units + a_room,
                                       {.codes = &codes, .side = Side::Text});
    return WithFolded(
      x, y, units, units + a_room,
      [&]<typename Unit>(std::span<const Unit> x, std::span<const Unit> y) {
        return f(x, y, rest);
      });
  }
  constexpr UnitCodes<char32_t> kCodes;
  char32_t* characters;
  const auto left = reserve(characters);
  return f(LoadUnits(unit, a, characters, kCodes),
           LoadUnits(unit, b, characters + a_room, kCodes), left);
}

}  // namespace irs::string_distance
