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
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/icu/segment/block_masks.hpp"
#include "iresearch/utils/icu/utf8_grapheme_tables.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"

namespace irs::utf8_utils {
namespace grapheme {

enum class State : uint8_t {
  Break = 0,
  CR,
  Other,
  Prepend,
  L,
  VLV,
  TLVT,
  RIOdd,
  ExtPict,
  ExtPictZwj,
  Consonant,
  ConsonantLinker,
};

inline constexpr size_t kStateCount =
  std::to_underlying(State::ConsonantLinker) + 1;
inline constexpr uint8_t kBreak = 0x80;
inline constexpr uint8_t kStateMask = 0x0F;

constexpr State Base(uint8_t cls) noexcept {
  switch (cls) {
    case kGcCR:
      return State::CR;
    case kGcLF:
    case kGcControl:
      return State::Break;
    case kGcPrepend:
      return State::Prepend;
    case kGcL:
      return State::L;
    case kGcV:
    case kGcLV:
      return State::VLV;
    case kGcT:
    case kGcLVT:
      return State::TLVT;
    case kGcRI:
      return State::RIOdd;
    case kGcExtPict:
      return State::ExtPict;
    case kGcConsonant:
      return State::Consonant;
    default:
      return State::Other;
  }
}

constexpr uint8_t Step(bool brk, State next) noexcept {
  return static_cast<uint8_t>((brk ? kBreak : 0) | std::to_underlying(next));
}

constexpr State Joined(State s, uint8_t cls) noexcept {
  using enum State;
  const bool consonant = s == Consonant || s == ConsonantLinker;
  switch (cls) {
    case kGcExtend:
      return s == ExtPict ? ExtPict : Other;
    case kGcExtendCb:
      return s == ExtPict ? ExtPict : consonant ? s : Other;
    case kGcLinker:
      return s == ExtPict ? ExtPict : consonant ? ConsonantLinker : Other;
    case kGcZwj:
      return s == ExtPict ? ExtPictZwj : consonant ? s : Other;
    default:
      return Other;
  }
}

constexpr uint8_t Transition(State s, uint8_t cls) noexcept {
  using enum State;
  if (s == Break || s == CR) {
    return Step(s == Break || cls != kGcLF, Base(cls));
  }
  switch (cls) {
    case kGcCR:
    case kGcLF:
    case kGcControl:
      return Step(true, Base(cls));
    case kGcExtend:
    case kGcExtendCb:
    case kGcLinker:
    case kGcZwj:
    case kGcSpacingMark:
      return Step(false, Joined(s, cls));
    default:
      break;
  }
  if (s == Prepend) {
    return Step(false, Base(cls));
  }
  switch (cls) {
    case kGcL:
      return Step(s != L, L);
    case kGcV:
      return Step(s != L && s != VLV, VLV);
    case kGcLV:
      return Step(s != L, VLV);
    case kGcLVT:
      return Step(s != L, TLVT);
    case kGcT:
      return Step(s != VLV && s != TLVT, TLVT);
    case kGcRI:
      return Step(s != RIOdd, s == RIOdd ? Other : RIOdd);
    case kGcExtPict:
      return Step(s != ExtPictZwj, ExtPict);
    case kGcConsonant:
      return Step(s != ConsonantLinker, Consonant);
    default:
      return Step(true, Base(cls));
  }
}

ABSL_CACHELINE_ALIGNED inline constexpr auto kTransitions = [] {
  std::array<std::array<uint8_t, kGcClassCount>, kStateCount> t{};
  for (size_t s = 0; s < kStateCount; ++s) {
    for (size_t c = 0; c < kGcClassCount; ++c) {
      t[s][c] = Transition(static_cast<State>(s), static_cast<uint8_t>(c));
    }
  }
  return t;
}();

constexpr bool IsSimpleClass(uint8_t cls) noexcept {
  return cls == kGcOther || cls == kGcLF || cls == kGcControl ||
         cls == kGcExtPict || cls == kGcConsonant;
}

constexpr bool IsSimpleState(State s) noexcept {
  return s == State::Break || s == State::Other || s == State::ExtPict ||
         s == State::Consonant;
}

static_assert([] {
  for (size_t s = 0; s < kStateCount; ++s) {
    if (!IsSimpleState(static_cast<State>(s))) {
      continue;
    }
    for (uint8_t c = 0; c < kGcClassCount; ++c) {
      const auto t = kTransitions[s][c];
      if (IsSimpleClass(c) &&
          (!(t & kBreak) || static_cast<State>(t & kStateMask) != Base(c) ||
           !IsSimpleState(Base(c)))) {
        return false;
      }
    }
  }
  return true;
}());

static_assert([] {
  for (uint8_t lead : kGcComplexLeads) {
    if (lead < 0x80 && lead != '\r') {
      return false;
    }
  }
  return true;
}());

inline constexpr uint8_t kInvalidProps = kGcOther | uint8_t{1} << kGcWidthShift;

inline constexpr auto kAsciiProps = [] {
  std::array<uint8_t, 0x80> t{};
  for (uint32_t c = 0; c < 0x80; ++c) {
    t[c] = GraphemeProps(c);
  }
  return t;
}();

inline constexpr auto kComplexLeads = [] {
  analysis::classify::NibbleClasses set;
  for (uint8_t lead : kGcComplexLeads) {
    set.Add(lead, 0);
  }
  return set;
}();

static_assert(kComplexLeads.Blockable());

inline constexpr auto kComplexLead = [] {
  std::array<bool, 256> t{};
  for (uint8_t lead : kGcComplexLeads) {
    t[lead] = true;
  }
  return t;
}();

struct Unit {
  uint8_t props;
  uint32_t length;
};

IRS_FORCE_INLINE inline Unit DecodeUnit(const byte_type* b, size_t n,
                                        size_t pos) noexcept {
  SDB_ASSERT(pos < n);
  const byte_type lead = b[pos];
  if (lead < 0x80) {
    uint32_t length = 1;
    while (pos + length < n && IsContinuation(b[pos + length])) {
      ++length;
    }
    return {kAsciiProps[lead], length};
  }
  if (pos + 4 <= n) {
    uint32_t word;
    std::memcpy(&word, b + pos, sizeof(word));
    if ((word & 0xC0C0F0) == 0x8080E0 && (word & 0xC0000000) != 0x80000000) {
      return {GraphemeProps((word & 0x0F) << 12 | (word & 0x3F00) >> 2 |
                            (word & 0x3F0000) >> 16),
              3};
    }
    if ((word & 0xC0E0) == 0x80C0 && (word & 0xC00000) != 0x800000) {
      return {GraphemeProps((word & 0x1F) << 6 | (word & 0x3F00) >> 8), 2};
    }
  }
  const size_t claimed = LengthFromChar8<0>(lead);
  size_t length = 1;
  uint32_t cp = lead & (0x7F >> claimed);
  while (length < claimed && pos + length < n &&
         IsContinuation(b[pos + length])) {
    cp = (cp << 6) | (b[pos + length] & 0x3F);
    ++length;
  }
  if (length == claimed && claimed != 0 && cp <= kMaxChar32 &&
      (pos + length == n || !IsContinuation(b[pos + length]))) [[likely]] {
    return {GraphemeProps(cp), static_cast<uint32_t>(length)};
  }
  while (pos + length < n && IsContinuation(b[pos + length])) {
    ++length;
  }
  return {kInvalidProps, static_cast<uint32_t>(length)};
}

inline constexpr size_t kStopped = ~size_t{0};
inline constexpr uint32_t kSimpleRun = 2;
inline constexpr uint32_t kDenseJoins = 4;
inline constexpr size_t kWindow = 64;

IRS_FORCE_INLINE inline uint64_t NextUnits(uint64_t units,
                                           uint64_t of) noexcept {
  return (~units + (of << 1)) & units;
}

template<typename OnStarts, typename OnBreak>
IRS_FORCE_INLINE size_t ScanSimple(const byte_type* b, size_t n, size_t pos,
                                   State& state, OnStarts& on_starts,
                                   OnBreak& on_break) {
  namespace classify = analysis::classify;
  constexpr size_t kBlock = classify::kClassifyBlock;
  size_t prev = 0;
  bool moved = false;
  for (; pos < n; pos += kBlock) {
    const size_t remaining = n - pos;
    const bool full = remaining >= kBlock;
    const byte_type* const bytes = b + pos;
    const auto block =
      full ? classify::Load(bytes) : classify::LoadPadded(bytes, remaining);
    uint32_t starts =
      classify::MoveMask((block & uint8_t{0xC0}) != uint8_t{0x80}) &
      (full ? ~uint32_t{0} : classify::LowBits(remaining));
    uint32_t complex =
      classify::ClassifyNibbleClassesBlock(block, kComplexLeads) & starts;
    if (pos == 0) {
      moved = (starts & ~complex & 1) != 0;
      starts &= ~uint32_t{1};
    }
    while (complex != 0) {
      const auto k = static_cast<uint32_t>(std::countr_zero(complex));
      const uint32_t below = starts & ((uint32_t{1} << k) - 1);
      if (below != 0) {
        if (!on_starts(pos, below)) {
          return kStopped;
        }
        prev = pos + 31 - std::countl_zero(below);
        moved = true;
      }
      const size_t at = pos + k;
      const uint8_t cls = DecodeUnit(bytes, remaining, k).props & kGcClassMask;
      if (!IsSimpleClass(cls)) {
        if (moved) {
          state = Base(DecodeUnit(b, n, prev).props & kGcClassMask);
        }
        return at;
      }
      if (at != 0 && !on_break(at)) {
        return kStopped;
      }
      prev = at;
      moved = true;
      starts &= ~uint32_t{0} << k << 1;
      complex &= complex - 1;
    }
    if (starts != 0) {
      if (!on_starts(pos, starts)) {
        return kStopped;
      }
      prev = pos + 31 - std::countl_zero(starts);
      moved = true;
    }
  }
  return n;
}

template<typename OnStarts>
IRS_FORCE_INLINE size_t ScanDrain(const byte_type* b, size_t n, size_t pos,
                                  State& state, uint32_t simple,
                                  OnStarts& on_starts) {
  namespace classify = analysis::classify;
  constexpr size_t kBlock = classify::kClassifyBlock;
  SDB_ASSERT(pos != 0);
  while (pos < n) {
    const size_t avail = n - pos;
    const size_t size = std::min(kWindow, avail);
    const byte_type* const window = b + pos;
    const auto lo = size >= kBlock ? classify::Load(window)
                                   : classify::LoadPadded(window, size);
    const auto hi = size >= kWindow ? classify::Load(window + kBlock)
                    : size > kBlock
                      ? classify::LoadPadded(window + kBlock, size - kBlock)
                      : classify::Block{};
    const uint64_t units =
      (classify::MoveMask((lo & uint8_t{0xC0}) != uint8_t{0x80}) |
       uint64_t{classify::MoveMask((hi & uint8_t{0xC0}) != uint8_t{0x80})}
         << kBlock) &
      (~uint64_t{0} >> (kWindow - size));
    const uint64_t lone =
      units &
      ~(classify::ClassifyNibbleClassesBlock(lo, kComplexLeads) |
        uint64_t{classify::ClassifyNibbleClassesBlock(hi, kComplexLeads)}
          << kBlock);
    const uint64_t first = units & (0 - units);
    const uint64_t pair =
      lone & (NextUnits(units, lone) | (simple != 0 ? first : 0));
    const uint64_t exits =
      lone & (NextUnits(units, pair) | (simple >= kSimpleRun ? first : 0));
    auto current = state;
    size_t at = 0;
    uint64_t breaks = 0;
    bool leave = false;
    do {
      if ((exits >> at) & 1 && IsSimpleState(current)) {
        leave = true;
        break;
      }
      const auto unit = DecodeUnit(window, avail, at);
      const uint8_t t =
        kTransitions[std::to_underlying(current)][unit.props & kGcClassMask];
      breaks |= uint64_t{t} >> 7 << at;
      current = static_cast<State>(t & kStateMask);
      at += unit.length;
    } while (at < size);
    state = current;
    if (breaks != 0 && !on_starts(pos, breaks)) {
      return kStopped;
    }
    pos += at;
    if (leave) {
      break;
    }
    const uint64_t last = uint64_t{1} << (63 - std::countl_zero(units));
    simple = (pair & last) != 0 ? kSimpleRun : (lone & last) != 0;
  }
  return pos;
}

template<typename OnStarts, typename OnBreak>
IRS_FORCE_INLINE void Scan(const byte_type* b, size_t n, OnStarts&& on_starts,
                           OnBreak&& on_break) {
  auto state = State::Break;
  size_t pos = 0;
  if (n != 0 && !IsContinuation(b[0])) {
    pos = ScanSimple(b, n, 0, state, on_starts, on_break);
  }
  while (pos < n) {
    uint32_t simple = 0;
    uint32_t joins = 0;
    bool complex = kComplexLead[b[pos]];
    bool dense = false;
    for (;;) {
      const size_t at = pos;
      const auto unit = DecodeUnit(b, n, at);
      const uint8_t t =
        kTransitions[std::to_underlying(state)][unit.props & kGcClassMask];
      state = static_cast<State>(t & kStateMask);
      pos += unit.length;
      simple = complex ? 0 : simple + 1;
      if ((t & kBreak) != 0) {
        if (at != 0 && !on_break(at)) {
          return;
        }
      } else if (++joins == kDenseJoins) {
        dense = true;
        break;
      }
      if (pos >= n) {
        break;
      }
      complex = kComplexLead[b[pos]];
      if (!complex && simple >= kSimpleRun && IsSimpleState(state)) {
        break;
      }
    }
    if (dense && pos < n) {
      pos = ScanDrain(b, n, pos, state, simple, on_starts);
    }
    if (pos < n) {
      pos = ScanSimple(b, n, pos, state, on_starts, on_break);
    }
  }
}

template<typename Fn>
IRS_FORCE_INLINE bool Call(Fn& fn, size_t begin, size_t end) {
  if constexpr (std::is_same_v<std::invoke_result_t<Fn&, size_t, size_t>,
                               bool>) {
    return fn(begin, end);
  } else {
    fn(begin, end);
    return true;
  }
}

}  // namespace grapheme

IRS_FORCE_INLINE constexpr uint8_t CharWidth(uint32_t cp) noexcept {
  return cp <= kMaxChar32 ? GraphemeProps(cp) >> kGcWidthShift : 1;
}

template<typename Fn>
IRS_FORCE_INLINE void ForEachGrapheme(const char* data, size_t size, Fn&& fn) {
  size_t open = 0;
  bool more = true;
  const auto close = [&](size_t at) IRS_FORCE_INLINE {
    more = grapheme::Call(fn, open, at);
    open = at;
    return more;
  };
  grapheme::Scan(
    reinterpret_cast<const byte_type*>(data), size,
    [&](size_t base, auto starts) IRS_FORCE_INLINE {
      do {
        if (!close(base + std::countr_zero(starts))) {
          return false;
        }
        starts &= starts - 1;
      } while (starts != 0);
      return true;
    },
    close);
  if (more && open < size) {
    grapheme::Call(fn, open, size);
  }
}

size_t CountGraphemes(const char* data, size_t size) noexcept;

size_t NextGraphemeBoundary(const char* data, size_t size, size_t pos) noexcept;

size_t PrevGraphemeBoundary(const char* data, size_t size, size_t pos) noexcept;

size_t CharRenderWidth(const char* data, size_t size, size_t pos) noexcept;

size_t RenderWidth(std::string_view text) noexcept;

}  // namespace irs::utf8_utils
